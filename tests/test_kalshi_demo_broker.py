from __future__ import annotations

import base64
from datetime import UTC, datetime, timedelta
from pathlib import Path

import httpx
import pytest
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ed25519, padding, rsa
from sqlalchemy import create_engine, select
from sqlalchemy.orm import Session

from oracle.config import KalshiSettings
from oracle.persistence.models import (
    AllocationPlanRow,
    CampaignMandateRow,
    ContractVersionRow,
    OrderEventRow,
    RiskDecisionRow,
)
from oracle.persistence.session import create_schema, create_session_factory
from oracle.trading.demo_execution import DemoExecutionService
from oracle.trading.kalshi_auth import (
    KalshiCredentialError,
    KalshiCredentials,
    demo_credentials_from_settings,
)
from oracle.trading.kalshi_demo import (
    KalshiDemoBroker,
    OrderLookupStatus,
    SubmissionUnknownError,
)
from oracle.trading.schemas import (
    BrokerId,
    OrderIntent,
    OutcomeSide,
    StrategyId,
    hash_model,
)

_NOW = datetime(2026, 7, 31, 12, tzinfo=UTC)


def test_signer_uses_query_free_full_path_and_rsa_pss(tmp_path: Path) -> None:
    private_key, key_path = _private_key(tmp_path)
    signer = KalshiCredentials("key-id", key_path).load_signer()

    headers = signer.headers(
        timestamp_ms=1234,
        method="get",
        url="https://external-api.demo.kalshi.co/trade-api/v2/portfolio/orders?limit=5",
    )

    private_key.public_key().verify(
        base64.b64decode(headers["KALSHI-ACCESS-SIGNATURE"]),
        b"1234GET/trade-api/v2/portfolio/orders",
        padding.PSS(
            mgf=padding.MGF1(hashes.SHA256()),
            salt_length=padding.PSS.DIGEST_LENGTH,
        ),
        hashes.SHA256(),
    )
    assert headers["KALSHI-ACCESS-KEY"] == "key-id"


def test_credentials_reject_group_readable_key(tmp_path: Path) -> None:
    _, key_path = _private_key(tmp_path)
    key_path.chmod(0o640)

    with pytest.raises(KalshiCredentialError, match="owner-only"):
        KalshiCredentials("key-id", key_path).load_signer()


def test_demo_credentials_resolve_key_id_from_environment_only(tmp_path: Path) -> None:
    _, key_path = _private_key(tmp_path)
    settings = KalshiSettings(
        base_url="https://external-api.kalshi.com/trade-api/v2",
        demo_base_url="https://external-api.demo.kalshi.co/trade-api/v2",
        demo_credentials_path=key_path,
    )

    credentials = demo_credentials_from_settings(
        settings,
        {"ORACLE_KALSHI_DEMO_API_KEY_ID": "key-id"},
    )

    assert credentials.api_key_id == "key-id"
    assert credentials.private_key_path == key_path
    with pytest.raises(KalshiCredentialError, match="missing"):
        demo_credentials_from_settings(settings, {})


@pytest.mark.asyncio
async def test_demo_broker_submits_fixed_point_ioc_and_reconciles(tmp_path: Path) -> None:
    _, key_path = _private_key(tmp_path)
    signer = KalshiCredentials("key-id", key_path).load_signer()
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        if request.method == "POST":
            return httpx.Response(
                201,
                json={
                    "order_id": "order-1",
                    "client_order_id": "client-1",
                    "fill_count": "1.25",
                    "remaining_count": "0.75",
                    "ts_ms": 1234,
                },
            )
        return httpx.Response(
            200,
            json={"orders": [{"order_id": "order-1", "client_order_id": "client-1"}]},
        )

    broker = KalshiDemoBroker(
        signer=signer,
        base_url="https://demo.test/trade-api/v2",
        transport=httpx.MockTransport(handler),
        timestamp_ms=lambda: 1234,
    )
    submission = await broker.submit_ioc(_intent())
    reconciled = await broker.reconcile_client_order("client-1", ticker="KX-TEST")

    assert submission.order_id == "order-1"
    assert reconciled.status is OrderLookupStatus.FOUND
    assert reconciled.order == {"order_id": "order-1", "client_order_id": "client-1"}
    assert requests[0].url.path == "/trade-api/v2/portfolio/events/orders"
    assert requests[0].headers["KALSHI-ACCESS-KEY"] == "key-id"
    # V2 quotes from the YES leg: buying NO at <= $0.35 is selling YES at >= $0.65, and an
    # omitted exchange_index auto-routes by ticker.
    assert requests[0].read().decode() == (
        '{"ticker":"KX-TEST","client_order_id":"client-1","side":"ask",'
        '"count":"2.00","price":"0.6500","time_in_force":"immediate_or_cancel",'
        '"self_trade_prevention_type":"taker_at_cross","post_only":false,'
        '"cancel_order_on_pause":true,"reduce_only":false,"subaccount":0}'
    )
    assert requests[1].url.params["ticker"] == "KX-TEST"


@pytest.mark.asyncio
async def test_demo_broker_bids_yes_at_its_limit_on_the_market_shard(tmp_path: Path) -> None:
    _, key_path = _private_key(tmp_path)
    bodies: list[bytes] = []

    def handler(request: httpx.Request) -> httpx.Response:
        bodies.append(request.read())
        return httpx.Response(
            201,
            json={
                "order_id": "order-1",
                "client_order_id": "client-1",
                "fill_count": "0.00",
                "remaining_count": "2.00",
                "ts_ms": 1234,
            },
        )

    broker = KalshiDemoBroker(
        signer=KalshiCredentials("key-id", key_path).load_signer(),
        base_url="https://demo.test/trade-api/v2",
        transport=httpx.MockTransport(handler),
    )
    await broker.submit_ioc(_intent(side=OutcomeSide.YES), exchange_index=3)

    assert b'"side":"bid"' in bodies[0]
    assert b'"price":"0.3500"' in bodies[0]
    assert bodies[0].endswith(b'"exchange_index":3}')


@pytest.mark.asyncio
async def test_reconciliation_pages_live_orders_then_falls_back_to_history(
    tmp_path: Path,
) -> None:
    _, key_path = _private_key(tmp_path)
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        path = request.url.path.removeprefix("/trade-api/v2")
        if path == "/portfolio/orders" and "cursor" not in request.url.params:
            return httpx.Response(200, json={"orders": [{"client_order_id": "x"}], "cursor": "p2"})
        if path == "/portfolio/orders":
            return httpx.Response(200, json={"orders": [], "cursor": ""})
        if request.url.params.get("ticker") == "KX-OLD":
            order = {"order_id": "order-9", "client_order_id": "client-1"}
            return httpx.Response(200, json={"orders": [order], "cursor": ""})
        return httpx.Response(200, json={"orders": [], "cursor": ""})

    broker = KalshiDemoBroker(
        signer=KalshiCredentials("key-id", key_path).load_signer(),
        base_url="https://demo.test/trade-api/v2",
        transport=httpx.MockTransport(handler),
    )

    archived = await broker.reconcile_client_order("client-1", ticker="KX-OLD")
    missing = await broker.reconcile_client_order("client-1", ticker="KX-NONE")

    assert archived.status is OrderLookupStatus.FOUND
    assert archived.source == "/historical/orders"
    assert [request.url.params.get("cursor") for request in requests[:2]] == [None, "p2"]
    assert missing.status is OrderLookupStatus.NOT_FOUND
    assert missing.order is None


@pytest.mark.asyncio
async def test_cancel_names_the_market_so_kalshi_can_route_the_shard(tmp_path: Path) -> None:
    _, key_path = _private_key(tmp_path)
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(
            200, json={"order_id": "order-1", "client_order_id": "client-1", "reduced_by": "1"}
        )

    broker = KalshiDemoBroker(
        signer=KalshiCredentials("key-id", key_path).load_signer(),
        base_url="https://demo.test/trade-api/v2",
        transport=httpx.MockTransport(handler),
    )
    await broker.cancel("order-1", market_ticker="KX-TEST")

    assert requests[0].method == "DELETE"
    assert requests[0].url.path == "/trade-api/v2/portfolio/events/orders/order-1"
    assert requests[0].url.params["market_ticker"] == "KX-TEST"
    assert "exchange_index" not in requests[0].url.params


def test_signer_signs_the_pre_sign_text_directly_with_ed25519(tmp_path: Path) -> None:
    private_key = ed25519.Ed25519PrivateKey.generate()
    key_path = tmp_path / "ed25519.key"
    key_path.write_bytes(
        private_key.private_bytes(
            encoding=serialization.Encoding.PEM,
            format=serialization.PrivateFormat.PKCS8,
            encryption_algorithm=serialization.NoEncryption(),
        )
    )
    key_path.chmod(0o600)

    headers = (
        KalshiCredentials("key-id", key_path)
        .load_signer()
        .headers(
            timestamp_ms=1234,
            method="post",
            url="https://external-api.demo.kalshi.co/trade-api/v2/portfolio/events/orders",
        )
    )

    private_key.public_key().verify(
        base64.b64decode(headers["KALSHI-ACCESS-SIGNATURE"]),
        b"1234POST/trade-api/v2/portfolio/events/orders",
    )


@pytest.mark.asyncio
async def test_demo_broker_never_retries_ambiguous_submission(tmp_path: Path) -> None:
    _, key_path = _private_key(tmp_path)
    signer = KalshiCredentials("key-id", key_path).load_signer()
    attempts = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        raise httpx.ReadTimeout("unknown acknowledgement", request=request)

    broker = KalshiDemoBroker(
        signer=signer,
        base_url="https://demo.test/trade-api/v2",
        transport=httpx.MockTransport(handler),
    )

    with pytest.raises(SubmissionUnknownError) as error:
        await broker.submit_ioc(_intent())

    assert error.value.client_order_id == "client-1"
    assert attempts == 1


@pytest.mark.asyncio
async def test_demo_execution_persists_intent_before_submission_and_acknowledges(
    tmp_path: Path,
) -> None:
    _, key_path = _private_key(tmp_path)
    signer = KalshiCredentials("key-id", key_path).load_signer()
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    factory = create_session_factory(engine)
    with factory.begin() as session:
        _seed_order_parents(session)

    def handler(request: httpx.Request) -> httpx.Response:
        with factory() as session:
            assert session.get(OrderEventRow, ("intent-1", 2)) is not None
        return httpx.Response(
            201,
            json={
                "order_id": "order-1",
                "client_order_id": "client-1",
                "fill_count": "0.00",
                "remaining_count": "0.00",
                "ts_ms": 1234,
            },
        )

    service = DemoExecutionService(
        session_factory=factory,
        broker=KalshiDemoBroker(
            signer=signer,
            base_url="https://demo.test/trade-api/v2",
            transport=httpx.MockTransport(handler),
        ),
        now=lambda: _NOW,
    )
    await service.submit(_intent())

    with factory() as session:
        events = session.scalars(select(OrderEventRow).order_by(OrderEventRow.sequence)).all()
    assert [event.kind for event in events] == ["created", "submitted", "acknowledged"]
    assert events[-1].broker_order_id == "order-1"


def _private_key(tmp_path: Path) -> tuple[rsa.RSAPrivateKey, Path]:
    private_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    key_path = tmp_path / "demo.key"
    key_path.write_bytes(
        private_key.private_bytes(
            encoding=serialization.Encoding.PEM,
            format=serialization.PrivateFormat.PKCS8,
            encryption_algorithm=serialization.NoEncryption(),
        )
    )
    key_path.chmod(0o600)
    return private_key, key_path


def _intent(side: OutcomeSide = OutcomeSide.NO) -> OrderIntent:
    unhashed = OrderIntent.model_construct(
        id="intent-1",
        client_order_id="client-1",
        mandate_id="mandate-1",
        strategy=StrategyId.BLIND_AGGREGATE,
        allocation_plan_id="allocation-1",
        risk_decision_id="risk-1",
        contract_version_id="contract-1",
        ticker="KX-TEST",
        side=side,
        quantity_units=200,
        limit_price_units=3500,
        broker=BrokerId.KALSHI_DEMO,
        created_at=_NOW,
        mandate_hash="a" * 64,
        intent_hash="",
    )
    return OrderIntent(
        **unhashed.model_dump(exclude={"intent_hash"}),
        intent_hash=hash_model(unhashed, "intent_hash"),
    )


def _seed_order_parents(session: Session) -> None:
    session.add(
        CampaignMandateRow(
            id="mandate-1",
            version=1,
            created_at=_NOW,
            starts_at=_NOW,
            expires_at=_NOW + timedelta(days=14),
            bankroll_microdollars=1_000_000_000,
            mandate_hash="a" * 64,
            payload={},
        )
    )
    session.add(
        ContractVersionRow(
            id="contract-1",
            ticker="KX-TEST",
            event_ticker="KX-EVENT",
            category="Test",
            close_time=_NOW + timedelta(days=1),
            observed_at=_NOW,
            content_hash="b" * 64,
            supersedes_id=None,
            payload={},
        )
    )
    session.flush()
    session.add(
        AllocationPlanRow(
            id="allocation-1",
            mandate_id="mandate-1",
            strategy=StrategyId.BLIND_AGGREGATE.value,
            created_at=_NOW,
            expected_profit_microdollars=1,
            conservative_profit_microdollars=1,
            reserved_microdollars=700_000,
            plan_hash="c" * 64,
            payload={},
        )
    )
    session.flush()
    session.add(
        RiskDecisionRow(
            id="risk-1",
            allocation_plan_id="allocation-1",
            disposition="approved",
            approved_quantity_units=200,
            approved_reservation_microdollars=700_000,
            risk_state_version=1,
            decided_at=_NOW,
            decision_hash="d" * 64,
            payload={},
        )
    )
