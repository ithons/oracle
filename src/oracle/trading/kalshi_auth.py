from __future__ import annotations

import base64
import stat
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlsplit

from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import padding, rsa

from oracle.config import KalshiSettings


class KalshiCredentialError(RuntimeError):
    pass


@dataclass(frozen=True, slots=True)
class KalshiCredentials:
    api_key_id: str
    private_key_path: Path

    def load_signer(self) -> KalshiRequestSigner:
        key_id = self.api_key_id.strip()
        if not key_id:
            raise KalshiCredentialError("Kalshi API key ID is empty")
        try:
            mode = self.private_key_path.stat().st_mode
        except OSError as exc:
            raise KalshiCredentialError("Kalshi private key file is unavailable") from exc
        if mode & (stat.S_IRWXG | stat.S_IRWXO):
            raise KalshiCredentialError("Kalshi private key file must be owner-only")
        try:
            key_data = self.private_key_path.read_bytes()
            private_key = serialization.load_pem_private_key(key_data, password=None)
        except (OSError, ValueError, TypeError) as exc:
            raise KalshiCredentialError("Kalshi private key file is not a valid PEM key") from exc
        if not isinstance(private_key, rsa.RSAPrivateKey):
            raise KalshiCredentialError("Kalshi private key must be RSA")
        return KalshiRequestSigner(api_key_id=key_id, private_key=private_key)


@dataclass(frozen=True, slots=True)
class KalshiRequestSigner:
    api_key_id: str
    private_key: rsa.RSAPrivateKey

    def headers(self, *, timestamp_ms: int, method: str, url: str) -> dict[str, str]:
        if timestamp_ms < 0:
            raise ValueError("request timestamp cannot be negative")
        path = urlsplit(url).path
        if not path.startswith("/trade-api/v2/"):
            raise ValueError("signed Kalshi path must include /trade-api/v2/")
        normalized_method = method.upper()
        message = f"{timestamp_ms}{normalized_method}{path}".encode()
        signature = self.private_key.sign(
            message,
            padding.PSS(
                mgf=padding.MGF1(hashes.SHA256()),
                salt_length=padding.PSS.DIGEST_LENGTH,
            ),
            hashes.SHA256(),
        )
        return {
            "KALSHI-ACCESS-KEY": self.api_key_id,
            "KALSHI-ACCESS-TIMESTAMP": str(timestamp_ms),
            "KALSHI-ACCESS-SIGNATURE": base64.b64encode(signature).decode("ascii"),
        }


def demo_credentials_from_settings(
    settings: KalshiSettings,
    environment: Mapping[str, str],
) -> KalshiCredentials:
    key_id = environment.get(settings.demo_api_key_id_env, "")
    if not key_id:
        raise KalshiCredentialError(
            f"Kalshi demo key ID is missing from {settings.demo_api_key_id_env}"
        )
    return KalshiCredentials(
        api_key_id=key_id,
        private_key_path=settings.demo_credentials_path.expanduser(),
    )
