import { AppShell } from "./components/AppShell";
import { CockpitPage } from "./pages/CockpitPage";
import { ControlRoomPage } from "./pages/ControlRoomPage";
import { CustodyPage } from "./pages/CustodyPage";
import { EvaluationDebtPage } from "./pages/EvaluationDebtPage";
import { EvaluationPage } from "./pages/EvaluationPage";
import { ExperimentsPage } from "./pages/ExperimentsPage";
import { LedgerPage } from "./pages/LedgerPage";
import { MarketPage } from "./pages/MarketPage";
import { MarketsPage } from "./pages/MarketsPage";
import { NotFoundPage } from "./pages/NotFoundPage";
import { OperationPage } from "./pages/OperationPage";
import { OperationsPage } from "./pages/OperationsPage";
import { OutcomesPage } from "./pages/OutcomesPage";
import { PortfolioPage } from "./pages/PortfolioPage";
import { PerformancePage } from "./pages/PerformancePage";
import { ReplayLabPage } from "./pages/ReplayLabPage";
import { ProvidersPage } from "./pages/ProvidersPage";
import { RunPage } from "./pages/RunPage";
import { SystemPage } from "./pages/SystemPage";
import { TradingSystemPage } from "./pages/TradingSystemPage";
import { matchRoute, useRouter } from "./utils/router";

export default function App() {
  const { pathname } = useRouter();
  const route = matchRoute(pathname);

  let page;
  switch (route.page) {
    case "cockpit":
      page = <CockpitPage />;
      break;
    case "control":
      page = <ControlRoomPage />;
      break;
    case "markets":
      page = <MarketsPage />;
      break;
    case "portfolio":
      page = <PortfolioPage />;
      break;
    case "performance":
      page = <PerformancePage />;
      break;
    case "ledger":
      page = <LedgerPage />;
      break;
    case "operations":
      page = <OperationsPage />;
      break;
    case "outcomes":
      page = <OutcomesPage />;
      break;
    case "lab":
      page = <ReplayLabPage />;
      break;
    case "evaluation":
      page = <EvaluationPage />;
      break;
    case "evaluation-debt":
      page = <EvaluationDebtPage />;
      break;
    case "experiments":
      page = <ExperimentsPage />;
      break;
    case "market":
      page = <MarketPage ticker={route.ticker} />;
      break;
    case "run":
      page = <RunPage runId={route.runId} />;
      break;
    case "operation":
      page = <OperationPage operationId={route.operationId} />;
      break;
    case "system":
      page = <SystemPage />;
      break;
    case "trading-system":
      page = <TradingSystemPage />;
      break;
    case "providers":
      page = <ProvidersPage />;
      break;
    case "custody":
      page = <CustodyPage />;
      break;
    case "not-found":
      page = <NotFoundPage />;
      break;
  }

  return <AppShell>{page}</AppShell>;
}
