import { AppShell } from "./components/AppShell";
import { CockpitPage } from "./pages/CockpitPage";
import { CustodyPage } from "./pages/CustodyPage";
import { MarketPage } from "./pages/MarketPage";
import { MarketsPage } from "./pages/MarketsPage";
import { NotFoundPage } from "./pages/NotFoundPage";
import { PortfolioPage } from "./pages/PortfolioPage";
import { PerformancePage } from "./pages/PerformancePage";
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
    case "markets":
      page = <MarketsPage />;
      break;
    case "portfolio":
      page = <PortfolioPage />;
      break;
    case "performance":
      page = <PerformancePage />;
      break;
    case "market":
      page = <MarketPage ticker={route.ticker} />;
      break;
    case "run":
      page = <RunPage runId={route.runId} />;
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
