import type {
  PortfolioResponse,
  TradingPerformanceResponse,
  TradingStatusResponse,
  TradingSystemResponse,
} from "../api/contracts";

// Trading pages refresh while a campaign can still change: it is active, or its
// positions and provider reservations have not all settled.

export function isLiveStatus(status: TradingStatusResponse): boolean {
  return status.campaign_active;
}

export function isLivePerformance(performance: TradingPerformanceResponse): boolean {
  return performance.campaign_active || performance.strategies.some((item) => !item.terminal);
}

export function isLivePortfolio(portfolio: PortfolioResponse): boolean {
  return portfolio.positions.length > 0;
}

export function isLiveSystem(system: TradingSystemResponse): boolean {
  return system.mandate_active || (system.forecast_jobs["running"] ?? 0) > 0;
}
