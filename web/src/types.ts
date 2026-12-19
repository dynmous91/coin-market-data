// The /v1 contract. Prices are strings so that no precision is lost.

export type Status = 'current' | 'stale' | 'unavailable';

export interface Idr {
  value: string | null;
  method: 'direct' | 'converted';
  rate: string | null;
  rateExchange: string | null;
  rateTradeAt: string | null;
  usable: boolean;
  reason: string | null;
}

export interface Quote {
  exchange: string;
  pair: string;
  base: string;
  quote: string;
  price: string | null;
  status: Status;
  statusReason: string | null;
  statusSince: string;
  lastTradeAt: string | null;
  feedConfirmedAt: string | null;
  liquidityGroup: string;
  comparable: boolean;
  idr: Idr | null;
}

export interface Side {
  exchanges: string[];
  value: string;
  method: 'direct' | 'converted';
}

export interface Comparison {
  asset: string;
  available: boolean;
  reason: string | null;
  lowest: Side | null;
  highest: Side | null;
  difference: string | null;
  differencePercent: string | null;
}

/** Body of `snapshot` and `update` events. An update holds only what changed, each in full. */
export interface MarketMessage {
  version: number;
  generatedAt: string;
  quotes: Quote[];
  comparisons: Comparison[];
}

export interface PriceAt {
  price: string | null;
  currency: string;
  priceAt: string | null;
  detail: 'second' | 'minute' | null;
  certain: boolean;
  reason: string | null;
  idr: { value: string | null; method: string; rate: string | null; rateAt: string | null; reason: string | null };
}

export interface Point {
  at: string;
  close: string | null;
  detail: 'second' | 'minute';
}

export interface Gap {
  from: string;
  to: string;
  state: 'open' | 'permanent' | 'repaired';
}

export interface Period {
  currency: string;
  recordingStartedAt: string;
  points: Point[];
  gaps: Gap[];
  nextFrom: string | null;
}
