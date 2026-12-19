import type { MarketMessage } from './types';

/** Without any event for this long, prices may no longer be called live. */
const SILENCE_MS = 8000;
/** Messages arriving this much later than the quickest one carry prices that are no longer live. */
const LATE_MS = 8000;
const MAX_RETRY_MS = 10_000;

export interface StreamHandlers {
  onMessage(message: MarketMessage, isSnapshot: boolean): void;
  onLive(live: boolean): void;
  /** Server clock, so that ages are right even when the viewer's clock is not. */
  onServerTime(serverTime: number): void;
}

/** Follows the market until stopped. Every reconnection starts from a new snapshot. */
export function followMarket(url: string, handlers: StreamHandlers): () => void {
  let source: EventSource | undefined;
  let retry: ReturnType<typeof setTimeout> | undefined;
  let lastEvent = performance.now();
  let failures = 0;
  /** Smallest difference between arrival and sending, which includes how far the clocks differ. */
  let quickest = Infinity;

  /** A slow connection can deliver without pause and still be far behind. */
  const isLate = (sentAt: string) => {
    const sent = Date.parse(sentAt);
    const took = performance.now() - sent;
    quickest = Math.min(quickest, took);
    if (took - quickest > LATE_MS) {
      reconnect();
      return true;
    }
    lastEvent = performance.now();
    handlers.onServerTime(sent);
    return false;
  };

  const connect = () => {
    lastEvent = performance.now();
    quickest = Infinity;
    source = new EventSource(url);
    source.onerror = reconnect;
    const receive = (name: string, isSnapshot: boolean) =>
      source?.addEventListener(name, (event) => {
        const message = JSON.parse((event as MessageEvent<string>).data) as MarketMessage;
        if (isLate(message.generatedAt)) return;
        handlers.onMessage(message, isSnapshot);
        if (isSnapshot) {
          failures = 0;
          handlers.onLive(true);
        }
      });
    receive('snapshot', true);
    receive('update', false);
    source.addEventListener('heartbeat', (event) => {
      const beat = JSON.parse((event as MessageEvent<string>).data) as { serverTime: string };
      isLate(beat.serverTime);
    });
  };

  const reconnect = () => {
    source?.close();
    source = undefined;
    handlers.onLive(false);
    clearTimeout(retry);
    // Random, so that viewers do not all return at the same moment after a restart.
    const delay = Math.min(MAX_RETRY_MS, 1000 * 2 ** failures++) * (0.5 + Math.random() / 2);
    retry = setTimeout(connect, delay);
  };

  const watchdog = setInterval(() => {
    if (source && performance.now() - lastEvent > SILENCE_MS) reconnect();
  }, 500);

  connect();
  return () => {
    clearInterval(watchdog);
    clearTimeout(retry);
    source?.close();
  };
}
