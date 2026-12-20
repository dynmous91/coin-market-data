import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { ticks, toSegments } from './chart';
import { exchangeName, formatAge, formatDateTime, formatPrice, formatTime } from './format';
import { intervalFor, readAll } from './history';
import { followMarket } from './stream';
import { ServerClock } from './clock';
import type { Gap, Period, Point } from './types';

describe('format', () => {
  it('keeps every digit of a price', () => {
    expect(formatPrice('871524312', 'IDR')).toBe('Rp871.524.312');
    expect(formatPrice('47153.556205', 'USDT')).toBe('47.153,556205 USDT');
    expect(formatPrice('12345678901234567890.12', 'IDR')).toBe('Rp12.345.678.901.234.567.890,12');
  });

  it('handles small, short and unknown values', () => {
    expect(formatPrice('0', 'IDR')).toBe('Rp0');
    expect(formatPrice('0.00000001', 'USDT')).toBe('0,00000001 USDT');
    expect(formatPrice('999', 'IDR')).toBe('Rp999');
    expect(formatPrice('1000', 'IDR')).toBe('Rp1.000');
    expect(exchangeName('kraken')).toBe('kraken');
    expect([-5, 86_400_000].map(formatAge)).toEqual(['baru saja', '1 hari lalu']);
  });

  it('shows Jakarta time, with the date when it is not today', () => {
    const now = Date.parse('2026-12-19T03:00:00Z');
    expect(formatTime('2026-12-19T02:14:20Z', now)).toBe('09:14:20');
    expect(formatTime('2026-12-18T16:59:59Z', now)).toBe(formatDateTime('2026-12-18T16:59:59Z'));
    expect(formatDateTime('2026-12-18T17:00:00Z')).toContain('19 Des 2026');
    expect(formatDateTime('2026-12-18T17:00:00Z')).toContain('00:00:00');
  });

  it('describes ages in words', () => {
    expect([400, 59_999, 60_000, 7_200_000].map(formatAge)).toEqual(['baru saja', '59 detik lalu', '1 menit lalu', '2 jam lalu']);
  });
});

const point = (second: number, close: string | null = '10'): Point => ({ at: new Date(second * 1000).toISOString(), close, detail: 'second' });
const gap = (from: number, to: number) => ({ from: new Date(from * 1000).toISOString(), to: new Date(to * 1000).toISOString(), state: 'open' as const });

describe('chart', () => {
  it('carries the last price forward but never across a gap', () => {
    const segments = toSegments([point(0), point(60), point(180)], [gap(90, 120)], 300_000);
    expect(segments.map((s) => [s.samples.map((x) => x.at / 1000), s.end / 1000])).toEqual([
      [[0, 60], 90],
      [[180], 300],
    ]);
  });

  it('breaks at a gap that ends where the next price starts, and at missing conversions', () => {
    expect(toSegments([point(0), point(60)], [gap(30, 60)], 90_000)).toHaveLength(2);
    expect(toSegments([point(0), point(60, null), point(120)], [], 180_000)).toHaveLength(2);
    expect(toSegments([point(0), point(60)], [gap(10, 20), gap(59, 70)], 90_000)).toHaveLength(2);
  });

  it('draws nothing without prices and ignores repaired gaps', () => {
    expect(toSegments([], [gap(10, 20)], 60_000)).toEqual([]);
    expect(toSegments([point(0), point(60)], [{ ...gap(10, 20), state: 'repaired' }], 90_000)).toHaveLength(1);
  });

  it('chooses round axis steps', () => {
    expect(ticks(864_100_000, 865_900_000, 4)).toEqual([864_500_000, 865_000_000, 865_500_000]);
    expect(ticks(5, 5, 4)).toEqual([5]);
  });

  it('chooses detail by period length', () => {
    const day = 86_400_000;
    expect([day, 30 * day, 365 * day].map(intervalFor)).toEqual(['1m', '1h', '1d']);
  });
});

describe('long history', () => {
  const iso = (second: number) => new Date(second * 1000).toISOString();
  const part = (points: Point[], gaps: Gap[], next: number | null): Period => ({
    currency: 'IDR',
    recordingStartedAt: iso(0),
    points,
    gaps,
    nextFrom: next === null ? null : iso(next),
  });

  it('reads every part of a long period', async () => {
    const asked: number[] = [];
    const all = await readAll(0, async (from) => {
      asked.push(from / 1000);
      const n = from / 1000;
      return part([point(n)], [], n < 9 ? n + 1 : null);
    });
    expect(asked).toEqual([0, 1, 2, 3, 4, 5, 6, 7, 8, 9]);
    expect(all.points.map((p) => p.at)).toEqual(asked.map(iso));
  });

  it('counts a gap that is cut between two parts once', async () => {
    const parts = [part([point(0)], [gap(10, 20), gap(50, 60)], 60), part([point(90)], [gap(60, 80), gap(85, 88)], null)];
    const all = await readAll(0, async () => parts.shift()!);
    expect(all.gaps).toEqual([gap(10, 20), gap(50, 80), gap(85, 88)]);
  });

  it('stops when the history does not continue', async () => {
    await expect(readAll(0, async () => part([], [], 0))).rejects.toThrow();
  });
});

class FakeSource {
  static all: FakeSource[] = [];
  onerror?: () => void;
  closed = false;
  private readonly listeners: Record<string, (e: { data: string }) => void> = {};
  constructor() {
    FakeSource.all.push(this);
  }
  addEventListener(name: string, listener: (e: { data: string }) => void) {
    this.listeners[name] = listener;
  }
  emit(name: string, data: object) {
    this.listeners[name]?.({ data: JSON.stringify(data) });
  }
  close() {
    this.closed = true;
  }
}

describe('stream', () => {
  beforeEach(() => {
    vi.useFakeTimers();
    FakeSource.all = [];
    vi.stubGlobal('EventSource', FakeSource);
  });
  afterEach(() => {
    vi.useRealTimers();
    vi.unstubAllGlobals();
  });

  it('says prices are not live within 10 s of silence and then reconnects (AC-12)', () => {
    const live: boolean[] = [];
    const stop = followMarket('/v1/stream', { onMessage: () => {}, onServerTime: () => {}, onLive: (l) => live.push(l) });
    FakeSource.all[0]!.emit('snapshot', { version: 1, generatedAt: new Date().toISOString(), quotes: [], comparisons: [] });
    for (let i = 0; i < 5; i++) {
      vi.advanceTimersByTime(3000);
      FakeSource.all[0]!.emit('heartbeat', { version: 1, serverTime: new Date().toISOString() });
    }
    expect(live).toEqual([true]);
    vi.advanceTimersByTime(8500);
    expect(live).toEqual([true, false]);
    expect(FakeSource.all[0]!.closed).toBe(true);
    vi.advanceTimersByTime(1000);
    expect(FakeSource.all).toHaveLength(2);
    FakeSource.all[1]!.emit('snapshot', { version: 1, generatedAt: new Date().toISOString(), quotes: [], comparisons: [] });
    expect(live).toEqual([true, false, true]);
    stop();
  });

  it('does not call prices live when messages arrive far behind, whatever the clocks say', () => {
    const live: boolean[] = [];
    const versions: number[] = [];
    const stop = followMarket('/v1/stream', { onMessage: (m) => versions.push(m.version), onServerTime: () => {}, onLive: (l) => live.push(l) });
    // The server clock is an hour ahead; only growing delay counts.
    const sentAt = (late: number) => new Date(Date.now() + 3_600_000 - late).toISOString();
    const message = (version: number, late: number) => ({ version, generatedAt: sentAt(late), quotes: [], comparisons: [] });
    FakeSource.all[0]!.emit('snapshot', message(1, 0));
    vi.advanceTimersByTime(7000);
    FakeSource.all[0]!.emit('update', message(2, 6000));
    expect(live).toEqual([true]);
    vi.advanceTimersByTime(4000);
    FakeSource.all[0]!.emit('update', message(3, 9000));
    expect(live).toEqual([true, false]);
    expect(versions).toEqual([1, 2]);
    vi.advanceTimersByTime(1000);
    FakeSource.all[1]!.emit('snapshot', message(20, 0));
    expect(live).toEqual([true, false, true]);
    stop();
  });

  it('waits longer after repeated failures and stops when asked', () => {
    vi.spyOn(Math, 'random').mockReturnValue(1);
    const stop = followMarket('/v1/stream', { onMessage: () => {}, onServerTime: () => {}, onLive: () => {} });
    const waits: number[] = [];
    for (let i = 0; i < 6; i++) {
      const opened = FakeSource.all.length;
      FakeSource.all.at(-1)!.onerror!();
      let waited = 0;
      while (FakeSource.all.length === opened) {
        vi.advanceTimersByTime(500);
        waited += 500;
      }
      waits.push(waited);
    }
    expect(waits).toEqual([1000, 2000, 4000, 8000, 10_000, 10_000]);
    FakeSource.all.at(-1)!.onerror!();
    stop();
    const opened = FakeSource.all.length;
    vi.advanceTimersByTime(60_000);
    expect(FakeSource.all).toHaveLength(opened);
    vi.restoreAllMocks();
  });
});

describe('server clock', () => {
  it('keeps history and market ages on server time despite device clock changes', () => {
    const server = Date.parse('2026-12-19T06:00:00Z');
    let wall = server - 2 * 3_600_000;
    let tick = 100;
    const clock = new ServerClock(() => tick, () => wall);
    clock.sync(server);
    expect(clock.now()).toBe(server);
    tick += 2000;
    wall += 4 * 3_600_000; // slow device clock becomes fast while the page remains open
    expect(clock.now()).toBe(server + 2000);
    clock.sync(server + 3000);
    tick += 500;
    expect(clock.now()).toBe(server + 3500);
  });
});
