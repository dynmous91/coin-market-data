// A server time sample anchored to a monotonic browser clock. Device wall-clock
// changes after synchronization cannot shift market ages or history ranges.
export class ServerClock {
  private sample?: { server: number; received: number };

  constructor(
    private readonly monotonic: () => number = () => performance.now(),
    private readonly wallTime: () => number = Date.now,
  ) {}

  sync(server: number): void {
    if (Number.isFinite(server)) this.sample = { server, received: this.monotonic() };
  }

  now(): number {
    const sample = this.sample;
    return sample ? sample.server + Math.max(0, this.monotonic() - sample.received) : this.wallTime();
  }
}
