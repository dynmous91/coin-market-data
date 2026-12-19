import { el, setText } from './dom';
import { formatDateTime, formatPrice } from './format';
import type { Gap, Point } from './types';

const SVG = 'http://www.w3.org/2000/svg';
const HEIGHT = 280;
const MARGIN = { top: 12, right: 12, bottom: 26, left: 4 };
/** Widest average character of an axis label, in pixels. */
const AXIS_CHARACTER = 7;

export interface Sample {
  at: number;
  price: number;
  text: string;
  point: Point;
}

export interface Segment {
  samples: Sample[];
  /** How far the last price may be carried forward. */
  end: number;
}

/** Splits prices at every recording gap. The last price holds until the next trade, but not across a gap. */
export function toSegments(points: Point[], gaps: Gap[], to: number): Segment[] {
  const breaks = gaps
    .filter((g) => g.state !== 'repaired')
    .map((g) => ({ from: Date.parse(g.from), to: Date.parse(g.to) }));
  const samples = points
    .filter((p) => p.close !== null)
    .map((p) => ({ at: Date.parse(p.at), price: Number(p.close), text: p.close as string, point: p }));
  // Conversions that had no usable rate interrupt the line too.
  const unusable = points.filter((p) => p.close === null).map((p) => Date.parse(p.at));

  const segments: Segment[] = [];
  samples.forEach((sample, i) => {
    const next = samples[i + 1]?.at ?? to;
    const stops = [
      ...breaks.filter((g) => g.to > sample.at && g.from < next).map((g) => Math.max(g.from, sample.at)),
      ...unusable.filter((at) => at > sample.at && at < next),
    ];
    const broken = stops.length > 0;
    let segment = segments.at(-1);
    if (!segment || segment.end !== sample.at) {
      segment = { samples: [], end: sample.at };
      segments.push(segment);
    }
    segment.samples.push(sample);
    segment.end = broken ? Math.min(...stops) : next;
    // A gap starting exactly at the next price must still break the line.
    if (broken && segment.end === next) segment.end = next - 1;
  });
  return segments;
}

/** Round steps that give about `count` lines between two prices. */
export function ticks(low: number, high: number, count: number): number[] {
  const rough = (high - low) / count;
  if (!(rough > 0)) return [low];
  const power = 10 ** Math.floor(Math.log10(rough));
  const step = [1, 2, 5, 10].map((m) => m * power).find((s) => s >= rough) ?? rough;
  const first = Math.ceil(low / step);
  return Array.from({ length: Math.floor(high / step) - first + 1 }, (_, i) => Number(((first + i) * step).toPrecision(12)));
}

function svg(tag: string, attributes: Record<string, string | number>): SVGElement {
  const node = document.createElementNS(SVG, tag);
  for (const [name, value] of Object.entries(attributes)) node.setAttribute(name, String(value));
  return node;
}

export interface ChartData {
  points: Point[];
  gaps: Gap[];
  from: number;
  to: number;
  currency: string;
  label: string;
}

/** A stepped price line with visible gaps, a crosshair and keyboard access. */
export class PriceChart {
  readonly root = el('div', { class: 'chart', tabindex: '0', role: 'img' });
  private readonly tooltip = el('div', { class: 'tooltip', hidden: '' });
  private data?: ChartData;
  private samples: Sample[] = [];
  private selected = -1;
  private x = (_: number) => 0;
  private y = (_: number) => 0;
  private crosshair?: SVGElement;
  private marker?: SVGElement;

  constructor() {
    new ResizeObserver(() => this.draw()).observe(this.root);
    this.root.addEventListener('pointermove', (e) => this.selectNearest(e.clientX));
    this.root.addEventListener('pointerleave', () => this.select(-1));
    this.root.addEventListener('blur', () => this.select(-1));
    this.root.addEventListener('keydown', (e) => {
      const last = this.samples.length - 1;
      const from = this.selected < 0 ? last + 1 : this.selected;
      const target = { ArrowLeft: from - 1, ArrowRight: Math.min(from + 1, last), Home: 0, End: last }[e.key];
      if (target === undefined || last < 0) return;
      e.preventDefault();
      this.select(Math.max(0, target));
    });
  }

  show(data: ChartData): void {
    this.data = data;
    this.draw();
  }

  private draw(): void {
    const data = this.data;
    const width = this.root.clientWidth;
    if (!data || width === 0) return;
    const { from, to } = data;
    const segments = toSegments(data.points, data.gaps, to);
    this.samples = segments.flatMap((s) => s.samples);
    this.selected = -1;

    const prices = this.samples.map((s) => s.price);
    let low = Math.min(...prices);
    let high = Math.max(...prices);
    const padding = (high - low) * 0.08 || high * 0.001;
    low -= padding;
    high += padding;
    const levels = prices.length ? ticks(low, high, 4).map((price) => ({ price, text: axisPrice(price) })) : [];
    // Prices get their own column, so the line never runs through them.
    const left = MARGIN.left + Math.max(0, ...levels.map((l) => l.text.length)) * AXIS_CHARACTER + 8;
    const right = width - MARGIN.right;
    const bottom = HEIGHT - MARGIN.bottom;
    this.x = (at) => left + ((Math.max(at, from) - from) / (to - from)) * (right - left);
    this.y = (price) => bottom - ((price - low) / (high - low)) * (bottom - MARGIN.top);

    const root = svg('svg', { width, height: HEIGHT, 'aria-hidden': 'true' });
    for (const gap of data.gaps.filter((g) => g.state !== 'repaired')) {
      const start = this.x(Date.parse(gap.from));
      const end = this.x(Math.min(Date.parse(gap.to), to));
      root.append(svg('rect', { class: 'gap', x: start, y: MARGIN.top, width: Math.max(1, end - start), height: bottom - MARGIN.top }));
    }
    const labels: SVGElement[] = [];
    for (const level of levels) {
      const y = this.y(level.price);
      root.append(svg('line', { class: 'grid', x1: left, x2: right, y1: y, y2: y }));
      const text = svg('text', { class: 'axis', x: left - 8, y: y + 4, 'text-anchor': 'end' });
      text.textContent = level.text;
      labels.push(text);
    }
    for (const segment of segments) {
      const path = segment.samples.map((s, i) => (i === 0 ? `M${this.x(s.at)},${this.y(s.price)}` : `H${this.x(s.at)}V${this.y(s.price)}`));
      path.push(`H${Math.max(this.x(segment.end), this.x(segment.samples.at(-1)!.at) + 1)}`);
      root.append(svg('path', { class: 'line', d: path.join('') }));
    }
    const count = Math.max(2, Math.min(5, Math.floor(width / 150)));
    for (let i = 0; i < count; i++) {
      const at = from + ((to - from) * i) / (count - 1);
      const anchor = i === 0 ? 'start' : i === count - 1 ? 'end' : 'middle';
      const text = svg('text', { class: 'axis', x: this.x(at), y: HEIGHT - 8, 'text-anchor': anchor });
      text.textContent = axisTime(at, to - from);
      labels.push(text);
    }
    this.crosshair = svg('line', { class: 'crosshair', y1: MARGIN.top, y2: bottom, visibility: 'hidden' });
    this.marker = svg('circle', { class: 'marker', r: 4.5, visibility: 'hidden' });
    root.append(...labels, this.crosshair, this.marker);
    this.tooltip.hidden = true;
    this.root.setAttribute('aria-label', data.label);
    this.root.replaceChildren(root, this.tooltip);
  }

  private selectNearest(clientX: number): void {
    const position = clientX - this.root.getBoundingClientRect().left;
    let best = -1;
    let distance = Infinity;
    this.samples.forEach((s, i) => {
      const d = Math.abs(this.x(s.at) - position);
      if (d < distance) [best, distance] = [i, d];
    });
    this.select(best);
  }

  private select(index: number): void {
    this.selected = index;
    const sample = this.samples[index];
    const visibility = sample ? 'visible' : 'hidden';
    this.crosshair?.setAttribute('visibility', visibility);
    this.marker?.setAttribute('visibility', visibility);
    this.tooltip.hidden = !sample;
    if (!sample || !this.data) return;
    const x = this.x(sample.at);
    this.crosshair?.setAttribute('x1', String(x));
    this.crosshair?.setAttribute('x2', String(x));
    this.marker?.setAttribute('cx', String(x));
    this.marker?.setAttribute('cy', String(this.y(sample.price)));
    const value = el('strong');
    setText(value, formatPrice(sample.text, this.data.currency));
    this.tooltip.replaceChildren(value, el('span', {}, formatDateTime(sample.at)));
    const half = this.tooltip.offsetWidth / 2;
    this.tooltip.style.left = `${Math.min(Math.max(x, half + 4), this.root.clientWidth - half - 4)}px`;
  }
}

const axisNumber = new Intl.NumberFormat('id-ID', { maximumFractionDigits: 8 });

/** The currency is already named beside the chart. */
function axisPrice(price: number): string {
  return axisNumber.format(price);
}

function axisTime(at: number, span: number): string {
  const zone = { timeZone: 'Asia/Jakarta' } as const;
  const options: Intl.DateTimeFormatOptions =
    span <= 2 * 86_400_000
      ? { ...zone, hour: '2-digit', minute: '2-digit', hourCycle: 'h23' }
      : span <= 60 * 86_400_000
        ? { ...zone, day: 'numeric', month: 'short' }
        : { ...zone, month: 'short', year: 'numeric' };
  const text = new Intl.DateTimeFormat('id-ID', options).format(at);
  return span <= 2 * 86_400_000 ? text.replace('.', ':') : text;
}
