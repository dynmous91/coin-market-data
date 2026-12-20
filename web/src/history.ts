import { PriceChart } from './chart';
import { el, setText } from './dom';
import { exchangeName, formatDateTime, formatPrice } from './format';
import type { Gap, Period, Point, PriceAt, Quote } from './types';

const HOUR = 3_600_000;
const DAY = 24 * HOUR;

const ranges = [
  { label: '1 jam', span: HOUR },
  { label: '1 hari', span: DAY },
  { label: '1 minggu', span: 7 * DAY },
  { label: '1 bulan', span: 30 * DAY },
  { label: '1 tahun', span: 365 * DAY },
  { label: 'Semua', span: Infinity },
];

const doubts: Record<string, string> = {
  recording_gap: 'Sebagian periode sebelum waktu ini tidak terekam, jadi mungkin ada transaksi yang lebih baru.',
  not_yet_recorded: 'Waktu ini baru saja lewat dan belum selesai direkam.',
  recording_interrupted: 'Perekaman sedang terhenti, jadi mungkin ada transaksi yang lebih baru.',
  minute_detail_only: 'Menit ini hanya tersimpan per menit, jadi harga pada detik ini tidak pasti.',
};

const rateProblems: Record<string, string> = {
  rate_missing: 'kurs USDT/IDR belum terekam',
  rate_too_old: 'kurs USDT/IDR saat itu lebih dari 5 menit',
  rate_uncertain: 'kurs USDT/IDR saat itu tidak terekam lengkap',
};

class RequestError extends Error {
  constructor(
    readonly code: string,
    readonly recordingStartedAt?: string,
  ) {
    super(code);
  }
}

async function request<T>(path: string, params: Record<string, string>, signal?: AbortSignal): Promise<T> {
  const response = await fetch(`${path}?${new URLSearchParams(params)}`, { signal });
  if (response.ok) return (await response.json()) as T;
  const body = (await response.json().catch(() => null)) as { error?: { code: string; recordingStartedAt?: string } } | null;
  throw new RequestError(body?.error?.code ?? 'unknown', body?.error?.recordingStartedAt ?? undefined);
}

function explain(error: unknown): string {
  if (error instanceof RequestError) {
    if (error.code === 'before_recording') {
      return error.recordingStartedAt
        ? `Perekaman baru dimulai ${formatDateTime(error.recordingStartedAt)}. Harga sebelum itu tidak tersedia.`
        : 'Perekaman untuk pasangan ini belum dimulai.';
    }
    if (error.code === 'history_unavailable') return 'Riwayat harga sedang tidak tersedia. Harga langsung tetap berjalan.';
    if (error.code === 'too_many_requests') return 'Terlalu banyak permintaan. Coba lagi sebentar.';
    if (error.code === 'bad_request') return 'Waktu tidak valid. Pilih waktu yang sudah lewat.';
  }
  return 'Riwayat tidak dapat dimuat. Periksa koneksi lalu coba lagi.';
}

/** Finest detail that keeps the number of points readable. */
export function intervalFor(span: number): '1m' | '1h' | '1d' {
  return span <= DAY * 1.1 ? '1m' : span <= DAY * 40 ? '1h' : '1d';
}

/** Reads a period to its end. The service sends it in parts, cut wherever a part is full. */
export async function readAll(from: number, readPart: (from: number) => Promise<Period>): Promise<Pick<Period, 'points' | 'gaps' | 'currency'>> {
  const points: Point[] = [];
  const gaps: Gap[] = [];
  for (let start = from; ; ) {
    const part = await readPart(start);
    points.push(...part.points);
    for (const gap of part.gaps) {
      // A gap that was cut in two is still one gap.
      const cut = Date.parse(gap.from) === start && gaps.find((g) => Date.parse(g.to) === start && g.state === gap.state);
      if (cut) cut.to = gap.to;
      else gaps.push({ ...gap });
    }
    if (!part.nextFrom) return { points, gaps, currency: part.currency };
    const next = Date.parse(part.nextFrom);
    if (!(next > start)) throw new Error('The history does not continue');
    start = next;
  }
}

export class HistoryDialog {
  private readonly dialog = el('dialog', { 'aria-labelledby': 'history-title' });
  private readonly title = el('h2', { id: 'history-title' });
  private readonly chart = new PriceChart();
  private readonly frame = el('div', { class: 'chart-frame' });
  private readonly message = el('p', { class: 'message', role: 'status' });
  private readonly gaps = el('div', { class: 'gaps' });
  private readonly tableBody = el('tbody');
  private readonly priceHead = el('th', { scope: 'col' });
  private readonly rangeButtons: HTMLButtonElement[];
  private readonly currency = el('select', { id: 'history-currency' });
  private readonly currencyField = el('label', { for: 'history-currency' }, 'Mata uang ', this.currency);
  private readonly moment = el('input', { type: 'datetime-local', step: '1', id: 'history-moment', required: '' });
  private readonly answer = el('div', { class: 'answer', role: 'status' });
  private quote?: Quote;
  private range = ranges[0]!;
  private recordingStartedAt?: number;
  private loading?: AbortController;

  constructor(private readonly now: () => number) {
    this.rangeButtons = ranges.map((range) => {
      const button = el('button', { type: 'button' }, range.label);
      button.addEventListener('click', () => {
        this.range = range;
        void this.load();
      });
      return button;
    });
    this.currency.addEventListener('change', () => void this.load());
    const close = el('button', { type: 'button', class: 'quiet' }, 'Tutup');
    close.addEventListener('click', () => this.dialog.close());
    const form = el(
      'form',
      { class: 'moment' },
      el('label', { for: 'history-moment' }, 'Harga pada saat tertentu (WIB)'),
      el('div', { class: 'controls' }, this.moment, el('button', { type: 'submit', class: 'primary' }, 'Lihat harga')),
    );
    form.addEventListener('submit', (event) => {
      event.preventDefault();
      void this.lookUp();
    });
    this.frame.append(this.chart.root);
    this.dialog.append(
      el('div', { class: 'dialog-header' }, this.title, close),
      el('div', { class: 'controls' }, el('div', { class: 'ranges', role: 'group', 'aria-label': 'Periode' }, ...this.rangeButtons), this.currencyField),
      this.message,
      this.frame,
      this.gaps,
      form,
      this.answer,
      el(
        'details',
        {},
        el('summary', {}, 'Tampilkan sebagai tabel'),
        el('div', { class: 'table-scroll', tabindex: '0', role: 'region', 'aria-label': 'Tabel harga' }, el('table', {}, el('thead', {}, el('tr', {}, el('th', { scope: 'col' }, 'Waktu (WIB)'), this.priceHead)), this.tableBody)),
      ),
    );
    this.dialog.addEventListener('close', () => this.loading?.abort());
    document.body.append(this.dialog);
  }

  open(quote: Quote): void {
    this.quote = quote;
    this.range = ranges[0]!;
    this.recordingStartedAt = undefined;
    setText(this.title, `Riwayat ${quote.pair} di ${exchangeName(quote.exchange)}`);
    this.currencyField.hidden = quote.quote === 'IDR';
    this.currency.replaceChildren(el('option', { value: 'original' }, quote.quote), el('option', { value: 'idr' }, 'IDR'));
    this.answer.replaceChildren();
    this.moment.value = '';
    this.frame.hidden = true;
    this.gaps.replaceChildren();
    this.tableBody.replaceChildren();
    this.dialog.showModal();
    void this.load();
  }

  private async load(): Promise<void> {
    const quote = this.quote;
    if (!quote) return;
    this.loading?.abort();
    const loading = (this.loading = new AbortController());
    this.rangeButtons.forEach((b, i) => b.setAttribute('aria-pressed', String(ranges[i] === this.range)));
    setText(this.message, 'Memuat riwayat…');
    this.frame.classList.add('refreshing');
    const to = this.now();
    try {
      if (this.recordingStartedAt === undefined) {
        const first = await this.fetchPage(quote, to - HOUR, to, '1m', loading.signal);
        this.recordingStartedAt = Date.parse(first.recordingStartedAt);
      }
      const from = Math.max(to - this.range.span, this.recordingStartedAt);
      const interval = intervalFor(to - from);
      const { points, gaps, currency } = await readAll(from, (start) => this.fetchPage(quote, start, to, interval, loading.signal));
      this.render(quote, points, gaps, from, to, currency);
    } catch (error) {
      if (loading.signal.aborted) return;
      this.frame.hidden = true;
      this.gaps.replaceChildren();
      this.tableBody.replaceChildren();
      setText(this.message, explain(error));
    } finally {
      if (this.loading === loading) this.frame.classList.remove('refreshing');
    }
  }

  private fetchPage(quote: Quote, from: number, to: number, interval: string, signal: AbortSignal): Promise<Period> {
    return request<Period>(
      '/v1/history',
      {
        exchange: quote.exchange,
        pair: quote.pair,
        from: new Date(from).toISOString(),
        to: new Date(to).toISOString(),
        interval,
        currency: quote.quote === 'IDR' ? 'original' : this.currency.value,
      },
      signal,
    );
  }

  private render(quote: Quote, points: Point[], gaps: Gap[], from: number, to: number, currency: string): void {
    const priced = points.filter((p) => p.close !== null);
    const started = this.recordingStartedAt ?? from;
    const limited = started > to - this.range.span || this.range.span === Infinity;
    setText(
      this.message,
      priced.length === 0
        ? 'Tidak ada transaksi terekam pada periode ini.'
        : limited
          ? `Perekaman dimulai ${formatDateTime(started)}.`
          : '',
    );
    this.frame.hidden = priced.length === 0;
    if (priced.length) {
      const last = priced.at(-1)!;
      const label = `Grafik harga ${quote.pair} di ${exchangeName(quote.exchange)}, harga terakhir ${formatPrice(last.close!, currency)}. Gunakan tombol panah untuk membaca titik harga.`;
      this.chart.show({ points, gaps, from, to, currency, label });
    }
    const missing = gaps.filter((g) => g.state !== 'repaired');
    this.gaps.replaceChildren();
    if (missing.length) {
      const shown = missing.slice(-5).reverse();
      this.gaps.append(
        el('p', {}, `${missing.length} periode belum terekam lengkap dan ditandai pada grafik:`),
        el('ul', {}, ...shown.map((g) => el('li', {}, `${formatDateTime(g.from)} sampai ${formatDateTime(g.to)}${g.state === 'permanent' ? ' (data bursa tidak tersedia)' : ' (sedang diperbaiki)'}`))),
      );
    }
    setText(this.priceHead, `Harga penutup (${currency})`);
    this.tableBody.replaceChildren(
      ...points.toReversed().map((p) => el('tr', {}, el('td', {}, formatDateTime(p.at)), el('td', {}, p.close ? formatPrice(p.close, currency) : 'Kurs tidak tersedia'))),
    );
  }

  private async lookUp(): Promise<void> {
    const quote = this.quote;
    if (!quote || !this.moment.value) return;
    // The field has no time zone; customers read and enter Jakarta time.
    const at = new Date(`${this.moment.value}+07:00`);
    this.answer.replaceChildren(el('p', {}, 'Mencari harga…'));
    try {
      const found = await request<PriceAt>('/v1/history/at', { exchange: quote.exchange, pair: quote.pair, at: at.toISOString() });
      this.answer.replaceChildren(...describe(found));
    } catch (error) {
      this.answer.replaceChildren(el('p', {}, explain(error)));
    }
  }
}

function describe(found: PriceAt): HTMLElement[] {
  if (found.price === null || found.priceAt === null) {
    return [el('p', {}, 'Belum ada transaksi terekam sampai waktu itu.')];
  }
  const lines = [
    el('p', { class: 'figure' }, formatPrice(found.price, found.currency)),
    el('p', {}, `Transaksi terakhir ${found.detail === 'minute' ? 'dalam menit ' : ''}${formatDateTime(found.priceAt)}.`),
  ];
  if (found.idr.method === 'converted') {
    const { value, rate, rateAt, reason } = found.idr;
    lines.push(
      el(
        'p',
        {},
        value && rate && rateAt
          ? `Setara ${formatPrice(value, 'IDR')} dengan kurs ${formatPrice(rate, 'IDR')} pada ${formatDateTime(rateAt)}.`
          : `Nilai IDR tidak tersedia: ${rateProblems[reason ?? ''] ?? 'kurs tidak tersedia'}.`,
      ),
    );
  }
  if (!found.certain) {
    lines.push(el('p', { class: 'doubt' }, `▲ Belum pasti. ${doubts[found.reason ?? ''] ?? ''}`));
  }
  return lines;
}
