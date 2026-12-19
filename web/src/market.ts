import { el, setText } from './dom';
import { ServerClock } from './clock';
import { exchangeName, formatAge, formatDecimal, formatPrice, formatTime } from './format';
import type { Comparison, MarketMessage, Quote, Side, Status } from './types';

const RECENT_TRADE_MS = 60_000;

const icons: Record<Status | 'offline', string> = { current: '●', stale: '▲', unavailable: '■', offline: '○' };

const rateProblems: Record<string, string> = {
  rate_missing: 'kurs USDT/IDR belum ada',
  rate_interrupted: 'kurs USDT/IDR sedang terganggu',
  rate_too_old: 'kurs USDT/IDR lebih dari 5 menit',
};

const comparisonProblems: Record<string, string> = {
  only_one_independent_market: 'Hanya satu pasar independen yang punya harga terbaru, jadi belum ada pembandingnya.',
  no_comparable_price: 'Belum ada harga terbaru yang dapat dibandingkan.',
};

interface Row {
  root: HTMLTableRowElement;
  price: HTMLElement;
  idr: HTMLElement;
  idrNote: HTMLElement;
  status: HTMLElement;
  statusIcon: HTMLElement;
  statusText: HTMLElement;
  age: HTMLElement;
}

interface Section {
  comparison: HTMLElement;
  body: HTMLElement;
}

const keyOf = (q: Quote) => `${q.exchange} ${q.pair}`;

export class MarketPage {
  private readonly quotes = new Map<string, Quote>();
  private readonly comparisons = new Map<string, Comparison>();
  private readonly rows = new Map<string, Row>();
  private readonly sections = new Map<string, Section>();
  private readonly exchanges = new Map<string, { icon: HTMLElement; text: HTMLElement; root: HTMLElement }>();
  private readonly clock = new ServerClock();
  private live = false;

  constructor(
    private readonly main: HTMLElement,
    private readonly exchangeList: HTMLElement,
    private readonly banner: HTMLElement,
    private readonly announcer: HTMLElement,
    private readonly openHistory: (quote: Quote) => void,
  ) {
    main.append(el('p', { class: 'loading' }, 'Memuat harga…'));
    main.setAttribute('aria-busy', 'true');
    setInterval(() => this.refreshAges(), 1000);
  }

  setServerTime(serverTime: number): void {
    this.clock.sync(serverTime);
  }

  now(): number {
    return this.clock.now();
  }

  setLive(live: boolean): void {
    const changed = live !== this.live;
    this.live = live;
    document.body.classList.toggle('offline', !live);
    this.banner.hidden = live;
    setText(this.banner, live ? '' : 'Koneksi terputus. Harga tidak lagi langsung. Menyambungkan ulang…');
    if (changed) {
      for (const quote of this.quotes.values()) this.renderQuote(quote, false);
      for (const c of this.comparisons.values()) this.renderComparison(c);
      this.renderExchanges();
    }
  }

  apply(message: MarketMessage, isSnapshot: boolean): void {
    if (this.rows.size === 0) {
      this.main.replaceChildren();
      this.main.removeAttribute('aria-busy');
    }
    const news: string[] = [];
    for (const quote of message.quotes) {
      const before = this.quotes.get(keyOf(quote));
      this.quotes.set(keyOf(quote), quote);
      this.renderQuote(quote, !isSnapshot && before?.price !== quote.price);
      if (before && before.status !== quote.status) {
        news.push(`${exchangeName(quote.exchange)} ${quote.pair}: ${this.statusText(quote)}`);
      }
    }
    for (const comparison of message.comparisons) {
      this.comparisons.set(comparison.asset, comparison);
      this.renderComparison(comparison);
    }
    this.renderExchanges();
    // Screen readers hear status changes only, never every price.
    if (news.length) setText(this.announcer, news.join('. '));
  }

  private section(asset: string): Section {
    const existing = this.sections.get(asset);
    if (existing) return existing;
    const title = `harga-${asset.toLowerCase()}`;
    const comparison = el('div', { class: 'comparison' });
    const body = el('tbody');
    const heads = ['Bursa', 'Pasangan', 'Harga asli', 'Nilai dalam IDR', 'Status', 'Transaksi terakhir'];
    const table = el(
      'table',
      { class: 'quotes' },
      el('caption', { class: 'visually-hidden' }, `Harga ${asset} per bursa`),
      el(
        'thead',
        {},
        el('tr', {}, ...heads.map((h) => el('th', { scope: 'col' }, h)), el('th', { scope: 'col' }, el('span', { class: 'visually-hidden' }, 'Riwayat'))),
      ),
      body,
    );
    this.main.append(
      el(
        'section',
        { 'aria-labelledby': title },
        el('h2', { id: title }, asset === 'BTC' ? 'Bitcoin (BTC)' : asset === 'USDT' ? 'Tether (USDT)' : asset),
        comparison,
        table,
        el('p', { class: 'note' }, 'Binance dan Tokocrypto memakai pasar yang sama untuk pasangan ini, jadi dihitung sebagai satu harga.'),
      ),
    );
    const section = { comparison, body };
    this.sections.set(asset, section);
    return section;
  }

  private row(quote: Quote): Row {
    const existing = this.rows.get(keyOf(quote));
    if (existing) return existing;
    const cell = (label: string, ...children: Node[]) => el('td', { 'data-label': label }, el('div', {}, ...children));
    const price = el('span', { class: 'price' });
    const idr = el('span', { class: 'price' });
    const idrNote = el('span', { class: 'detail' });
    const statusIcon = el('span', { 'aria-hidden': 'true' });
    const statusText = el('span');
    const status = el('span', { class: 'status' }, statusIcon, statusText);
    const age = el('span');
    const button = el('button', { type: 'button', class: 'quiet' }, 'Riwayat');
    button.setAttribute('aria-label', `Riwayat harga ${quote.pair} di ${exchangeName(quote.exchange)}`);
    button.addEventListener('click', () => this.openHistory(this.quotes.get(keyOf(quote)) ?? quote));
    const root = el(
      'tr',
      {},
      el('th', { scope: 'row' }, exchangeName(quote.exchange)),
      cell('Pasangan', el('span', {}, quote.pair)),
      cell('Harga asli', price),
      cell('Nilai dalam IDR', idr, idrNote),
      cell('Status', status),
      cell('Transaksi terakhir', age),
      el('td', { class: 'action' }, button),
    );
    const row = { root, price, idr, idrNote, status, statusIcon, statusText, age };
    this.rows.set(keyOf(quote), row);
    this.section(quote.base).body.append(root);
    return row;
  }

  private renderQuote(quote: Quote, priceChanged: boolean): void {
    const row = this.row(quote);
    const shown = this.live ? quote.status : 'offline';
    row.root.dataset.status = shown;
    setText(row.price, quote.price ? formatPrice(quote.price, quote.quote) : 'Harga tidak tersedia');
    if (priceChanged) {
      row.price.classList.remove('changed');
      void row.price.offsetWidth; // restarts the highlight
      row.price.classList.add('changed');
    }

    const idr = quote.idr;
    setText(row.idr, idr?.value ? formatPrice(idr.value, 'IDR') : '–');
    row.idr.classList.toggle('unusable', idr !== null && !idr.usable);
    let note = '';
    if (idr?.method === 'converted') {
      const rate = idr.rate && idr.rateTradeAt ? `kurs ${formatPrice(idr.rate, 'IDR')} pukul ${formatTime(idr.rateTradeAt, this.now())}` : '';
      note = idr.usable ? `Dikonversi, ${rate}` : `Konversi tidak dapat dipakai: ${rateProblems[idr.reason ?? ''] ?? 'kurs bermasalah'}`;
    }
    setText(row.idrNote, note);

    setText(row.statusIcon, icons[shown]);
    setText(row.statusText, this.statusText(quote));
    this.renderAge(quote, row);
  }

  private statusText(quote: Quote): string {
    if (!this.live) return 'Tidak langsung';
    if (quote.status === 'stale') return `Tertunda sejak ${formatTime(quote.statusSince, this.now())}`;
    if (quote.status === 'unavailable') return quote.price ? 'Tidak tersedia, harga terakhir yang diketahui' : 'Tidak tersedia';
    return this.isQuiet(quote) ? 'Terhubung, belum ada transaksi baru' : 'Terkini';
  }

  private isQuiet(quote: Quote): boolean {
    return quote.lastTradeAt !== null && this.now() - Date.parse(quote.lastTradeAt) > RECENT_TRADE_MS;
  }

  private renderAge(quote: Quote, row: Row): void {
    if (!quote.lastTradeAt) {
      setText(row.age, '–');
      return;
    }
    const age = this.now() - Date.parse(quote.lastTradeAt);
    setText(row.age, quote.status === 'current' && this.live ? formatAge(age) : formatTime(quote.lastTradeAt, this.now()));
    row.age.title = formatTime(quote.lastTradeAt, this.now());
  }

  private refreshAges(): void {
    for (const [key, quote] of this.quotes) {
      const row = this.rows.get(key);
      if (!row) continue;
      this.renderAge(quote, row);
      setText(row.statusText, this.statusText(quote));
    }
  }

  private renderComparison(c: Comparison): void {
    const root = this.section(c.asset).comparison;
    if (!this.live) {
      root.replaceChildren(el('p', { class: 'empty' }, 'Perbandingan akan tampil lagi setelah tersambung.'));
      return;
    }
    if (!c.available || !c.lowest || !c.highest || c.difference === null) {
      root.replaceChildren(el('p', { class: 'empty' }, comparisonProblems[c.reason ?? ''] ?? 'Perbandingan belum tersedia.'));
      return;
    }
    const side = (label: string, s: Side) =>
      el(
        'div',
        {},
        el('dt', {}, label),
        el('dd', { class: 'figure' }, formatPrice(s.value, 'IDR')),
        el('dd', { class: 'detail' }, s.exchanges.map(exchangeName).join(' dan ') + (s.exchanges.length > 1 ? ' (pasar yang sama)' : '') + (s.method === 'converted' ? ', dikonversi dari USDT' : ', harga IDR langsung')),
      );
    root.replaceChildren(
      el(
        'dl',
        {},
        side('Terendah', c.lowest),
        side('Tertinggi', c.highest),
        el(
          'div',
          {},
          el('dt', {}, 'Selisih'),
          el('dd', { class: 'figure' }, formatPrice(c.difference, 'IDR')),
          el('dd', { class: 'detail' }, `${formatDecimal(c.differencePercent ?? '0')}%. Belum termasuk biaya dan belum tentu dapat ditransaksikan.`),
        ),
      ),
    );
  }

  private renderExchanges(): void {
    const rank: Record<Status, number> = { current: 0, stale: 1, unavailable: 2 };
    const labels = { current: 'terhubung', stale: 'tertunda', unavailable: 'tidak tersedia', offline: 'tidak langsung' };
    const worst = new Map<string, Status>();
    for (const q of this.quotes.values()) {
      const known = worst.get(q.exchange);
      if (!known || rank[q.status] > rank[known]) worst.set(q.exchange, q.status);
    }
    for (const [exchange, status] of worst) {
      let item = this.exchanges.get(exchange);
      if (!item) {
        const icon = el('span', { 'aria-hidden': 'true' });
        const text = el('span');
        const root = el('li', { class: 'status' }, icon, text);
        this.exchangeList.append(root);
        item = { icon, text, root };
        this.exchanges.set(exchange, item);
      }
      const shown = this.live ? status : 'offline';
      item.root.dataset.status = shown;
      setText(item.icon, icons[shown]);
      setText(item.text, `${exchangeName(exchange)} ${labels[shown]}`);
    }
  }
}
