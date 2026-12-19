import { expect, test as base, type Locator, type Page } from '@playwright/test';
import * as allure from 'allure-js-commons';
// @ts-expect-error plain JavaScript shared with the runner
import { readScenarios } from '../lib/scenarios.mjs';

const CONTROL = 'http://127.0.0.1:18182';

export type Exchange = 'indodax' | 'binance' | 'tokocrypto';
export type Pair = 'BTC/IDR' | 'BTC/USDT' | 'USDT/IDR';
type Network = 'open' | 'frozen' | 'cut';

export interface Trade {
  exchange: Exchange;
  pair: Pair;
  price: string;
  at?: string;
  unseen?: boolean;
}

interface Reset {
  trades?: Trade[];
  recording?: boolean;
  history?: {
    startedAt: string;
    prices: { exchange: Exchange; pair: Pair; at: string; price: string }[];
    gaps?: { exchange: Exchange; pair: Pair; from: string; to: string }[];
  };
}

async function post(path: string, body: object): Promise<void> {
  const reply = await fetch(CONTROL + path, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(body) });
  if (!reply.ok) throw new Error(`${path}: ${reply.status} ${await reply.text()}`);
}

const names: Record<Exchange, string> = { indodax: 'Indodax', binance: 'Binance', tokocrypto: 'Tokocrypto' };
const FAULTS = { silent: 'goes silent', answering: 'answers again', disconnect: 'disconnects', drop: 'stops sending updates' };

const step = <T>(name: string, body: () => Promise<T>): Promise<T> => base.step(name, body);

/** Makes things happen to the real service: exchanges trade or fail, networks break. Each is a step in the report. */
export const world = {
  reset: (how: Reset = {}) => step('Start from a fresh service, exchanges and history', () => post('/reset', how)),
  trade: (exchange: Exchange, pair: Pair, price: string, more: Partial<Trade> = {}) =>
    step(`${names[exchange]} trades ${pair} at ${price}${more.unseen ? ', without reporting it live' : ''}`, () => post('/trade', { exchange, pair, price, ...more })),
  /** A trade that is not a step, for constant traffic. */
  tradeQuietly: (exchange: Exchange, pair: Pair, price: string) => post('/trade', { exchange, pair, price }),
  fault: (exchange: Exchange, fault: 'silent' | 'answering' | 'disconnect' | 'drop', pair?: Pair) =>
    step(`${names[exchange]} ${FAULTS[fault]}${pair ? ` for ${pair}` : ''}`, () => post('/exchange', { exchange, fault, pair })),
  viewerNetwork: (viewer: Network) => step(`The customer's connection is ${viewer}`, () => post('/network', { viewer })),
  databaseNetwork: (database: Network) => step(`The history database connection is ${database}`, () => post('/network', { database })),
  service: (running: boolean) => step(running ? 'The service starts again' : 'The service stops', () => post('/service', { running })),
  operator: () => step('An operator reads the status', async () => (await fetch(`${CONTROL}/operator`)).json()),
};

const exchanges: Exchange[] = ['indodax', 'binance', 'tokocrypto'];
const prices: Record<Pair, string> = { 'BTC/IDR': '871000000', 'BTC/USDT': '47185.94', 'USDT/IDR': '18470' };

export const secondsAgo = (seconds: number) => new Date(Math.floor(Date.now() / 1000 - seconds) * 1000).toISOString();

/** One trade in each quotation, except where changed. `null` means the pair never traded. */
export function market(changes: Partial<Record<`${Exchange} ${Pair}`, Partial<Trade> | null>> = {}): Trade[] {
  return exchanges.flatMap((exchange) =>
    (Object.keys(prices) as Pair[]).flatMap((pair) => {
      const change = changes[`${exchange} ${pair}`];
      return change === null ? [] : [{ exchange, pair, price: prices[pair], ...change }];
    }),
  );
}

/** The market page as a customer reads it. */
export class MarketView {
  constructor(readonly page: Page) {}

  async open(): Promise<void> {
    await step('A customer opens the page', async () => {
      await this.page.goto('/');
      await expect(this.page.getByRole('rowheader')).toHaveCount(9);
    });
  }

  row(exchange: Exchange, pair: Pair): Locator {
    return this.page
      .getByRole('row')
      .filter({ has: this.page.getByRole('rowheader', { name: names[exchange], exact: true }) })
      .filter({ has: this.page.getByRole('cell', { name: pair, exact: true }) });
  }

  cell(exchange: Exchange, pair: Pair, column: 'price' | 'idr' | 'status' | 'age'): Locator {
    const position = { price: 1, idr: 2, status: 3, age: 4 }[column];
    return this.row(exchange, pair).getByRole('cell').nth(position);
  }

  asset(name: 'Bitcoin (BTC)' | 'Tether (USDT)'): Locator {
    return this.page.getByRole('region', { name });
  }

  get banner(): Locator {
    return this.page.getByRole('alert');
  }

  exchangeStatus(exchange: Exchange): Locator {
    return this.page.getByRole('list', { name: 'Status bursa' }).getByRole('listitem').filter({ hasText: names[exchange] });
  }

  async openHistory(exchange: Exchange, pair: Pair): Promise<Locator> {
    await step(`The customer opens the ${pair} history of ${names[exchange]}`, () =>
      this.page.getByRole('button', { name: `Riwayat harga ${pair} di ${names[exchange]}` }).click(),
    );
    return this.page.getByRole('dialog', { name: `Riwayat ${pair} di ${names[exchange]}` });
  }
}

const scenarios = readScenarios();

export const test = base.extend<{ view: MarketView; described: void; measured: (name: string, value: string, limit: string) => Promise<void> }>({
  view: async ({ page }, use) => use(new MarketView(page)),
  measured: async ({}, use) =>
    use(async (name, value, limit) => {
      console.log(`    ${name}: ${value} (limit ${limit})`);
      // Excluded from the test's identity: it differs in every run, which would break the test's history.
      await allure.parameter(name, `${value} (limit ${limit})`, { excluded: true });
    }),
  // Attaches the scenario to the report. A test without one is an error.
  described: [
    async ({}, use, info) => {
      const s = scenarios.get(info.title.split(' ')[0]);
      if (!s || s.name !== info.title) throw new Error(`"${info.title}" is not in docs/TEST-SCENARIOS.md`);
      await allure.labels(...s.labels);
      await allure.description(s.description);
      await use();
    },
    { auto: true },
  ],
});

export { expect };

/** Milliseconds until `check` passes. */
export async function timed(check: () => Promise<unknown>): Promise<number> {
  const started = Date.now();
  await check();
  return Date.now() - started;
}
