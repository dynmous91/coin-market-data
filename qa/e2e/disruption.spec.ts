import { expect, market, test, timed, world } from './environment';

const DETECTION = 10_000;
const RECOVERY = 30_000;

test('E2E-10 | a silent exchange is isolated, explained and recovers', async ({ view, measured }) => {
  test.setTimeout(120_000);
  await world.reset();
  await view.open();
  await world.fault('binance', 'silent');
  const detected = await timed(() => expect(view.cell('binance', 'BTC/IDR', 'status')).toContainText(/Tertunda sejak \d\d:\d\d:\d\d/, { timeout: DETECTION }));
  await measured('Disruption visible after', `${detected} ms`, `${DETECTION} ms`);
  await expect(view.exchangeStatus('binance')).toContainText('tertunda');
  await expect(view.cell('binance', 'BTC/IDR', 'price')).toHaveText('Rp871.000.000');
  for (const exchange of ['indodax', 'tokocrypto'] as const) {
    await expect(view.cell(exchange, 'BTC/IDR', 'status')).toContainText('Terkini');
    await expect(view.exchangeStatus(exchange)).toContainText('terhubung');
  }
  // Tokocrypto alone now represents the shared market.
  await expect(view.asset('Bitcoin (BTC)').locator('dl')).not.toContainText('Binance');

  const during = await world.operator();
  expect(during.disruptions[0]).toMatchObject({ exchange: 'binance', cause: 'connection_silent', endedAt: null });

  await expect(view.cell('binance', 'BTC/IDR', 'status')).toContainText('Tidak tersedia, harga terakhir yang diketahui', { timeout: 35_000 });
  await world.trade('binance', 'BTC/IDR', '872000000', { unseen: true });
  await world.fault('binance', 'answering');
  const recovered = await timed(() => expect(view.cell('binance', 'BTC/IDR', 'status')).toContainText('Terkini', { timeout: RECOVERY }));
  await measured('Recovered after', `${recovered} ms`, `${RECOVERY} ms`);
  await expect(view.cell('binance', 'BTC/IDR', 'price')).toHaveText('Rp872.000.000');

  const after = await world.operator();
  expect(after.disruptions).toHaveLength(1);
  expect(Date.parse(after.disruptions[0].endedAt)).toBeGreaterThan(Date.parse(after.disruptions[0].startedAt));
  expect(after.exchanges.find((e: { exchange: string }) => e.exchange === 'binance')).toMatchObject({ status: 'current' });
});

test('E2E-11 | one silent pair is marked without blaming the exchange', async ({ page, view, measured }) => {
  await world.reset();
  await view.open();
  await world.fault('tokocrypto', 'drop', 'BTC/IDR');
  await world.trade('tokocrypto', 'BTC/IDR', '873000000', { unseen: true });
  const detected = await timed(() => expect(view.cell('tokocrypto', 'BTC/IDR', 'price')).toHaveText('Rp873.000.000', { timeout: DETECTION + RECOVERY }));
  await measured('Missed trade shown after', `${detected} ms`, `${DETECTION + RECOVERY} ms`);
  // Screen readers are told about the interruption and the recovery.
  await expect(page.getByRole('status').filter({ hasText: 'Tokocrypto BTC/IDR' })).toBeAttached();
  await expect(view.cell('tokocrypto', 'BTC/IDR', 'status')).toContainText('Terkini');
  const { disruptions } = await world.operator();
  expect(disruptions).toHaveLength(1);
  expect(disruptions[0]).toMatchObject({ exchange: 'tokocrypto', pairs: ['BTC/IDR'], cause: 'subscription_silent' });
  await world.trade('tokocrypto', 'BTC/IDR', '873000001');
  await expect(view.cell('tokocrypto', 'BTC/IDR', 'price')).toHaveText('Rp873.000.001');
});

test('E2E-12 | an interrupted rate marks the conversion, not the price', async ({ view }) => {
  await world.reset({ trades: market({ 'indodax BTC/IDR': null }) });
  await view.open();
  await expect(view.asset('Bitcoin (BTC)')).toContainText('Selisih');
  await world.fault('indodax', 'silent');
  await expect(view.cell('indodax', 'BTC/USDT', 'idr')).toContainText('kurs USDT/IDR sedang terganggu', { timeout: DETECTION });
  await expect(view.cell('indodax', 'BTC/USDT', 'price')).toHaveText('47.185,94 USDT');
  await expect(view.asset('Bitcoin (BTC)')).toContainText('Hanya satu pasar independen');
});

test('E2E-13 | every exchange failing at once leaves no price called current', async ({ view }) => {
  await world.reset();
  await view.open();
  for (const exchange of ['indodax', 'binance', 'tokocrypto'] as const) await world.fault(exchange, 'silent');
  await expect(view.page.getByRole('cell', { name: /Tertunda sejak/ })).toHaveCount(9, { timeout: DETECTION });
  await expect(view.page.getByRole('cell', { name: 'Terkini' })).toHaveCount(0);
  await expect(view.asset('Bitcoin (BTC)')).toContainText('Belum ada harga terbaru yang dapat dibandingkan');
  // The customer's own connection is fine, so the page must not claim otherwise.
  await expect(view.banner).toBeHidden();
  for (const exchange of ['indodax', 'binance', 'tokocrypto'] as const) await world.fault(exchange, 'answering');
  await expect(view.page.getByRole('cell', { name: 'Terkini' })).toHaveCount(9, { timeout: RECOVERY });
});

for (const [id, name, network] of [
  ['E2E-14', 'a frozen customer connection is admitted', 'frozen'],
  ['E2E-15', 'a cut customer connection is admitted', 'cut'],
] as const) {
  test(`${id} | ${name}`, async ({ view, measured }) => {
    await world.reset();
    await view.open();
    await world.viewerNetwork(network);
    const noticed = await timed(() => expect(view.banner).toContainText('Koneksi terputus. Harga tidak lagi langsung.', { timeout: DETECTION }));
    await measured('Banner shown after', `${noticed} ms`, `${DETECTION} ms`);
    await expect(view.page.getByRole('cell', { name: 'Tidak langsung' })).toHaveCount(9);
    await expect(view.page.getByText('Selisih')).toHaveCount(0);
    await expect(view.cell('indodax', 'BTC/IDR', 'price')).toHaveText('Rp871.000.000');

    await world.trade('indodax', 'BTC/IDR', '872000000');
    await world.viewerNetwork('open');
    await expect(view.banner).toBeHidden({ timeout: RECOVERY });
    await expect(view.cell('indodax', 'BTC/IDR', 'price')).toHaveText('Rp872.000.000');
    await expect(view.asset('Bitcoin (BTC)')).toContainText('Selisih');
  });
}

test('E2E-16 | the page survives a restart of the service', async ({ view }) => {
  await world.reset();
  await view.open();
  await world.service(false);
  await expect(view.banner).toBeVisible({ timeout: DETECTION });
  await world.trade('binance', 'BTC/IDR', '874000000');
  await world.service(true);
  await expect(view.banner).toBeHidden({ timeout: RECOVERY });
  await expect(view.cell('binance', 'BTC/IDR', 'price')).toHaveText('Rp874.000.000');
  await expect(view.page.getByRole('cell', { name: 'Terkini' })).toHaveCount(9, { timeout: RECOVERY });
});
