import { expect, market, secondsAgo, test, world } from './environment';

test('E2E-01 | a customer sees all nine quotations', async ({ page, view }) => {
  await world.reset();
  await view.open();
  for (const exchange of ['indodax', 'binance', 'tokocrypto'] as const) {
    await expect(view.cell(exchange, 'BTC/IDR', 'price')).toHaveText('Rp871.000.000');
    await expect(view.cell(exchange, 'BTC/USDT', 'price')).toHaveText('47.185,94 USDT');
    await expect(view.cell(exchange, 'USDT/IDR', 'price')).toHaveText('Rp18.470');
    for (const pair of ['BTC/IDR', 'BTC/USDT', 'USDT/IDR'] as const) {
      await expect(view.cell(exchange, pair, 'status')).toContainText('Terkini');
      await expect(view.cell(exchange, pair, 'age')).toHaveText(/baru saja|\d+ detik lalu/);
    }
    await expect(view.exchangeStatus(exchange)).toContainText('terhubung');
  }
  await expect(view.banner).toBeHidden();
  await expect(page).toHaveTitle('Harga BTC dan USDT | Client');
});

test('E2E-02 | a price change is shown within one second', async ({ page, view, measured }) => {
  await world.reset();
  await view.open();
  await view.cell('indodax', 'BTC/IDR', 'price').evaluate((cell) => {
    const seen: Record<string, number> = {};
    Object.assign(window, { seen });
    new MutationObserver(() => (seen[cell.textContent!] ??= Date.now())).observe(cell, { subtree: true, childList: true, characterData: true });
  });
  // Constant trading elsewhere, so that changes wait for the publishing window as they do in reality.
  let busy = true;
  const traffic = (async () => {
    for (let i = 0; busy; i++) {
      await world.tradeQuietly('binance', 'BTC/USDT', `47${185 + (i % 9)}.94`);
      await new Promise((resolve) => setTimeout(resolve, 50));
    }
  })();
  const sent: [string, number][] = [];
  await test.step('Indodax changes its BTC/IDR price 40 times', async () => {
    for (let i = 1; i <= 40; i++) {
      const price = 871_000_000 + i;
      sent.push([`Rp${price.toLocaleString('id-ID')}`, Date.now()]);
      await world.tradeQuietly('indodax', 'BTC/IDR', String(price));
      // Longer than the publishing window, at varying points within it.
      await page.waitForTimeout(520 + ((i * 137) % 400));
    }
  });
  busy = false;
  await traffic;
  const seen = await page.evaluate(() => (window as unknown as { seen: Record<string, number> }).seen);
  const delays = sent.map(([text, at]) => (seen[text] ?? Infinity) - at).sort((a, b) => a - b);
  const p95 = delays[Math.ceil(delays.length * 0.95) - 1]!;
  await measured('95% of 40 changes visible within', `${p95} ms`, '1000 ms');
  expect(p95).toBeLessThanOrEqual(1000);
});

test('E2E-03 | the cheapest market changes while the customer watches', async ({ view }) => {
  await world.reset({
    trades: market({ 'indodax BTC/IDR': { price: '1500000000' }, 'binance BTC/IDR': { price: '1498000000' }, 'tokocrypto BTC/IDR': { price: '1498000000' } }),
  });
  await view.open();
  const btc = view.asset('Bitcoin (BTC)');
  const side = (label: string) => btc.locator('dl > div').filter({ hasText: label });
  await expect(side('Terendah')).toContainText('Rp1.498.000.000');
  await expect(side('Terendah')).toContainText('Binance dan Tokocrypto (pasar yang sama)');
  await expect(side('Tertinggi')).toContainText('Indodax');
  await expect(side('Selisih')).toContainText('Rp2.000.000');

  await world.trade('indodax', 'BTC/IDR', '1502000000');
  await world.trade('binance', 'BTC/IDR', '1503000000');
  await world.trade('tokocrypto', 'BTC/IDR', '1503000000');
  await expect(side('Terendah')).toContainText('Rp1.502.000.000');
  await expect(side('Terendah')).toContainText('Indodax');
  await expect(side('Tertinggi')).toContainText('Rp1.503.000.000');
  await expect(side('Tertinggi')).toContainText('Binance dan Tokocrypto (pasar yang sama)');
  await expect(side('Selisih')).toContainText('Rp1.000.000');
  await expect(side('Selisih')).toContainText('0,07%');
  await expect(side('Selisih')).toContainText('Belum termasuk biaya');
});

test('E2E-04 | a converted price shows its original and its rate', async ({ view }) => {
  await world.reset({ trades: market({ 'indodax USDT/IDR': { price: '18478' } }) });
  await view.open();
  // 47,185.94 x 18,470 = 871,524,311.80 and x 18,478 = 871,901,799.32
  const binance = view.cell('binance', 'BTC/USDT', 'idr');
  await expect(binance).toContainText('Rp871.524.312');
  await expect(binance).toContainText(/Dikonversi, kurs Rp18\.470 pukul \d\d:\d\d:\d\d/);
  await expect(view.cell('binance', 'BTC/USDT', 'price')).toHaveText('47.185,94 USDT');
  await expect(view.cell('indodax', 'BTC/USDT', 'idr')).toContainText('Rp871.901.799');

  await world.trade('binance', 'USDT/IDR', '18500');
  await expect(binance).toContainText('Rp872.939.890');
  await expect(view.cell('indodax', 'BTC/USDT', 'idr')).toContainText('Rp871.901.799');
});

test('E2E-05 | without a rate the original price stays and is not compared', async ({ view }) => {
  await world.reset({ trades: market({ 'indodax BTC/IDR': null, 'indodax USDT/IDR': null }) });
  await view.open();
  await expect(view.cell('indodax', 'BTC/USDT', 'price')).toHaveText('47.185,94 USDT');
  await expect(view.cell('indodax', 'BTC/USDT', 'idr')).toContainText('kurs USDT/IDR belum ada');
  await expect(view.cell('indodax', 'USDT/IDR', 'price')).toHaveText('Harga tidak tersedia');
  await expect(view.cell('indodax', 'USDT/IDR', 'status')).toContainText('Tidak tersedia');
  await expect(view.asset('Bitcoin (BTC)')).toContainText('Hanya satu pasar independen');
  await expect(view.page.getByText(/Rp0\b/)).toHaveCount(0);
});

test('E2E-06 | a late copy of the shared market is never a price difference', async ({ view }) => {
  await world.reset({ trades: market({ 'indodax BTC/IDR': null, 'indodax BTC/USDT': null }) });
  await view.open();
  // Binance reports a trade that Tokocrypto has not delivered yet.
  await world.trade('binance', 'BTC/IDR', '875000000');
  await expect(view.cell('binance', 'BTC/IDR', 'price')).toHaveText('Rp875.000.000');
  await expect(view.cell('tokocrypto', 'BTC/IDR', 'price')).toHaveText('Rp871.000.000');
  const btc = view.asset('Bitcoin (BTC)');
  await expect(btc).toContainText('Hanya satu pasar independen');
  await expect(btc).not.toContainText('Selisih');
  await expect(btc).toContainText('Binance dan Tokocrypto memakai pasar yang sama');
});

test('E2E-07 | a quiet market stays connected but is not compared', async ({ view }) => {
  await world.reset({ trades: market({ 'indodax BTC/IDR': { at: secondsAgo(600) }, 'indodax BTC/USDT': { at: secondsAgo(600) } }) });
  await view.open();
  await expect(view.cell('indodax', 'BTC/IDR', 'status')).toContainText('Terhubung, belum ada transaksi baru');
  await expect(view.cell('indodax', 'BTC/IDR', 'age')).toHaveText('10 menit lalu');
  await expect(view.exchangeStatus('indodax')).toContainText('terhubung');
  await expect(view.asset('Bitcoin (BTC)')).toContainText('Hanya satu pasar independen');
  await expect(view.asset('Tether (USDT)')).toContainText('Selisih');
});

test('E2E-08 | an old conversion rate makes only the converted value unusable', async ({ view }) => {
  await world.reset({ trades: market({ 'binance USDT/IDR': { at: secondsAgo(360) } }) });
  await view.open();
  await expect(view.cell('binance', 'BTC/USDT', 'idr')).toContainText('kurs USDT/IDR lebih dari 5 menit');
  await expect(view.cell('binance', 'BTC/USDT', 'price')).toHaveText('47.185,94 USDT');
  await expect(view.cell('binance', 'BTC/USDT', 'status')).toContainText('Terkini');
  await expect(view.cell('tokocrypto', 'BTC/USDT', 'idr')).toContainText('Dikonversi');
});

test('E2E-09 | several customers see the same final prices', async ({ browser, view }) => {
  await world.reset();
  const others = await Promise.all(Array.from({ length: 5 }, async () => (await browser.newContext()).newPage()));
  const MarketView = view.constructor as new (page: typeof view.page) => typeof view;
  const views = [view, ...others.map((page) => new MarketView(page))];
  await Promise.all(views.map((v) => v.open()));
  for (let i = 2; i <= 31; i++) await world.trade('binance', 'BTC/USDT', `47200.${String(i).padStart(2, '0')}`);
  for (const v of views) await expect(v.cell('binance', 'BTC/USDT', 'price')).toHaveText('47.200,31 USDT');
  const comparisons = await Promise.all(views.map((v) => v.asset('Bitcoin (BTC)').locator('dl').innerText()));
  expect(new Set(comparisons).size).toBe(1);
  await Promise.all(others.map((page) => page.context().close()));
});
