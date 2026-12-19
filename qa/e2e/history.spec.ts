import type { Locator } from '@playwright/test';
import { expect, market, secondsAgo, test, world } from './environment';

/** Enters a moment the way a customer in any time zone does: as Jakarta time. */
async function ask(dialog: Locator, at: string): Promise<Locator> {
  // The browser drops seconds that are zero, and Playwright then rejects the longer form.
  const jakarta = new Date(Date.parse(at) + 7 * 3_600_000).toISOString().slice(0, 19).replace(/:00$/, '');
  await test.step(`The customer asks for the price at ${jakarta} WIB`, async () => {
    await dialog.getByLabel('Harga pada saat tertentu (WIB)').fill(jakarta);
    await dialog.getByRole('button', { name: 'Lihat harga' }).click();
  });
  return dialog.locator('.answer');
}

const wib = (at: string) => new Date(Date.parse(at) + 7 * 3_600_000).toISOString().slice(11, 19);

test('E2E-17 | the price at a past moment is the last trade before it', async ({ view }) => {
  const [first, second] = [secondsAgo(1800), secondsAgo(1200)];
  await world.reset({
    history: {
      startedAt: secondsAgo(3600),
      prices: [
        { exchange: 'indodax', pair: 'BTC/IDR', at: first, price: '870000000' },
        { exchange: 'indodax', pair: 'BTC/IDR', at: second, price: '871500000' },
      ],
    },
  });
  await view.open();
  const dialog = await view.openHistory('indodax', 'BTC/IDR');
  const later = (at: string, seconds: number) => new Date(Date.parse(at) + seconds * 1000).toISOString();

  let answer = await ask(dialog, later(first, -1));
  await expect(answer).toContainText('Belum ada transaksi terekam sampai waktu itu');
  for (const [at, price, traded] of [
    [first, 'Rp870.000.000', first],
    [later(second, -1), 'Rp870.000.000', first],
    [second, 'Rp871.500.000', second],
    [later(second, 300), 'Rp871.500.000', second],
  ] as const) {
    answer = await ask(dialog, at);
    await expect(answer).toContainText(price);
    await expect(answer).toContainText(wib(traded));
    await expect(answer).not.toContainText('Belum pasti');
  }
});

test('E2E-18 | a past USDT price is converted with the rate of that time', async ({ view }) => {
  await world.reset({
    history: {
      startedAt: secondsAgo(3600),
      prices: [
        { exchange: 'binance', pair: 'USDT/IDR', at: secondsAgo(1810), price: '18400' },
        { exchange: 'binance', pair: 'BTC/USDT', at: secondsAgo(1800), price: '47000' },
        { exchange: 'binance', pair: 'BTC/USDT', at: secondsAgo(900), price: '47100' },
      ],
    },
  });
  await view.open();
  const dialog = await view.openHistory('binance', 'BTC/USDT');
  let answer = await ask(dialog, secondsAgo(1790));
  await expect(answer).toContainText('47.000 USDT');
  await expect(answer).toContainText('Setara Rp864.800.000 dengan kurs Rp18.400');
  // Fifteen minutes later the only known rate is too old to use.
  answer = await ask(dialog, secondsAgo(890));
  await expect(answer).toContainText('47.100 USDT');
  await expect(answer).toContainText('Nilai IDR tidak tersedia: kurs USDT/IDR saat itu lebih dari 5 menit');
});

test('E2E-19 | impossible moments are explained', async ({ view }) => {
  await world.reset({ history: { startedAt: secondsAgo(3600), prices: [] } });
  await view.open();
  const dialog = await view.openHistory('indodax', 'BTC/IDR');
  await expect(await ask(dialog, secondsAgo(7200))).toContainText(/Perekaman baru dimulai .* Harga sebelum itu tidak tersedia/);
  await expect(await ask(dialog, secondsAgo(-3600))).toContainText('Waktu tidak valid. Pilih waktu yang sudah lewat.');
});

test('E2E-20 | a recording gap is visible and makes answers uncertain', async ({ view }) => {
  const [from, to] = [secondsAgo(1500), secondsAgo(900)];
  await world.reset({
    history: {
      startedAt: secondsAgo(3000),
      prices: [
        { exchange: 'indodax', pair: 'BTC/IDR', at: secondsAgo(1800), price: '870000000' },
        { exchange: 'indodax', pair: 'BTC/IDR', at: secondsAgo(600), price: '872000000' },
      ],
      gaps: [{ exchange: 'indodax', pair: 'BTC/IDR', from, to }],
    },
  });
  await view.open();
  const dialog = await view.openHistory('indodax', 'BTC/IDR');
  await expect(dialog.getByText('1 periode belum terekam lengkap')).toBeVisible();
  await expect(dialog.getByRole('listitem')).toContainText(wib(from));
  await expect(dialog.getByRole('listitem')).toContainText(wib(to));
  await expect(dialog.getByRole('listitem')).toContainText('data bursa tidak tersedia');
  // The line breaks at the gap: one piece before it and one after.
  await expect(dialog.locator('path.line')).toHaveCount(2);
  await expect(dialog.locator('rect.gap')).toHaveCount(1);

  const answer = await ask(dialog, secondsAgo(1200));
  await expect(answer).toContainText('Rp870.000.000');
  await expect(answer).toContainText('Belum pasti. Sebagian periode sebelum waktu ini tidak terekam');
  await expect(await ask(dialog, secondsAgo(590))).not.toContainText('Belum pasti');
});

test('E2E-21 | trades missed while stopped are found in the history', async ({ view }) => {
  test.setTimeout(90_000);
  await world.reset();
  await view.open();
  await world.service(false);
  await view.page.waitForTimeout(3000);
  await world.trade('binance', 'BTC/IDR', '869123456', { unseen: true });
  const missed = secondsAgo(0);
  await view.page.waitForTimeout(3000);
  await world.trade('binance', 'BTC/IDR', '871000001', { unseen: true });
  await world.service(true);
  await expect(view.banner).toBeHidden({ timeout: 30_000 });
  const dialog = await view.openHistory('binance', 'BTC/IDR');
  await expect(async () => {
    const answer = await ask(dialog, missed);
    await expect(answer).toContainText('Rp869.123.456', { timeout: 1000 });
    await expect(answer).not.toContainText('Belum pasti', { timeout: 1000 });
  }).toPass({ timeout: 45_000, intervals: [2000] });
});

test('E2E-22 | live prices continue without the history database', async ({ view }) => {
  test.setTimeout(90_000);
  await world.reset();
  await view.open();
  // History starts with the first whole second after connecting.
  await view.page.waitForTimeout(4000);
  await world.databaseNetwork('cut');
  await world.trade('indodax', 'BTC/IDR', '868000000');
  const during = secondsAgo(0);
  await expect(view.cell('indodax', 'BTC/IDR', 'price')).toHaveText('Rp868.000.000');
  let dialog = await view.openHistory('indodax', 'BTC/IDR');
  await expect(dialog).toContainText('Riwayat harga sedang tidak tersedia. Harga langsung tetap berjalan.', { timeout: 10_000 });
  await dialog.getByRole('button', { name: 'Tutup' }).click();

  await world.databaseNetwork('open');
  dialog = await view.openHistory('indodax', 'BTC/IDR');
  await expect(async () => {
    const answer = await ask(dialog, during);
    await expect(answer).toContainText('Rp868.000.000', { timeout: 1000 });
    await expect(answer).not.toContainText('Belum pasti', { timeout: 1000 });
  }).toPass({ timeout: 45_000, intervals: [2000] });
});

test('E2E-23 | history offers periods, currencies and a table', async ({ view }) => {
  const prices = Array.from({ length: 40 }, (_, i) => [
    { exchange: 'binance' as const, pair: 'USDT/IDR' as const, at: secondsAgo(10_000 - i * 240), price: '18000' },
    { exchange: 'binance' as const, pair: 'BTC/USDT' as const, at: secondsAgo(9_990 - i * 240), price: String(47_000 + i) },
  ]).flat();
  await world.reset({ history: { startedAt: secondsAgo(10_800), prices } });
  await view.open();
  const dialog = await view.openHistory('binance', 'BTC/USDT');
  await expect(dialog.getByRole('button', { name: '1 jam' })).toHaveAttribute('aria-pressed', 'true');
  await dialog.getByText('Tampilkan sebagai tabel').click();
  const rows = dialog.getByRole('region', { name: 'Tabel harga' }).locator('tbody tr');
  await expect(rows.first()).toBeVisible();
  const inAnHour = await rows.count();
  await dialog.getByRole('button', { name: '1 hari' }).click();
  await expect.poll(() => rows.count()).toBeGreaterThanOrEqual(40);
  expect(inAnHour).toBeLessThan(40);
  await expect(dialog.getByText(/Perekaman dimulai/)).toBeVisible();
  await expect(rows.filter({ hasText: '47.000 USDT' })).toHaveCount(1);

  await dialog.getByLabel('Mata uang').selectOption('IDR');
  await expect(rows.filter({ hasText: 'Rp846.000.000' })).toHaveCount(1);
});

test('E2E-24 | a wrong device clock changes neither ages nor history', async ({ page, view }) => {
  await world.reset({
    trades: market({ 'indodax BTC/IDR': { at: secondsAgo(600) } }),
    history: { startedAt: secondsAgo(3000), prices: [{ exchange: 'indodax', pair: 'BTC/IDR', at: secondsAgo(1800), price: '870000000' }, { exchange: 'indodax', pair: 'BTC/IDR', at: secondsAgo(120), price: '875000000' }] },
  });
  // The customer's clock is two hours slow.
  await page.clock.install({ time: new Date(Date.now() - 2 * 3_600_000) });
  await view.open();
  await expect(view.cell('indodax', 'BTC/IDR', 'age')).toHaveText('10 menit lalu');
  const dialog = await view.openHistory('indodax', 'BTC/IDR');
  await expect(await ask(dialog, secondsAgo(1700))).toContainText('Rp870.000.000');
  const chart = dialog.getByRole('img', { name: /Grafik harga BTC\/IDR di Indodax, harga terakhir Rp875\.000\.000/ });
  await expect(chart).toBeVisible();
  // A wall-clock change while the page is open must not change the selected history window.
  await page.clock.setSystemTime(new Date(Date.now() + 2 * 3_600_000));
  const updatedRange = page.waitForResponse(r => r.url().includes('/v1/history?') && r.ok());
  await dialog.getByRole('button', { name: '1 hari' }).click();
  const response = await updatedRange;
  const end = Date.parse(new URL(response.url()).searchParams.get('to')!);
  expect(Math.abs(end - Date.now())).toBeLessThan(10_000);
  await expect(chart).toBeVisible();
});
