import AxeBuilder from '@axe-core/playwright';
import type { Page } from '@playwright/test';
import { expect, secondsAgo, test, world } from './environment';

const history = () => ({
  startedAt: secondsAgo(3000),
  prices: [1800, 1200, 600].map((ago, i) => ({ exchange: 'indodax' as const, pair: 'BTC/IDR' as const, at: secondsAgo(ago), price: String(870_000_000 + i * 500_000) })),
  gaps: [{ exchange: 'indodax' as const, pair: 'BTC/IDR' as const, from: secondsAgo(1000), to: secondsAgo(800) }],
});

async function violations(page: Page): Promise<string[]> {
  const { violations } = await new AxeBuilder({ page }).withTags(['wcag2a', 'wcag2aa', 'wcag21a', 'wcag21aa', 'wcag22aa']).analyze();
  return violations.map((v) => `${v.id}: ${v.nodes.map((n) => n.target.join(' ')).join('; ')}`);
}

for (const [id, name, colorScheme] of [
  ['E2E-25', 'no WCAG AA violations in light mode', 'light'],
  ['E2E-26', 'no WCAG AA violations in dark mode', 'dark'],
] as const) {
  test(`${id} | ${name}`, async ({ page, view }) => {
    await page.emulateMedia({ colorScheme, reducedMotion: 'reduce' });
    await world.reset({ history: history() });
    await view.open();
    expect.soft(await violations(page), 'market page').toEqual([]);
    await world.fault('indodax', 'silent');
    await expect(view.cell('indodax', 'BTC/IDR', 'status')).toContainText('Tertunda', { timeout: 10_000 });
    expect.soft(await violations(page), 'with a disruption').toEqual([]);
    const dialog = await view.openHistory('indodax', 'BTC/IDR');
    await expect(dialog.locator('svg')).toBeVisible();
    await dialog.getByText('Tampilkan sebagai tabel').click();
    expect.soft(await violations(page), 'history window').toEqual([]);
    await dialog.getByRole('button', { name: 'Tutup' }).click();
    await world.viewerNetwork('cut');
    await expect(view.banner).toBeVisible({ timeout: 10_000 });
    expect.soft(await violations(page), 'customer offline').toEqual([]);
  });
}

test('E2E-27 | history works with the keyboard alone', async ({ page, view }) => {
  await world.reset({ history: history() });
  await view.open();
  const button = page.getByRole('button', { name: 'Riwayat harga BTC/IDR di Indodax' });
  for (let i = 0; i < 12 && !(await button.evaluate((b) => b === document.activeElement)); i++) await page.keyboard.press('Tab');
  await expect(button).toBeFocused();
  await page.keyboard.press('Enter');
  const dialog = page.getByRole('dialog', { name: 'Riwayat BTC/IDR di Indodax' });
  const chart = dialog.getByRole('img', { name: /Grafik harga/ });
  await expect(chart).toBeVisible();
  for (let i = 0; i < 15 && !(await chart.evaluate((c) => c === document.activeElement)); i++) await page.keyboard.press('Tab');
  await expect(chart).toBeFocused();
  await page.keyboard.press('Home');
  await expect(chart.locator('.tooltip')).toContainText('Rp870.000.000');
  await page.keyboard.press('ArrowRight');
  await expect(chart.locator('.tooltip')).toContainText('Rp870.500.000');
  await page.keyboard.press('Escape');
  await expect(dialog).toBeHidden();
  await expect(button).toBeFocused();
});

test('E2E-28 | the page fits a small phone', async ({ page, view }) => {
  await page.setViewportSize({ width: 320, height: 640 });
  await world.reset({ history: history() });
  await page.goto('/');
  // Phones differ in their fonts; a wide one needs the most room.
  await page.evaluate(() => (document.body.style.fontFamily = 'Verdana, "DejaVu Sans"'));
  await expect(page.getByText('Rp871.000.000').first()).toBeVisible();
  const overflow = () => page.evaluate(() => document.documentElement.scrollWidth - document.documentElement.clientWidth);
  expect(await overflow()).toBeLessThanOrEqual(0);
  const dialog = await view.openHistory('indodax', 'BTC/IDR');
  await expect(dialog.locator('svg')).toBeVisible();
  expect(await overflow()).toBeLessThanOrEqual(0);
  expect(await dialog.evaluate((d) => d.scrollWidth - d.clientWidth)).toBeLessThanOrEqual(0);
});

test('E2E-29 | the page runs under its security policy without errors', async ({ page, view }) => {
  const problems: string[] = [];
  page.on('console', (m) => m.type() === 'error' && problems.push(m.text()));
  page.on('pageerror', (e) => problems.push(e.message));
  const external: string[] = [];
  page.on('request', (r) => !r.url().startsWith('http://127.0.0.1:18181/') && external.push(r.url()));
  await world.reset({ history: history() });
  const [response] = await Promise.all([page.waitForResponse('/'), view.open()]);
  expect(response.headers()['content-security-policy']).toContain("default-src 'none'");
  const dialog = await view.openHistory('indodax', 'BTC/IDR');
  await expect(dialog.locator('svg')).toBeVisible();
  await dialog.locator('svg').hover();
  await world.trade('indodax', 'BTC/IDR', '871000002');
  await expect(page.getByText('Rp871.000.002').first()).toBeAttached();
  expect(problems).toEqual([]);
  expect(external).toEqual([]);
});
