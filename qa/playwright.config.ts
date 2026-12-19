import { defineConfig } from '@playwright/test';

const PAGE = 'http://127.0.0.1:18181';
const CONTROL = 'http://127.0.0.1:18182';

export default defineConfig({
  testDir: 'e2e',
  // Every test replaces the one shared environment, so they take turns.
  workers: 1,
  fullyParallel: false,
  forbidOnly: true,
  // A test that only passes the second time is a finding, not a pass.
  retries: 0,
  timeout: 60_000,
  expect: { timeout: 5_000 },
  reporter: [['list'], ['allure-playwright', { resultsDir: process.env.QA_ALLURE_RESULTS ?? 'results/allure', detail: false }], ['json', { outputFile: process.env.QA_E2E_JSON ?? 'results/e2e.json' }]],
  outputDir: process.env.QA_PLAYWRIGHT_OUTPUT ?? 'results/playwright',
  use: {
    baseURL: PAGE,
    browserName: 'chromium',
    locale: 'id-ID',
    // Not Jakarta on purpose: the page must show WIB wherever the customer is.
    timezoneId: 'America/New_York',
    viewport: { width: 1280, height: 900 },
    // Evidence for every test, not only for failures.
    screenshot: 'on',
    // The trace keeps every page state; a film of the screen would make the report several times larger.
    trace: { mode: 'on', screenshots: false },
  },
  webServer: {
    command: 'cargo test --quiet --test e2e',
    cwd: '../service',
    url: CONTROL,
    timeout: Number(process.env.QA_E2E_SERVER_TIMEOUT_MS ?? 300_000),
    stdout: 'ignore',
    gracefulShutdown: { signal: 'SIGTERM', timeout: 15_000 },
    env: {
      DATABASE_URL: process.env.DATABASE_URL ?? 'postgres://market_admin:local-admin@127.0.0.1:55432/market',
      E2E_STATIC_DIR: process.env.E2E_STATIC_DIR ?? '../qa/results/page',
    },
  },
});
