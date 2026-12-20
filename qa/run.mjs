// Runs every test level, checks that each scenario in docs/TEST-SCENARIOS.md really ran, and
// builds one report. Exits with an error if anything failed or did not run.
//
//   node run.mjs          everything
//   node run.mjs --ui     choose, run and watch the browser tests in a browser
//   node run.mjs --report open the report of the last run
import { spawn } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { existsSync, mkdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { createConnection } from 'node:net';
import { fileURLToPath } from 'node:url';
import { readScenarios } from './lib/scenarios.mjs';
import { publishLatestReport, retainLatestResults } from './lib/report.mjs';

if (Number(process.versions.node.split('.')[0]) < 22) {
  console.error(`Node.js 22.18 or newer is needed; this is ${process.version}. With nvm, run "nvm use" in qa first, in the same terminal.`);
  process.exit(2);
}

const path = (relative) => fileURLToPath(new URL(relative, import.meta.url));
const RESULTS = path('results/allure');
process.env.DATABASE_URL ??= 'postgres://market_admin:local-admin@127.0.0.1:55432/market';

/** Runs a command, shows its output and returns it with the exit code. */
function run(command, args, cwd) {
  console.log(`\n> ${command} ${args.join(' ')}`);
  return new Promise((resolve, reject) => {
    const child = spawn(command, args, { cwd: path(cwd), stdio: ['ignore', 'pipe', 'inherit'] });
    let output = '';
    child.stdout.on('data', (data) => {
      output += data;
      process.stdout.write(data);
    });
    child.on('error', reject);
    child.on('close', (code) => resolve({ code, output }));
  });
}

async function requireDatabase() {
  const { hostname, port } = new URL(process.env.DATABASE_URL);
  const reachable = await new Promise((resolve) => {
    const socket = createConnection({ host: hostname, port: Number(port || 5432) });
    socket.on('connect', () => (socket.destroy(), resolve(true)));
    socket.on('error', () => resolve(false));
  });
  if (!reachable) {
    console.error('The test database is not running. Start it in ../deployments-experiments with: docker compose up -d --wait');
    process.exit(2);
  }
}

/** Reads `cargo test -- --show-output`, which has no stable machine-readable format. */
function rustResults(output) {
  const printed = new Map();
  for (const [, name, text] of output.matchAll(/^---- (\S+) stdout ----\n([\s\S]*?)(?=^---- |^(?:successes|failures):$|^test result:)/gm)) printed.set(name, text.trim());
  return [...output.matchAll(/^test (\S+) \.\.\. (ok|FAILED|ignored)/gm)].map(([, name, result]) => ({
    test: name.split('::').at(-1),
    where: name,
    framework: 'cargo test',
    status: { ok: 'passed', FAILED: 'failed', ignored: 'skipped' }[result],
    printed: printed.get(name),
  }));
}

function pageResults(file) {
  if (!existsSync(file)) return [];
  return JSON.parse(readFileSync(file, 'utf8')).testResults.flatMap((f) =>
    f.assertionResults.map((t) => ({
      test: t.title,
      where: t.fullName,
      framework: 'vitest',
      status: t.status === 'passed' ? 'passed' : t.status === 'failed' ? 'failed' : 'skipped',
      printed: t.failureMessages?.join('\n') || undefined,
    })),
  );
}

function browserResults(file) {
  if (!existsSync(file)) return [];
  const specs = (suite) => [...(suite.specs ?? []), ...(suite.suites ?? []).flatMap(specs)];
  return JSON.parse(readFileSync(file, 'utf8')).suites.flatMap(specs).map((s) => ({
    test: s.title.split(' | ')[1],
    status: s.tests.every((t) => t.status === 'expected') ? 'passed' : s.tests.some((t) => t.status === 'skipped') ? 'skipped' : 'failed',
    printed: s.tests.flatMap((t) => t.results.flatMap((r) => r.errors.map((e) => e.message))).join('\n') || undefined,
  }));
}

/** On GitHub, shows a failed test on the page of the run, where the log need not be opened. */
function announce(name, details = 'No details') {
  if (!process.env.GITHUB_ACTIONS) return;
  const plain = details.replace(/\x1b\[[0-9;]*m/g, '').slice(0, 3000);
  const escape = (text) => text.replaceAll('%', '%25').replaceAll('\r', '%0D').replaceAll('\n', '%0A');
  console.log(`::error title=${escape(name).replaceAll(':', '%3A').replaceAll(',', '%2C')}::${escape(plain)}`);
}

/** Adds a unit or integration result to the report, described by its scenario. */
function describe(scenario, result, time) {
  const body = {
    uuid: randomUUID(),
    historyId: scenario.id,
    testCaseId: scenario.id,
    fullName: result.where,
    name: scenario.name,
    status: result.status,
    stage: 'finished',
    description: `${scenario.description}\n\n**Test:** \`${result.where}\`${result.printed ? `\n\n**Printed:**\n\n\`\`\`\n${result.printed}\n\`\`\`` : ''}`,
    statusDetails: result.status === 'failed' ? { message: result.printed ?? 'failed' } : {},
    labels: [...scenario.labels, { name: 'framework', value: result.framework }],
    // Neither runner reports a time per test that can be relied on, so this is the suite's.
    start: time,
    stop: time,
  };
  writeFileSync(`${RESULTS}/${body.uuid}-result.json`, JSON.stringify(body));
}

if (process.argv.includes('--report') || process.argv.includes('--generate-report')) {
  const generated = await publishLatestReport();
  if (generated.code !== 0 && !existsSync(path('report/index.html'))) {
    console.error('There is no report yet. Create it with: npm test');
    process.exit(2);
  }
  if (generated.code !== 0) process.exit(generated.code);
  if (process.argv.includes('--generate-report')) process.exit(0);
  const { code } = await run('npx', ['allure', 'open', 'report', '--host', '127.0.0.1'], '.');
  process.exit(code ?? 0);
}

const build = await run('npx', ['vite', 'build', '--outDir', '../qa/results/page', '--emptyOutDir'], '../web');
if (build.code !== 0) process.exit(1);
await requireDatabase();

if (process.argv.includes('--ui')) {
  const { code } = await run('npx', ['playwright', 'test', '--ui-host=127.0.0.1', '--ui-port=18183'], '.');
  process.exit(code ?? 0);
}

retainLatestResults();
for (const old of ['results/allure', 'results/web.json', 'results/e2e.json']) rmSync(path(old), { recursive: true, force: true });
mkdirSync(RESULTS, { recursive: true });
const startedAt = new Date();
const scenarios = readScenarios();

const types = [await run('npx', ['tsc', '--noEmit'], '../web'), await run('npx', ['tsc', '--noEmit'], '.')];
const page = await run('npx', ['vitest', 'run', '--reporter=default', '--reporter=json', '--outputFile=../qa/results/web.json'], '../web');
const service = await run('cargo', ['test', '--no-fail-fast', '--lib', '--test', 'api', '--test', 'live', '--test', 'history', '--test', 'telemetry', '--', '--show-output'], '../service');
const browser = await run('npx', ['playwright', 'test'], '.');

const results = new Map();
const unplanned = [];
const byTest = new Map([...scenarios.values()].map((s) => [s.test, s]));
const collect = (list, inReport) => {
  for (const result of list) {
    const scenario = byTest.get(result.test);
    if (!scenario) unplanned.push(result.test);
    else {
      results.set(scenario.id, result.status);
      if (result.status === 'failed') announce(`${scenario.id} ${scenario.name}`, result.printed);
      if (!inReport) describe(scenario, result, startedAt.getTime());
    }
  }
};
collect(pageResults(path('results/web.json')), false);
collect(rustResults(service.output), false);
collect(browserResults(path('results/e2e.json')), true);

const tools = { Node: process.version, Database: new URL(process.env.DATABASE_URL).host, Exchanges: 'simulated', Started: startedAt.toISOString() };
writeFileSync(`${RESULTS}/environment.properties`, Object.entries(tools).map(([k, v]) => `${k}=${v}`).join('\n'));

const missing = [...scenarios.keys()].filter((id) => !results.has(id));
const count = (level, status) => [...scenarios.values()].filter((s) => s.level === level && (results.get(s.id) ?? 'not run') === status).length;
console.log('\nLevel         Passed  Failed  Skipped  Not run');
for (const level of ['unit', 'integration', 'e2e']) {
  console.log(level.padEnd(14) + ['passed', 'failed', 'skipped', 'not run'].map((s, i) => String(count(level, s)).padEnd([8, 8, 9, 7][i])).join(''));
}

const coverage = new Map();
for (const s of scenarios.values()) for (const c of s.covers) coverage.set(c, [...(coverage.get(c) ?? []), s.id]);
console.log('\nRequirement   Passed  Not passed');
for (const [c, ids] of [...coverage].sort(([a], [b]) => a.localeCompare(b, 'en', { numeric: true }))) {
  const bad = ids.filter((id) => results.get(id) !== 'passed');
  console.log(`${c.padEnd(14)}${String(ids.length - bad.length).padEnd(8)}${bad.join(', ') || '-'}`);
}
if (missing.length) announce('Scenarios that did not run', missing.join(', '));
if (missing.length) console.log(`\nScenarios that did not run: ${missing.join(', ')}`);
if (unplanned.length) console.log(`\nTests without a scenario: ${unplanned.join(', ')}`);
writeFileSync(path('results/summary.json'), JSON.stringify({ startedAt, finishedAt: new Date(), results: Object.fromEntries(results), missing, unplanned }, null, 2));

const report = await publishLatestReport({ functionalFinished: true });

const failed = [...results.values()].some((s) => s !== 'passed') || [...types, page, service, browser].some((r) => r.code !== 0);
console.log(`\nReport: ${path('report/index.html')}`);
if (report.code !== 0) console.error('The report could not be built.');
const ok = !failed && !missing.length && !unplanned.length && report.code === 0;
console.log(ok ? 'PASSED' : 'NOT PASSED');
process.exit(ok ? 0 : 1);
