// Publish the latest completed functional and stress runs into the native Allure report.
// The two suites are independently executable; their timestamps and evidence remain distinct.
import { spawn } from 'node:child_process';
import { createHash } from 'node:crypto';
import { cpSync, existsSync, mkdirSync, readFileSync, readdirSync, renameSync, rmSync, writeFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { recoverPublishedFunctional } from './legacy-report.mjs';
import { publishLoadEvidence } from './load-report.mjs';
import { publishRequirementGaps } from './requirement-gaps.mjs';

const path = (relative) => fileURLToPath(new URL('../' + relative, import.meta.url));
const resultFiles = (dir) => existsSync(dir) ? readdirSync(dir).filter((name) => name.endsWith('-result.json')).sort() : [];
const parse = (dir, name) => JSON.parse(readFileSync(dir + '/' + name, 'utf8'));
const functional = path('results/allure');
const stress = path('results/stress');
const lastFunctional = path('results/latest-functional');
const lastStress = path('results/latest-stress');
const lastLoad = path('results/latest-load');
const gaps = path('results/requirement-gaps');

function snapshot(from, to, { stressContext = false, protectNewer = false } = {}) {
  const names = resultFiles(from);
  if (!names.length) return false;
  const identical = resultFiles(to);
  if (protectNewer && identical.length && Math.max(...identical.map(n => parse(to,n).stop ?? 0)) > Math.max(...names.map(n => parse(from,n).stop ?? 0))) return true;
  if (names.length === identical.length && names.every((name, i) => name === identical[i]) && (!stressContext || !existsSync(to + '/environment.properties'))) return true;
  const temp = to + '.new';
  rmSync(temp, { recursive: true, force: true });
  mkdirSync(temp, { recursive: true });
  cpSync(from, temp, { recursive: true });
  if (stressContext) {
    const contextFile = temp + '/environment.properties';
    if (existsSync(contextFile)) {
      const context = readFileSync(contextFile, 'utf8').trim();
      for (const name of resultFiles(temp)) {
        const record = parse(temp, name);
        record.description = (record.description ?? '') + '\n\n**Independent stress run context:**\n\n' + context.split('\n').map((line) => '- ' + line.replace('=', ': ')).join('\n');
        writeFileSync(temp + '/' + name, JSON.stringify(record));
      }
      // Environment properties are report-global, so don’t let stress override the functional run’s properties.
      rmSync(contextFile);
    }
  }
  rmSync(to, { recursive: true, force: true });
  renameSync(temp, to);
  return true;
}

function completedFunctional() {
  const summaryFile = path('results/summary.json');
  if (!existsSync(summaryFile)) return false;
  const summary = JSON.parse(readFileSync(summaryFile, 'utf8'));
  const records = resultFiles(functional).map((name) => parse(functional, name));
  const began = Date.parse(summary.startedAt);
  const ended = Date.parse(summary.finishedAt);
  const expected = Object.keys(summary.results ?? {});
  const ids = new Set(records.map((r) => r.name?.match(/^(UT|IT|E2E)-\d+/)?.[0]));
  // A previous summary must not authorize publication of incomplete/newer raw results.
  return expected.length > 0 && expected.every((id) => ids.has(id)) &&
    records.every((r) => r.start >= began && r.stop <= ended);
}

function fingerprint(dirs) {
  const hash = createHash('sha256');
  hash.update(readFileSync(path('allurerc.mjs')));
  for (const dir of dirs) {
    hash.update(dir);
    for (const file of resultFiles(dir)) hash.update(readFileSync(dir + '/' + file));
  }
  return hash.digest('hex');
}

export function retainLatestResults({ functionalFinished = false } = {}) {
  if (functionalFinished || completedFunctional()) snapshot(functional, lastFunctional, { protectNewer: true });
  if (resultFiles(stress).length) snapshot(stress, lastStress, { stressContext: true });
  if (!resultFiles(lastFunctional).length && reportHasFunctional()) recoverPublishedFunctional(path('report'), lastFunctional, path('results/summary.json'));
  publishLoadEvidence({ historical: path('../docs/load-test/report.json'), latest: path('../service/target/load-test/report.json'), destination: lastLoad });
}

function reportHasFunctional() {
  const summary = path('report/test-results.json');
  if (!existsSync(summary)) return existsSync(path('report/index.html'));
  return Object.values(JSON.parse(readFileSync(summary, 'utf8')).byId ?? {}).some((r) => /^(UT|IT|E2E)-/.test(r.name));
}

export async function publishLatestReport({ functionalFinished = false } = {}) {
  retainLatestResults({ functionalFinished });
  publishRequirementGaps(gaps);
  const dirs = [lastFunctional, lastLoad, lastStress, gaps].filter((dir) => resultFiles(dir).length > 0);
  const report = path('report/index.html');
  // If a legacy functional report exists but its raw data were removed during a run,
  // preserve it until the next complete run rather than replacing it with stress only.
  if (!resultFiles(lastFunctional).length && reportHasFunctional()) {
    console.log('Main report preserved: functional results are not yet published. When the functional run completes, run npm run report again.');
    return { code: 0, deferred: true };
  }
  if (!dirs.length) return { code: 2, deferred: false };
  const hash = fingerprint(dirs);
  const manifest = path('results/report-fingerprint.txt');
  if (existsSync(report) && existsSync(path('report/performance/index.html')) && existsSync(manifest) && readFileSync(manifest, 'utf8') === hash) {
    return { code: 0, deferred: false };
  }
  const code = await new Promise((resolve, reject) => {
    const child = spawn('npx', ['allure', 'generate', ...dirs, '--clean'], { cwd: path('.'), stdio: 'inherit' });
    child.once('error', reject);
    child.once('close', (status) => resolve(status ?? 1));
  });
  if (code === 0) writeFileSync(manifest, hash);
  return { code, deferred: false };
}
