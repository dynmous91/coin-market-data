// Independently executed stress test; publishes to the combined native Allure report.
import { spawn, execFileSync } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { mkdirSync, rmSync, writeFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { readScenarios } from './lib/scenarios.mjs';
import { publishLatestReport, retainLatestResults } from './lib/report.mjs';

const path = (relative) => fileURLToPath(new URL(relative, import.meta.url));
const resultDir = path('results/stress');
const runId = randomUUID();
const started = Date.now();
const scenario = readScenarios({ performance: true }).get('PT-02');
if (!scenario) throw new Error('missing PT-02 specification');
retainLatestResults();
rmSync(resultDir, { recursive: true, force: true });
mkdirSync(resultDir, { recursive: true });
let output = '';
function run(command, args, cwd, capture = false) {
  return new Promise((resolve, reject) => {
    const child = spawn(command, args, { cwd, stdio: ['ignore', 'pipe', 'pipe'] });
    for (const stream of [child.stdout, child.stderr]) stream.on('data', (chunk) => {
      if (capture) output += chunk.toString();
      process.stdout.write(chunk);
    });
    child.once('error', reject);
    child.once('close', (code) => resolve(code ?? 1));
  });
}
const git = (...args) => {
  try { return execFileSync('git', args, { cwd: path('..'), encoding: 'utf8' }).trim(); }
  catch { return 'unavailable'; }
};
const code = await run('cargo', ['test', '--locked', '--release', '--test', 'stress', '--', '--nocapture'], path('../service'), true);
const attachment = `${runId}-run.txt`;
writeFileSync(`${resultDir}/${attachment}`, output);
const blocked = /Operation not permitted|Permission denied|Too many open files/i.test(output);
const metric = output.match(/^PT-02: .+$/m)?.[0];
const status = code === 0 && metric ? 'passed' : blocked ? 'broken' : 'failed';
writeFileSync(`${resultDir}/${runId}-result.json`, JSON.stringify({
  uuid: runId, historyId: scenario.id, testCaseId: scenario.id,
  name: scenario.name, fullName: scenario.test, status, stage: 'finished',
  description: `${scenario.description}\n\n**Actual:** ${metric ?? (blocked ? 'Blocked by execution environment; no performance measurement.' : 'No completed measurement; inspect runner output.')}`,
  statusDetails: status === 'passed' ? {} : { message: blocked ? 'Environment blocked test execution' : 'Stress test did not complete successfully' },
  labels: [...scenario.labels, { name: 'framework', value: 'cargo test' }],
  attachments: [{ name: 'Cargo output', source: attachment, type: 'text/plain' }],
  start: started, stop: Date.now(),
}));
writeFileSync(`${resultDir}/environment.properties`, `Run=${runId}\nBranch=${git('branch', '--show-current')}\nHEAD=${git('rev-parse', 'HEAD')}\nWorkingTree=${git('status', '--porcelain') ? 'dirty/uncommitted' : 'clean'}\nEnvironment=local simulated exchanges, no database\n`);
const report = await run('npx', ['allure', 'generate', 'results/stress', '--config', 'stress-allurerc.mjs', '--clean'], path('.'));
console.log(`Stress report: ${path('report-stress/index.html')}`);
const combined = await publishLatestReport();
console.log(`Main report: ${path('report/index.html')}`);
process.exit(status === 'passed' && report === 0 && combined.code === 0 ? 0 : 1);
