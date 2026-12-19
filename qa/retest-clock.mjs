// Targeted D-1 regression: refresh actual web unit results and E2E-24 without
// deleting the other completed functional or performance results.
import { spawn } from 'node:child_process';
import { createConnection } from 'node:net';
import { randomUUID } from 'node:crypto';
import { cpSync, existsSync, mkdirSync, readFileSync, readdirSync, rmSync, writeFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { readScenarios } from './lib/scenarios.mjs';
import { publishLatestReport, retainLatestResults } from './lib/report.mjs';

const path = relative => fileURLToPath(new URL(relative, import.meta.url));
const snapshot = path('results/latest-functional');
const work = path('results/clock-retest');
const scenarios = readScenarios();
retainLatestResults();
if (!existsSync(snapshot)) throw new Error('No completed functional baseline; run npm test first.');
rmSync(work, { recursive: true, force: true });
mkdirSync(work, { recursive: true });
mkdirSync(work + '/allure', { recursive: true });
const run = (command, args, cwd, env = {}) => new Promise((resolve, reject) => {
  const child = spawn(command, args, { cwd: path(cwd), stdio: 'inherit', env: {...process.env, ...env} });
  child.once('error', reject);
  child.once('close', code => resolve(code ?? 1));
});
function replaceResult(record, source) {
  const id = record.name.match(/^(UT|E2E)-\d+/)?.[0];
  if (!id || !scenarios.has(id)) throw new Error('Unknown retest result: ' + record.name);
  // Archive the previous result, retaining original attachments in the snapshot.
  const archive = work + '/previous';
  mkdirSync(archive, { recursive: true });
  for (const file of readdirSync(snapshot).filter(f => f.endsWith('-result.json'))) {
    const previous = JSON.parse(readFileSync(snapshot + '/' + file, 'utf8'));
    if (previous.name.startsWith(id + ' |')) {
      cpSync(snapshot + '/' + file, archive + '/' + file);
      rmSync(snapshot + '/' + file);
    }
  }
  if (source) for (const file of readdirSync(source).filter(f => !f.endsWith('-result.json'))) {
    cpSync(source + '/' + file, snapshot + '/' + file);
  }
  writeFileSync(snapshot + '/' + record.uuid + '-result.json', JSON.stringify(record));
}
const started = Date.now();
const unitFile = work + '/web.json';
const unit = await run('npx', ['vitest','run','--reporter=default','--reporter=json','--outputFile='+unitFile], '../web');
if (existsSync(unitFile)) {
  const rows = JSON.parse(readFileSync(unitFile,'utf8')).testResults.flatMap(f=>f.assertionResults);
  for (const row of rows) {
    const s = [...scenarios.values()].find(s=>s.test===row.title);
    if (!s) throw new Error('Unmapped Vitest test: ' + row.title);
    replaceResult({ uuid:randomUUID(), historyId:s.id,testCaseId:s.id,name:s.name,fullName:row.fullName,stage:'finished',
      status:row.status==='passed'?'passed':row.status==='failed'?'failed':'skipped',
      labels:[...s.labels,{name:'framework',value:'vitest'}],start:started,stop:started+Math.round(row.duration ?? 0),
      description:s.description+'\n\n**Actual targeted unit retest:** '+new Date().toISOString()+'; Vitest duration: '+(row.duration ?? 'unavailable')+' ms. Start is the suite timestamp.',statusDetails:{message:row.failureMessages?.join('\n')||undefined} });
  }
}

const db = new URL(process.env.DATABASE_URL ?? 'postgres://market_admin:local-admin@127.0.0.1:55432/market');
const reachable = await new Promise(resolve => {
  const socket = createConnection({host:db.hostname,port:Number(db.port||5432)});
  socket.setTimeout(2000);
  socket.on('connect',()=>{socket.destroy();resolve(true)});
  socket.on('error',()=>resolve(false));
  socket.on('timeout',()=>{socket.destroy();resolve(false)});
});
let e2e = 2;
let browserPassed = false;
if (!reachable) {
  console.error('E2E-24 blocked: local test database is unreachable. Previous E2E evidence retained.');
} else {
  const build = await run('npx',['vite','build','--outDir','../qa/results/clock-retest/page','--emptyOutDir'],'../web');
  if (build === 0) {
    // Playwright matches against the file name and title together, so '^' would select nothing.
    e2e = await run('npx',['playwright','test','--grep','E2E-24 '],'.',{
      QA_ALLURE_RESULTS: work+'/allure',QA_E2E_JSON: work+'/e2e.json',QA_PLAYWRIGHT_OUTPUT: work+'/playwright',
      E2E_STATIC_DIR: work+'/page',QA_E2E_SERVER_TIMEOUT_MS:'30000',
    });
    for (const file of readdirSync(work+'/allure').filter(f=>f.endsWith('-result.json'))) {
      const result = JSON.parse(readFileSync(work+'/allure/'+file,'utf8'));
      if (result.name.startsWith('E2E-24 |') && ['passed','failed'].includes(result.status) && result.steps?.length) {
        replaceResult(result,work+'/allure');
        browserPassed = result.status === 'passed';
      }
    }
  }
}
const report = await publishLatestReport();
process.exit(unit===0 && e2e===0 && browserPassed && report.code===0 ? 0:1);
