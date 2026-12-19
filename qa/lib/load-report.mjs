// Adapt real Rust load artifacts to Allure. No measurements are generated here.
import { createHash } from 'node:crypto';
import { existsSync, mkdirSync, readFileSync, writeFileSync, rmSync } from 'node:fs';
import { readScenarios } from './scenarios.mjs';

export function publishLoadEvidence({ historical, latest, destination }) {
  const read = path => existsSync(path) ? { path, data: JSON.parse(readFileSync(path, 'utf8')) } : undefined;
  const sources = [read(historical), read(latest)].filter(x => x && ['passed','failed'].includes(x.data.state));
  // A full 30-min capacity result takes priority over a short smoke run.
  const primary = sources.filter(x => x.data.minutes >= 30).sort((a,b) => Date.parse(b.data.started_at)-Date.parse(a.data.started_at))[0]
    ?? sources.sort((a,b) => Date.parse(b.data.started_at)-Date.parse(a.data.started_at))[0];
  if (!primary) return;
  const scenario = readScenarios({ performance: true }).get('PT-01');
  const r = primary.data;
  const hash = createHash('sha256').update(JSON.stringify(sources.map(x=>x.data))).digest('hex').slice(0,32);
  const file = destination + '/' + hash + '-result.json';
  if (existsSync(file)) return;
  rmSync(destination, { recursive: true, force: true });
  mkdirSync(destination, { recursive: true });
  const attachments = sources.map((x,i) => {
    const source = hash + '-' + i + '.json';
    writeFileSync(destination + '/' + source, JSON.stringify(x.data,null,2));
    return { name: x.data.minutes + ' min raw load report (' + x.data.started_at + ')', source, type: 'application/json' };
  });
  const checks = r.checks.map(c => ({name: c.name + ': ' + c.result + ' (target: ' + c.target + ')', status: c.passed ? 'passed' : 'failed', stage: 'finished'}));
  const facts = r.facts.map(([k,v]) => '- ' + k + ': ' + v).join('\n');
  const status = r.minutes >= 30 ? r.state : r.state === 'failed' ? 'failed' : 'skipped';
  const description = scenario.description + '\n\n**Actual archived run:** ' + r.started_at + '; ' + r.minutes + ' minutes; ' + r.machine +
    '\n\nHistorical result from the saved Rust load artifact, not a new execution. Older stalled-disconnect checks counted events rather than unique clients; the revised gate must be rerun. Short runs are smoke evidence only.\n\n' + facts +
    '\n\n**Checks:**\n' + r.checks.map(c => '- ' + c.name + ': ' + c.result + ' (target: ' + c.target + ')').join('\n');
  writeFileSync(file, JSON.stringify({uuid:hash,historyId:scenario.id,testCaseId:scenario.id,name:'PT-01 | 1,000-viewer capacity load test',fullName:scenario.test,status,stage:'finished',description,labels:scenario.labels,
    start:Date.parse(r.started_at),stop:Date.parse(r.started_at)+Math.round((r.samples.at(-1)?.at ?? r.minutes*60)*1000),steps:checks,attachments}));
}
