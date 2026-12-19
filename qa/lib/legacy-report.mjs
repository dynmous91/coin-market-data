// One-time migration of a completed published functional report when raw Allure
// inputs have already been removed. Preserve the original report and its evidence.
import { cpSync, existsSync, mkdirSync, readFileSync, readdirSync, renameSync, rmSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';

export function recoverPublishedFunctional(report, destination, summaryFile) {
  const details = join(report, 'all/data/test-results');
  if (!existsSync(details) || !existsSync(summaryFile)) return false;
  const summary = JSON.parse(readFileSync(summaryFile, 'utf8'));
  const records = readdirSync(details).filter(f => f.endsWith('.json')).map(f => JSON.parse(readFileSync(join(details, f), 'utf8')));
  const functional = records.filter(r => /^(UT|IT|E2E)-\d+\s*\|/.test(r.name));
  const id = r => r.name.match(/^(UT|IT|E2E)-\d+/)[0];
  const expected = Object.entries(summary.results ?? {});
  const found = new Map(functional.map(r => [id(r), r]));
  // Only recover a complete, matching previously published run, never invent test results.
  if (!expected.length || found.size !== expected.length || functional.length !== found.size ||
      !expected.every(([key, status]) => found.get(key)?.status === status)) return false;
  const archive = join(destination, '..', 'legacy-functional-report');
  if (!existsSync(archive)) cpSync(report, archive, { recursive: true });
  const temp = destination + '.new';
  rmSync(temp, { recursive: true, force: true });
  mkdirSync(temp, { recursive: true });
  const attach = a => {
    const link = a.link;
    if (!link || link.missed) return undefined;
    const source = link.id + link.ext;
    const original = join(report, 'all/data/attachments', source);
    if (!existsSync(original)) throw new Error('Missing published evidence: ' + source);
    cpSync(original, join(temp, source));
    return { name: link.name, source, type: link.contentType };
  };
  const steps = rows => (rows ?? []).filter(x => x.type === 'step').map(x => ({
    name: x.name, status: x.status, stage: 'finished', start: x.start, stop: x.stop,
    statusDetails: x.error ? { message: x.error.message, trace: x.error.trace } : undefined,
    parameters: x.parameters, steps: steps(x.steps),
    attachments: (x.steps ?? []).filter(a => a.type === 'attachment').map(attach).filter(Boolean),
  }));
  for (const r of functional) {
    const external = r.testCase?.externalId ?? id(r);
    const result = {
      uuid: r.id, historyId: external, testCaseId: external,
      name: r.name, fullName: r.fullName, status: r.status, stage: 'finished',
      start: r.start, stop: r.stop, labels: r.labels, parameters: r.parameters, links: r.links,
      descriptionHtml: '<p><strong>Historical functional result:</strong> recovered from the previously published Allure report; not a new execution.</p>' + (r.descriptionHtml ?? ''),
      statusDetails: { message: r.error?.message, trace: r.error?.trace, flaky: r.flaky, muted: r.muted, known: r.known },
      steps: steps(r.steps), attachments: (r.attachments ?? []).map(attach).filter(Boolean),
    };
    writeFileSync(join(temp, r.id + '-result.json'), JSON.stringify(result));
  }
  writeFileSync(join(temp, 'environment.properties'), 'FunctionalEvidence=Recovered from previous generated report; not a rerun\nFunctionalStarted=' + summary.startedAt + '\nFunctionalFinished=' + summary.finishedAt + '\n');
  renameSync(temp, destination);
  console.log('Recovered', functional.length, 'previously published functional results; original report archived.');
  return true;
}
