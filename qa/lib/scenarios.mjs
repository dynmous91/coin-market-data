// Reads the scenario tables in docs/TEST-SCENARIOS.md, the only place where scenarios are defined,
// and the names of the requirements they cover.
import { readFileSync } from 'node:fs';

const read = (file) => readFileSync(new URL(`../../${file}`, import.meta.url), 'utf8').split('\n');
const cellsOf = (line) => line.split('|').slice(1, -1).map((c) => c.trim());
const LEVELS = { UT: 'unit', IT: 'integration', E2E: 'e2e', PT: 'performance' };
const SUITES = { unit: '1. Unit', integration: '2. Integration', e2e: '3. End to end', performance: '4. Performance' };
const SEVERITY = { high: 'critical', medium: 'normal', low: 'minor' };

/** "AC-04" -> "AC-04: An exchange stops providing current market data" */
export function readRequirements() {
  const names = new Map();
  for (const line of [...read('REQUIREMENTS.md'), ...read('docs/ANALYSIS.md')]) {
    const [id, name] = cellsOf(line);
    if (/^(AC|FR)-\d+$/.test(id ?? '') && !names.has(id)) names.set(id, `${id}: ${name.replace(/\.$/, '')}`);
  }
  return names;
}

/**
 * @returns {Map<string, {id: string, level: string, covers: string[], when: string, then: string, test: string, name: string,
 *   description: string, labels: {name: string, value: string}[]}>}
 */
export function readScenarios({ performance = false } = {}) {
  const requirements = readRequirements();
  const scenarios = new Map();
  let section = '';
  for (const line of read('docs/TEST-SCENARIOS.md')) {
    section = line.match(/^### (.+)/)?.[1] ?? line.match(/^## (.+)/)?.[1] ?? section;
    const cells = cellsOf(line);
    const [id, covered, risk, when, then, test] = cells;
    if (!(performance ? /^PT-\d+$/ : /^(UT|IT|E2E)-\d+$/).test(id ?? '')) continue;
    if (cells.length !== 6 || cells.includes('')) throw new Error(`${id}: expected six filled columns`);
    if (scenarios.has(id)) throw new Error(`${id} is used twice`);
    const name = test.replaceAll('`', '');
    const level = LEVELS[id.split('-')[0]];
    const covers = covered.split(/,\s*/);
    scenarios.set(id, {
      id,
      level,
      covers,
      when,
      then,
      test: name,
      name: `${id} | ${name.replaceAll('_', ' ')}`,
      description: `**Given / when:** ${when}\n\n**Expected:** ${then}\n\n**Covers:**\n\n${covers.map((c) => `- ${requirements.get(c) ?? c}`).join('\n')}`,
      labels: [
        { name: 'parentSuite', value: SUITES[level] },
        { name: 'suite', value: section },
        { name: 'layer', value: level },
        { name: 'severity', value: SEVERITY[risk.toLowerCase()] },
        ...covers.map((c) => ({ name: 'story', value: requirements.get(c) ?? c })),
      ],
    });
  }
  return scenarios;
}
