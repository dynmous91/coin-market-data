// One test run, shown as several reports, following https://github.com/allure-framework/allure3-demo
import { defineConfig } from 'allure';

const values = (result, name) => result.labels.filter((l) => l.name === name).map((l) => l.value);
const level = (name) => (result) => values(result, 'parentSuite').includes(name);

const awesome = (reportName, options = {}) => ({
  import: '@allurereport/plugin-awesome',
  options: { reportName, reportLanguage: 'en', groupBy: ['parentSuite'], ...options },
});

export default defineConfig({
  name: 'Market Data: latest results by suite',
  output: './report',
  historyPath: './history.jsonl',
  plugins: {
    all: awesome('All tests'),
    requirements: awesome('Business Requirements & Acceptance Criteria', { groupBy: ['story'] }),
    e2e: awesome('End-to-end tests', { groupBy: ['suite'], filter: level('3. End to end') }),
    integration: awesome('Integration tests', { groupBy: ['suite'], filter: level('2. Integration') }),
    unit: awesome('Unit tests', { groupBy: ['suite'], filter: level('1. Unit') }),
    performance: awesome('Performance & stress tests', { groupBy: ['suite'], filter: level('4. Performance') }),
    dashboard: {
      options: {
        reportName: 'Dashboard',
        reportLanguage: 'en',
        layout: [
          { type: 'currentStatus', title: 'Current status' },
          { type: 'testingPyramid', title: 'Tests by level', layers: ['unit', 'integration', 'e2e', 'performance'] },
          { type: 'testResultSeverities', title: 'Results by severity' },
          { type: 'successRateDistribution', title: 'Success rate by requirement' },
          { type: 'statusDynamics', title: 'Results over time' },
          { type: 'statusTransitions', title: 'Newly broken and fixed' },
        ],
      },
    },
    csv: {
      options: {
        fileName: 'results.csv',
        fields: [
          { header: 'Scenario', accessor: 'name' },
          { header: 'Level', accessor: (r) => values(r, 'parentSuite')[0]?.slice(3) },
          { header: 'Covers', accessor: (r) => values(r, 'story').map((s) => s.split(':')[0]).join(' ') },
          { header: 'Severity', accessor: (r) => values(r, 'severity')[0] },
          { header: 'Result', accessor: 'status' },
        ],
        sort: (a, b) => a.name.localeCompare(b.name, 'en', { numeric: true }),
      },
    },
  },
});
