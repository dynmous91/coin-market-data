import { defineConfig } from 'allure';
export default defineConfig({
  name: 'Market Data: overload stress',
  output: './report-stress',
  historyPath: './stress-history.jsonl',
  plugins: { stress: { import: '@allurereport/plugin-awesome', options: { reportName: 'Overload stress', reportLanguage: 'en', groupBy: ['story'] } } },
});
