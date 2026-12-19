import { HistoryDialog } from './history';
import { MarketPage } from './market';
import { followMarket } from './stream';

function byId(id: string): HTMLElement {
  const node = document.getElementById(id);
  if (!node) throw new Error(`missing element #${id}`);
  return node;
}

const history = new HistoryDialog(() => page.now());
const page: MarketPage = new MarketPage(byId('market'), byId('exchanges'), byId('banner'), byId('announcer'), (quote) => history.open(quote));

followMarket('/v1/stream', {
  onMessage: (message, isSnapshot) => page.apply(message, isSnapshot),
  onLive: (live) => page.setLive(live),
  onServerTime: (time) => page.setServerTime(time),
});
