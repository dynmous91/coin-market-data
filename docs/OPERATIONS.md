# Market Data: Finding Out What Is Happening

For operators and support (FR-09).

| Question | Look at |
| --- | --- |
| Is everything all right, and since when not? | The [dashboard](#dashboard) |
| What is wrong now? | <http://127.0.0.1:9090/ops/status> |
| What happened, and why? | The log |
| How often, how fast, how much? | <http://127.0.0.1:9090/metrics>, where every measurement is explained |

## Reading the log

The service logs to standard output, so it appears in the terminal that runs `scripts/dev.sh`. Nothing stores it yet. To keep and search it, write it as JSON to a file:

```bash
LOG_FORMAT=json sh scripts/dev.sh | tee -a service/data/service.jsonl
```

| Variable | Values | Default |
| --- | --- | --- |
| `LOG_FORMAT` | `text` for people, `json` for tools | `text` |
| `RUST_LOG` | A level, or levels by part. `info,market_data::live=debug` adds one line per request | `info` |

Use `json` in production: it also keeps text received from an exchange from imitating a log line.

If nothing reads the log, prices continue. Up to 10,000 lines wait; further ones are dropped and counted in `log_lines_dropped_total`.

## Searches

`fromjson?` skips lines from other programs.

A customer reports a problem and quotes the `X-Request-Id` of the answer:

```bash
jq -cR 'fromjson? | select(.span.request_id == "8392565326ba5a30")' service/data/service.jsonl
```

What happened to an exchange:

```bash
jq -cR 'fromjson? | select(.exchange == "binance")' service/data/service.jsonl
```

One recording gap, from opening to repair. The number is also its `id` in the table `recording_gap`:

```bash
jq -cR 'fromjson? | select(.gap == 42)' service/data/service.jsonl
```

Only problems:

```bash
jq -cR 'fromjson? | select(.level == "WARN" or .level == "ERROR")' service/data/service.jsonl
```

## Events

Search by `event`; the wording of `message` may change. Fields ending in `_ms` are milliseconds.

| Event | Level | Meaning |
| --- | --- | --- |
| `service.started`, `service.stopping`, `service.stopped` | Info | With version and process number, or the reason. `part_failed` means that a supervisor must restart it |
| `service.part_failed`, `http.server.failed` | Error | A part crashed; the service stops |
| `service.stop_incomplete` | Warning | Some connections did not close within 8 s |
| `recording.disabled`, `history.disabled` | Warning | No database address is configured |
| `database.migrated` | Info | The `migrate` command finished |
| `feed.connected`, `feed.connection.replaced` | Info | `connection` numbers the connections to this exchange since the start |
| `feed.disconnected`, `feed.connect_failed`, `feed.connection.replace_failed` | Warning | With the cause and the next attempt |
| `feed.trades_missed` | Warning | The exchange's numbering shows missing trades |
| `feed.rejected` | Warning | Something malformed or implausible. At most one line per exchange every 10 s; `suppressed` counts the rest |
| `feed.price_jump.held`, `feed.price_jump.settled` | Warning, info | A move over 10% waits for confirmation; then how many trades were accepted and rejected |
| `feed.audit.failed`, `feed.audit.recovered` | Warning, info | The exchange's REST service stopped or resumed answering. Live prices continue, but silent failures are harder to notice |
| `quotation.status.changed` | Info | One pair became current, stale or unavailable |
| `exchange.disruption.started`, `exchange.disruption.ended` | Warning, info | The same per exchange, with the duration. Also started by an ordinary stop, so ignore it after `service.stopping` |
| `recording.role.changed` | Info | This copy records, stands by or waits |
| `recording.gap.opened` | Warning | A period was not recorded |
| `recording.gap.progressed`, `recording.gap.split`, `recording.gap.repaired` | Info | `detail` says whether it was restored to the second or the minute |
| `recording.gap.repair_failed` | Warning | Will be tried again |
| `recording.gap.abandoned` | **Error** | The exchange no longer has the data: this history is lost |
| `recording.repair.failed`, `recording.repair.waiting` | Error, debug | A fault in the database; or only an outage, which `history.storing.failed` reports |
| `recording.queue.failed`, `recording.queue.recovered` | Error, info | The disk queue cannot be written, for example because it is full |
| `recording.queue.line_skipped` | Warning | Normal for one line after a crash |
| `recording.overloaded` | Error | Trades arrived faster than they could be recorded |
| `history.storing.failed`, `history.storing.recovered` | Warning, info | The database is unreachable; records wait on disk |
| `history.query.failed` | Warning | A customer's history request failed |
| `history.daily_check.passed`, `.differs`, `.postponed` | Info, warning, warning | Yesterday's history compared with the exchange's own |
| `http.accept.failed`, `http.accept.unbounded` | Warning | Usually too many open connections |
| `http.request.completed` | Debug | One answered request. For a stream, the time until it started |

Ordinary requests, trades and database writes are counted in the metrics instead of logged, because there can be thousands a second.

The log never contains database passwords, customer addresses or numbers chosen by a client.

## Dashboard

`sh scripts/monitoring.sh` starts it at <http://127.0.0.1:3001>. It measures whichever copy answers on port 9090, from `scripts/dev.sh` or `scripts/deploy.sh`.

| Address | Purpose |
| --- | --- |
| <http://127.0.0.1:3001> | Grafana: the dashboard. To sign in as `admin`, use the local password in `compose.yaml` |
| <http://127.0.0.1:9091/alerts> | Prometheus: every alert and its condition |
| <http://127.0.0.1:9091/targets> | Whether everything is being measured |

The dashboard and alerts are files in `monitoring/`. Grafana does not save changes made in the browser; edit the file, and Grafana loads it within 10 seconds. After changing Prometheus settings or alerts, run `docker compose --profile monitoring restart prometheus`.

Limits of the local setup:

- On a Mac, processor, memory, disk and clock are those of Docker's virtual machine. The Mac's own disk can be full while "Disk free" looks fine.
- The clock alert needs a machine that synchronises its own clock. Docker's virtual machine always reports no difference.
- The service does not report its own processor and memory use.
- On a Linux server, change the two addresses in `monitoring/prometheus/prometheus.yml` as its comment says. Run monitoring on another machine there, so that it can report that the server is down.

## Alerts

Nobody is notified yet: alerts only appear on the dashboard. Choose who is on call, then add Alertmanager or a Grafana contact point.

| Alert | Fires when | First action |
| --- | --- | --- |
| `ServiceUnreachable` (critical) | The page or prices cannot be opened for 1 min | Restart, or roll back |
| `AllExchangesNotLive` (critical) | No live price from anywhere for 30 s | Check our own network |
| `ExchangeNotLive` | One exchange has no live price for 2 min | Check its status page and our network path |
| `PricesDeliveredLate` | 95% delivery time over 1 s for 5 min | Check viewers, processor and bandwidth |
| `ExchangeReconnectsOften` | Over 5 reconnects in 10 min | Read the causes in `feed.disconnected` |
| `SharedMarketDiffers` | Binance and Tokocrypto trades differ for 10 min | Product reviews the shared-market label |
| `RecordingDelayed` | Nothing stored for 5 min | Check the database and disk queue |
| `GapNotRepaired` | A gap is open for 1 h | Check the exchange's history API and `recording.gap.repair_failed` |
| `DatabaseDown` | No answer for 1 min | Start it; prices wait in the disk queue |
| `DiskNearlyFull` | Under 20% free for 5 min | Extend the storage |
| `ClockWrong` | Over 250 ms off for 5 min | Fix time synchronisation |
| `MeasurementMissing` | A source is not measured for 5 min | Check its container and port |

The design's "backup overdue" alert is missing because backups do not exist yet (AC-16).

## Releasing

`.github/workflows/ci.yml` checks every change: format, lint, API contract, all tests, known vulnerabilities, alert rules, and a trial deployment and rollback of the image. A version tag publishes the image that passed as `ghcr.io/<owner>/<repository>:<tag>`:

```bash
git tag v0.1.0 && git push origin v0.1.0
```

Nothing is deployed automatically, because there is no server yet. To run a version with the local database on any machine with this folder and Docker:

```bash
IMAGE=ghcr.io/<owner>/<repository>:v0.1.0 sh scripts/deploy.sh
```

| Step of `scripts/deploy.sh` | If it fails |
| --- | --- |
| Build or download the image | Nothing has changed |
| Update the database schema | The running version continues |
| Replace the running copy and wait until it is ready | The previous container is restored and the command reports an error. After a first deployment there is none: use `scripts/dev.sh` |

If a version is ready but behaves badly, return to the one before:

```bash
sh scripts/deploy.sh rollback
```

Rollback does not undo schema changes, so a migration may only add. Remove old columns in a later release.

To go back from the container to `scripts/dev.sh`, first run `docker compose --profile app stop service`.

Before using this on a server, replace the passwords in `compose.yaml`, which are for local use only, and put an HTTPS proxy in front of port 8080. Behind a proxy, set `trust_forwarded_for = true`; otherwise all customers count as one address and share its limit of 100 streams.
