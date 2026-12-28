# Changelog

## [0.1.0] - 2026-12-28

### Added

- **The ingester can log in to NATS by name** (`NATS_USER`, blank by default).
  QTE's NATS can run one login per role, and the one for this service,
  `ingester`, cannot command the engine, read what other clients exchange or
  touch a stream. `NATS_TOKEN` is then its password, replies come back on
  `_INBOX_<user>` and QTE creates the stream. Blank keeps the shared token, so
  deploy this version first and set the variable when QTE switches: see
  "Logging in by name" in the README.

### Fixed — a lost NATS connection that never came back

- **A client that NATS closed for good is replaced.** nats-py reconnects after a
  dropped socket, but closes its client on most `-ERR`s: a revoked login, too
  many connections, a payload over the limit. Nothing dialled again after that,
  and the ingester published nothing until it was restarted. It now dials a new
  client, waiting `NATS_RECONNECT_TIME_WAIT` and then twice as long after each
  attempt, up to the new `NATS_RECONNECT_MAX_WAIT` (30 s). Only a connection
  that held that long resets the wait, so a login that is accepted and then
  closed is not dialled in a tight loop.
- **History requests are served again on the new client.** The responder saw its
  old, dead subscriptions and only announced itself online.
- **The JetStream stream is checked after every reconnect**, not only on a new
  connection, so a NATS that comes back without its data gets its stream back.
- **A dial that times out closes its socket.** Each one used to leave a
  connection open.
- **A refused login says so.** It was reported as a server that did not answer.

### Changed — a long NATS outage no longer stops the ingester

- **`NATS_GIVE_UP_AFTER_ATTEMPTS` is `0` by default** (was `300`): the ingester
  keeps retrying, and bars flow again as soon as NATS is back. Stopping after
  about ten minutes made an outage plain to see, but it also lasted until
  somebody started the process, long after NATS had returned. The message below
  makes it visible instead. **An existing `.env` that still sets `300` keeps the
  old behaviour**: set it to `0` or delete the line.
- **One Telegram message per outage.** *NATS Unavailable* is sent after
  `NATS_OUTAGE_ALERT_SECONDS` (new, 300) without a stable connection, with the
  last error, and *NATS Reconnected* once it is over. *NATS Disconnected* is
  gone: a shorter drop is only logged. An error that repeats during an outage is
  logged at `ERROR` once and then at `WARNING`, so it does not fill the error
  chat.

### Security

- **A refused setting no longer prints the NATS token.** A wrong
  `NATS_RPC_SUBJECT_PREFIX` showed every NATS setting, `NATS_TOKEN` included, in
  the start-up error. Errors now name the setting without its value.

### Added — a check for a stale `uv.lock`

- **`make lock-check`** runs `uv lock --check` and is the first step of
  `make check`. A version or dependency change committed without relocking
  otherwise goes unnoticed until the next `uv run` rewrites the lockfile.

### Fixed — idempotency: a producer that never retried, and marks moved too early

- **A publish that fails is retried** (`NATS_PUBLISH_RETRIES`, default 2,
  `NATS_PUBLISH_RETRY_DELAY` apart) instead of being counted and dropped. The
  whole de-duplication apparatus — a deterministic `event_id` riding as
  `Nats-Msg-Id`, a `DUPLICATE_WINDOW_SECONDS` sized to cover a recovery read —
  exists so that re-sending a bar is safe, and nothing ever re-sent one: the
  pipeline was at-most-once, and on a link that stalls for tens of seconds
  several times an hour every bar lost to a stall waited for a subscriber to
  notice the gap and ask for history. Bounded, because the dispatcher's queue
  is not: a NATS that stays down is still the watchdog's business.
- **A duplicate is no longer counted as published.** JetStream acknowledges a
  publish it already has and stores nothing, so no consumer is handed that
  message; `/status` counted it among `published` all the same. It is now
  `duplicates`, and `EventPublisher.publish` returns whether the transport
  took the event.
- **The Binance gateway moves a stream's mark only once the bar is away.** It
  remembered the open time *before* building the bar, so a candle the schema
  refuses — an impossible high — advanced the mark and the corrected update
  Binance sends next read as a bar already published: the close was lost for
  good. The MT5 gateway had the order right; both now emit, then remember.
- **A history responder that cannot subscribe for every gateway subscribes for
  none.** A `subscribe` that failed partway left the earlier gateways
  subscribed, every gateway announced as online, and the reconnect hook taking
  its "already subscribed" branch for good — so the gateways that missed out
  were advertised as answering and a caller could only find out by timing out.
  `start` now rolls back and the reconnect replays the whole set.
- **A gateway whose thread will not stop is not started again.**
  `ThreadedIngestion` cleared one shared stop event on start, which would wake
  a thread still inside a venue call back up and leave two threads sharing one
  process-global MetaTrader5 session. The restart is refused instead, and the
  thread handle is kept so it can be.
- **A duplicate no longer moves `last_published_at` either**, and `make status`
  reports `duplicates` beside `published` as `/status` does. The timestamp is
  what an operator reads to tell a quiet venue from a pipeline that stopped
  delivering, so stamping it for a message no subscriber is handed hid the
  failure it is there to show.
- **Shutdown no longer spends the drain budget waiting to retry.**
  `drain_timeout` is the budget for every bar still queued, and a publish that
  failed sat out its whole `NATS_PUBLISH_RETRY_DELAY` inside it — so a stop
  during a NATS outage flushed fewer bars than it had time for. The waits now
  end when the drain begins and the remaining attempts run back to back.
- **A second responder `start` drops what the first one subscribed.** Nothing
  pointed at those subscriptions once the list was replaced, and they kept
  answering: the queue group would hand a request to a responder the object no
  longer knew it had. Not reachable through the reconnect hook, which only
  starts when there are none.
- **The `online` announcement is documented as idempotent.** It repeats on
  every reconnect — several times an hour on a relayed link — and carries
  nothing new; a subscriber that re-requests every window on each one turns a
  flapping link into a stream of venue reads.

### Fixed — a reconnect loop with no pause, a leaked NATS client, short or unfinished Binance history

- **MT5 no longer redials in a loop with no pause.** When a poll found the
  terminal cut off from its trade server, the gateway thread dialled again at
  once. `initialize()` attaches to a running terminal regardless, so it
  succeeded, the next poll failed and the loop went round again — thousands of
  times a second against the fake terminal, flipping *running* ↔
  *disconnected* with a Telegram message on every turn. The thread now waits
  `reconnect_interval_seconds` after a lost connection (still answering
  history requests meanwhile), and `connect` counts as done only once
  the terminal reaches its trade server.
- **A NATS client whose JetStream stream cannot be set up is closed.** It
  used to stay open while the background retry dialled a new one, leaking a
  live connection and its reconnect loop on every attempt. The failure is now
  a `ConnectionError` like any other dial that failed: retried, and counted by
  the give-up watchdog. The deliberate close does not notify *NATS
  Disconnected*.
- **Binance history is read page by page.** One klines request returns at
  most 1000 rows, so a request for more came back with 999 bars and
  `truncated: false`, which says the venue had no more. The gateway now pages
  back with `endTime` until it has `count` bars or the venue runs out, up to
  `NATS_HISTORY_MAX_BARS`.
- **Binance history never hands out the bar still forming.** It used to be
  told apart by comparing its close time with this host's clock, which cannot
  sync NTP on the live deployment: a clock a few seconds fast returned the
  forming candle as closed. Two tests now have to agree — a row is closed when
  it is not the newest of its page, the one place Binance puts a forming bar,
  or when its own close time is at least `CLOSED_BAR_TOLERANCE_MS` (10 s) past
  our clock. Neither alone is enough: the position says nothing about a page
  whose newest row really is closed, and the clock drifts.
- **A history read that cannot be finished is refused, not answered short.**
  The reply has no way to say "cut off", so fewer bars than asked reads as
  "this is all the venue has" and leaves a strategy on a window it thinks is
  whole. New `history_budget_seconds` (default 15 s, under
  `NATS_HISTORY_TIMEOUT`) bounds the page loop and refuses with the count read
  so far — ask for fewer — rather than letting the subscriber time out; a page
  that comes back with bars already read, a venue ignoring `endTime`, is
  refused the same way. A page that is simply short still means the venue has
  no older bars, which is not truncation.
- **A JetStream stream that cannot be *read* no longer costs the connection.**
  `_ensure_stream` swallowed every `stream_info` failure and created the
  stream blind, which raises on the one that already exists — and with the
  change above that discarded the connection and fed the give-up watchdog, so
  a stalled read or a drifted stream config would stop the service within ten
  minutes while every publish would have worked. Only a stream the server
  answers `NotFoundError` for is created now; any other read failure is a
  warning and the connection stands.

### Changed — the service runs in the foreground; backgrounding belongs to the host

- **`make start` is the blocking foreground run** (`uv run python -m
  ingester`). `make dev`, `make run`, `make logging` and `make logs` are gone,
  along with `ingester/start.py` and `ingester/logs.py`. Detaching a process,
  guarding the port, waiting for readiness and tailing a rolling log are all
  things a supervisor does better: systemd or pm2 on Linux, NSSM/`sc.exe` or
  Task Scheduler on Windows. They also restart on failure and start at boot,
  which this repository never did.
- **Stopping through the supervisor is the point.** `ExecStop` sending `SIGINT`
  (pm2's default) runs the ordered shutdown — gateways, NATS drain, the Telegram
  *stopped* message — which `make stop`, a hard kill by port, cannot. `make
  stop` stays for a wedged port and `make status` for "is it up", both working
  on whatever holds `APP_PORT` however it was started.
- Why not keep a detached run of our own: on Windows it has nowhere safe to
  live. Spawning with `DETACHED_PROCESS` leaves the `uv` launcher without a
  console, so Windows hands the ingester a brand new **visible** one — and
  closing that stray window sends `CTRL_CLOSE_EVENT`, killing the service with
  no log line, no Telegram message and no NATS drain. Quick Edit on such a
  console also blocks every writer while text is selected. A window-less run
  cannot be read without a log tailer this repository should not own, and it
  still would not restart on failure.

### Added — `LOG_CONSOLE` and `LOG_RETENTION_DAYS`

- **`LOG_CONSOLE` (default `true`) drops the stdout mirror.** The day file is
  the log; stdout was a second, unconditional handler. `logging` is synchronous,
  so that write happens on the thread that logged — a gateway's own poll thread
  — and a console that cannot keep up delays bar-close detection. Under a
  supervisor that already captures stdout the mirror is duplicate work, so set
  it to `false` there.
- **`LOG_RETENTION_DAYS` (default `30`) deletes old day files** at start-up and
  at each midnight roll — nothing ever did before, and at `DEBUG` this service
  has written **400 MB in one day** (7.5 KB per DEBUG line, which dumps the
  whole venue payload). Only `<YYYYMMDD>.log` names are considered, so a file
  the logger did not create as a day file is never touched, and a file that
  cannot be deleted is skipped rather than raised on. `0` keeps everything, for
  a host where something else rotates the directory.
- `.env.example` says plainly that `LOG_LEVEL=DEBUG` is for investigating, not
  for running.

### Added — checking whether the service is running

- **`make status` (`uv run python -m ingester.status`)** reports the state of a
  run from outside it, which a detached `make start` leaves no other way to
  see. It asks two questions in order: who holds `APP_PORT` — through
  `stop.find_pids`, the same probe `make stop` kills by, so the two can never
  disagree — and then what `GET /status` answers, printing each gateway's
  status, symbols, timeframes, publish counters and newest published bar.
- **A held but silent port is reported as wedged, not as running.** `find_pids`
  alone cannot tell a started ingester from one that never finished starting
  up; the HTTP probe can.
- **The exit code is for scripts**: `0` running and healthy, `1` not running,
  `2` running but unreachable, with NATS disconnected, or with a gateway that
  is not running. `PORT=` / `HOST=` override `.env` for a one-off, and a
  wildcard `APP_HOST` is dialled over loopback. Nothing is written and no
  process is signalled.

### Fixed — an unreachable NATS no longer floods Telegram, and is recovered from

- **The ERROR mirror de-duplicates on the log statement, not on the formatted
  message.** `TELEGRAM_LOG_DEDUP_WINDOW` never collapsed the spam it exists
  for: `"Failed to publish %s: %s"` carries a fresh `event_id` per bar, so a
  NATS that was down turned **every closed bar into its own Telegram
  message**. The key is now `logger:level:<unformatted message>`, and the first
  message that gets through after the window says how many were suppressed
  meanwhile. Two different failures sharing one log statement now read as one
  message plus a count; the full text of each is in the day's log file.
- **A run of identical publish failures is one ERROR.** The dispatcher reports
  the first failure of a kind at ERROR and the ones that follow at WARNING, so
  the mirror forwards the news and not the outage repeated once per bar. The
  level returns to ERROR as soon as the failure changes or a publish succeeds.
  `failed` and `last_error` on `/status` are unchanged.
- **A first connect that fails is now retried.** nats-py's reconnect loop
  belongs to a client that a failed `connect()` never created, so an ingester
  started before its NATS server stayed cut off from it **for the whole run** —
  the comment in `runtime.py` claiming otherwise was wrong. `NatsConnection`
  now keeps dialling in the background every `NATS_RECONNECT_TIME_WAIT`, and a
  late connect is reported and hooked like a reconnect. The give-up watchdog is
  unchanged, so a NATS that never answers still stops the service.
- **The history responder subscribes on that late connect.** `start()` raises
  when NATS is down and there is then nothing for nats-py to re-establish; the
  first connect that works now subscribes and announces, instead of leaving the
  ingester publishing bars and answering no history request until a restart.

### Fixed — a NATS error with an empty message is no longer a blank log line

- **The connection's error callback formats with `%r`, not `%s`.** nats-py
  hands `error_cb` exceptions whose `str()` is empty — a bare `TimeoutError`
  from a reconnect attempt is the common one — so every such failure wrote
  `NATS error:` with nothing after it. On a link that stalls and recovers
  several times an hour those blank lines were the only record of what nats-py
  was failing on, which is exactly when an operator has nothing else to go on.
  The same run now reads `NATS error: TimeoutError()`. The ERROR mirror
  de-duplicates on the unformatted message, so no more of it reaches Telegram
  than before.
- **`AGENTS.md` now records what the live deployment's network does to this
  service.** Its host can send UDP on port 53 only, so Tailscale never
  establishes a direct path and everything reaching NATS is relayed over TCP
  through DERP. A few seconds of loss on that relay stalls the NATS connection
  for tens of seconds: `[WinError 121] The semaphore timeout period has
  expired`, `nats: timeout` and `Authentication Timeout`, several times an
  hour, with every client on the host dropping in the same second because one
  DERP connection carries them all. The bars survive it — `qte-ingest` asks
  for the gap through a history request — and nothing in this repository is at
  fault, which is the part worth writing down. Blocked UDP also keeps NTP from
  syncing, and a drifting host clock has a deadline: `qte-ingest` drops a bar
  whose bucket closes more than five seconds after its own clock.

### Fixed — the test suite no longer writes to the service log

- `ingester.logger` resolves `LOG_DIR` at import time from the real `.env`, so
  `uv run pytest` appended its fakes to the day's service log, which showed
  EURUSD bars no venue sent, a watchdog armed after one attempt and a
  Telegram that was "down", mixed into what a running ingester had written. A
  new `tests/conftest.py` points `LOG_DIR` (and `SOURCE_CONFIG_DIR`) at a
  temporary directory before any `ingester` module is imported.

### Added — stopping the service: by hand, and by itself

- **`make stop`** (`uv run python -m ingester.stop`) force-stops a running
  ingester: it reads `APP_PORT` from `.env` and kills **every** process whose
  socket has that TCP port as its **local** port — `taskkill /F /T` on
  Windows, `SIGKILL` elsewhere — so a crashed or wedged run cannot keep the
  port and block the next `make start`. Owners are read with `netstat -ano`
  (Windows) or `ss 'sport = :<port>'`, falling back to
  `lsof -iTCP:<port> -sTCP:LISTEN`: a process merely *connected* to someone
  else's `:8090` is never killed, and PID 0/4 are skipped. Nothing else is
  filtered — whatever else holds that port goes down with it.
  `make stop PORT=8091` overrides the port for a one-off. The kill skips the
  ordered shutdown (no *stopped* message, no NATS drain); nothing is buffered
  to disk, so no bar is lost — Ctrl-C is still the way to stop it politely.
- **The ingester now stops itself when NATS stays unreachable.** New
  `NATS_GIVE_UP_AFTER_ATTEMPTS` (300) and `NATS_GIVE_UP_WINDOW_SECONDS`
  (1800): one failed attempt is counted per `NATS_RECONNECT_TIME_WAIT` while
  the link is down, and once that many land inside the rolling window the
  process posts **NATS Unreachable — Ingester Stopping** and shuts down
  through the normal lifecycle, so the message is delivered before it goes. It
  does **not** restart itself — an operator does, by hand. A reconnect does
  not clear the count, so a link that keeps flapping inside the window gives
  up too; `0` disables it entirely.
- **Why.** An ingester that cannot reach NATS publishes nothing. Retrying
  silently for hours leaves a process that looks alive, answers `/health` and
  delivers no bars; being plainly down, with a reason in the chat, is what an
  operator can act on. The watchdog polls the connection instead of counting
  nats-py's `error_cb`: that callback also fires on a healthy connection, and
  never fires at all when the *first* connect was abandoned — which is exactly
  the case where the process would otherwise run blind forever.
- **Under a supervisor**, configure it to leave the process down after this
  shutdown; an automatic restart only dials the same dead NATS again.

### Changed — history is asked for, not pushed at start-up (breaking)

- **A gateway publishes nothing at start-up.** The first read only records the
  latest closed bar; `backfill_on_start` is gone from `[mt5]` and `[binance]`,
  and with it the warm-up window. A subscriber that needs the bars from before
  it was listening sends a **history request** and gets them in one reply — it
  decides which series and how many bars, and the ingester holds no warm-up
  setting.
- **New: `<rpc_prefix>.history.<gateway>.<symbol>.<timeframe>`**, core NATS
  request/reply. Body `{symbol, timeframe, count}`; reply `{status, bars, …}`
  with the same `bar` objects a `bar.closed` event carries, closed bars only,
  oldest first. Contract in `ingester/schemas/history_schema.py`, samples in
  `examples/nats/history.*.json`. Refusals are answered too, with a `code` that
  says whether asking again can help.
- **New: `<rpc_prefix>.online.<gateway>`**, an announcement published once a
  gateway is answering requests and again after every NATS reconnect
  (`examples/nats/ingester.online.mt5.json`). A subscriber starts without the
  ingester, asks nothing on a timer, and reacts to this by checking its
  windows and requesting the short ones.
- **`warmup_bar`, `warmup_index` and `warmup_total` are gone from
  `bar.closed`.** Every message on that subject is a close. `SCHEMA_VERSION`
  stays `1.0.0`: a decoder that read a missing `warmup_bar` as `false` — which
  the contract required — reads the same bars it always did. The two entries
  that introduced those fields are dropped from this changelog rather than
  listed and then undone: nothing was released carrying them.
- **Why.** A window sent as numbered events has to be reassembled, and JetStream
  de-duplicates on `event_id`: a restart inside `NATS_DUPLICATE_WINDOW_SECONDS`
  had every warm-up bar dropped by the stream, and a restart after it lost the
  newest ones — including the bar that ends the window, which left the
  subscriber buffering a batch that never completed. It also triggered on the
  wrong side: the ingester only knows when *it* restarted, not when the
  subscriber's window is short.
- **Settings.** `[mt5] warmup_bars` is renamed **`recovery_bars`** — it only
  ever sized the read that recovers bars after a terminal disconnect.
  `[binance] warmup_bars` is removed. A market file still carrying
  `backfill_on_start` or `warmup_bars` is refused at start-up as an unknown
  key. New in `.env`: `NATS_RPC_SUBJECT_PREFIX` (blank =
  `<NATS_SUBJECT_PREFIX>_RPC`; refused when it sits under
  `NATS_SUBJECT_PREFIX`, where the stream would capture requests),
  `NATS_HISTORY_MAX_BARS` (5000), `NATS_HISTORY_TIMEOUT` (20s).
- **No new network exposure.** The subscription rides the connection the
  publisher already holds; nothing inbound is opened. Each gateway joins the
  queue group `<rpc_prefix>-history-<gateway>`.
- **MT5 history is read on the gateway thread**, between two polls
  (`ThreadedIngestion._call_on_thread`), and is served without waiting out the
  poll interval. `/status` gains `history_served` / `history_refused`.
- **The JetStream ack is read.** A publish the stream drops as a duplicate is
  logged as `JetStream DROPPED … — no consumer receives this message` instead
  of `Published`.

### Configuration — the payload schema version is a setting

- `SCHEMA_VERSION` moves out of `market_event_schema.py` into `.env`
  (`SCHEMA_VERSION=1.0.0`, read as `settings.contract.VERSION`). The default is
  unchanged, so the published payload is too. The `SCHEMA_VERSION` constant is
  no longer exported from `ingester.schemas`.

### Configuration — the JetStream stream name is derived, not configured

- `NATS_STREAM_NAME` is gone. The JetStream stream is now named after the first
  token of `NATS_SUBJECT_PREFIX`, because it has to listen on
  `<NATS_SUBJECT_PREFIX>.>` to accept a publish and a stream is never
  reconfigured once created — two separate settings meant one could be changed
  without the other, rejecting every publish long after the edit. Operators
  whose prefix and stream name already matched (the template's `INGEST`) see no
  change; anyone who had them differ keeps publishing under the prefix and a
  stream named after it is created, leaving the old stream's bars behind. Remove
  the line from `.env`; a leftover one is ignored.

### Internal — gateways grouped by market

- Venue packages moved under the market they serve:
  `ingester/gateways/mt5` → `ingester/gateways/forex/mt5` and
  `ingester/gateways/binance` → `ingester/gateways/crypto/binance`. Import
  paths change accordingly and the old ones are gone, and so do the logger
  names printed in the log files and the Telegram error chat
  (`ingester.gateways.mt5.ingestion` → `ingester.gateways.forex.mt5.ingestion`)
  — update any log filter that matches them. Configuration and the published
  payload do not change.
- `IngestionContext.ingestion_dependencies()` hands every gateway builder the
  shared publisher, notifier and instance id, replacing the copies each builder
  carried.

### Internal — shared gateway bases

- `AsyncStreamIngestion` in `core/ingestion.py` owns the connect → receive →
  reconnect loop for asyncio venues; `BinanceIngestion` extends it and keeps
  only its frame handling. Its log lines now name the gateway from
  `GatewayEnum` (`binance connect failed`) instead of `Binance …`.
- Per-stream de-duplication moved into `BaseIngestion` (`_is_new_bar`,
  `_remember_bar`), used by both gateways. The MT5 gateway now remembers each
  bar as it is emitted rather than once per poll, so a record that fails
  mid-window no longer causes the bars before it to be published twice.
- `BaseBarDTO` in `core/dto.py` is the base of `Mt5RateDTO` and
  `BinanceKlineDTO`.

### Removed — `cfd` market

- `MarketEnum.CFD` is gone: `SOURCE_MARKET` accepts `forex` and `crypto` only,
  and `cfd` in it is now refused at start-up. No gateway ever published
  `source.market = "cfd"`, so the payload a subscriber receives is unchanged
  and `SCHEMA_VERSION` stays `1.0.0`; a subscriber that lists the accepted
  market values can drop `cfd`.

### Breaking — schema `1.0.0`

- Renamed `source.ingestor_id` to `source.ingester_id` in every published
  event. `qte-ingest` must read the new field name.

### Breaking — configuration

- **Several markets in one process.** `SOURCE_MARKET` in `.env` names the
  markets to run (`forex,crypto`); each is read from
  `<SOURCE_CONFIG_DIR>/<market>.toml` and started side by side. Replaces
  `APP_GATEWAYS`, which is **gone**.
- **Gateway settings moved from `.env` to `config/<market>.toml`.** One
  `[gateway]` table per venue, `enable = true/false` first, keys lower case.
  A gateway's market is the file its table lives in, so `MT5_MARKET` is
  **gone** too. What moved out of `.env`:

  | `.env` (removed) | `config/forex.toml` |
  | --- | --- |
  | `MT5_SYMBOLS` | `[mt5] symbols` |
  | `MT5_SYMBOL_SUFFIX` | `[mt5] symbol_suffix` |
  | `MT5_TIMEFRAMES` | `[mt5] timeframes` |
  | `MT5_SERVER_TIMEZONE` | `[mt5] server_timezone` |
  | `MT5_POLL_INTERVAL_SECONDS` | `[mt5] poll_interval_seconds` |
  | `MT5_CATCHUP_BARS` | `[mt5] recovery_bars` (renamed twice — see the top entry) |
  | `MT5_BACKFILL_ON_START` | removed — see the top entry |
  | `MT5_RECONNECT_INTERVAL_SECONDS` | `[mt5] reconnect_interval_seconds` |

  `MT5_TERMINAL_PATH`, `MT5_LOGIN`, `MT5_PASSWORD`, `MT5_SERVER` and
  `MT5_TIMEOUT_MS` **stay in `.env`**: they are secrets and host paths, and the
  market files are meant to be readable and diffable.
- **`catchup_bars` is now `recovery_bars`** in `[mt5]`, and is gone from
  `[binance]`. (It was renamed to `warmup_bars` first; the top entry renamed it
  again, once it was clear the key only ever sized an outage re-read.) The old
  key is refused as an unknown key, so a market file still carrying it is
  reported as **Ingester Degraded** — rename it in your own `config/*.toml`
  after pulling. The published payload is unaffected: it is
  how many closed bars a read covers, never a field on the wire.
- `config/*.toml` is git-ignored; `config/forex.example.toml` and
  `config/crypto.example.toml` are the committed templates. Copy them after
  pulling: a market with no file is reported as **Ingester Degraded**.

The published payload is unchanged — `SCHEMA_VERSION` stays `1.0.0` and
`qte-ingest` needs no change for this.

### Added

- **Binance gateway (`market = crypto`).** Closed bars from the public kline
  websocket: one combined stream carries every symbol × timeframe, and only the
  update Binance flags `k.x == true` is published. Canonical `close_time` is
  `open_time + timeframe` rather than Binance's `T` (one millisecond short of
  the next open), `quote_volume` and the trade count are carried, and `spread`
  is `null` — an order book quotes no broker spread. Per-stream de-duplication
  means a reconnect that replays a bar publishes it once. Runs on any OS and
  needs no API key. Example payload:
  `examples/nats/bar.closed.binance.json`.
- **Markets fail independently.** A market whose file is missing, unparseable,
  names an unknown gateway or mistypes a key is reported as **Ingester
  Degraded**; the markets that loaded still ingest. The same holds for a
  gateway that will not start — MT5 on a non-Windows host no longer takes the
  crypto market down with it. A process where nothing ends up ingesting (every
  `enable = false`, or an empty `SOURCE_MARKET`) is degraded too, rather than
  reporting itself healthy while publishing nothing.
- **Market files cannot overreach.** A table setting `market` is refused — it
  could only contradict the file it lives in — and so are `login`, `password`,
  `server`, `terminal_path` and `timeout_ms`, which stay in `.env`. One gateway
  enabled in two markets is refused in the second: MetaTrader 5 keeps a single
  process-wide terminal session, and `event_id` carries no market, so two
  instances would publish colliding ids.
- `/status` and the **Ingester Running** notification now name each gateway's
  market, so `mt5` and `binance` streams are traceable to their file.
- `websockets` is now a direct dependency (it was already present through
  `uvicorn[standard]`); the Binance gateway imports it.

### Added (Binance)

- **`[binance].backfill_on_start` and `[binance].warmup_bars`** (both removed
  again before release — the top entry replaced them with history requests,
  answered from the same REST endpoint). The kline
  websocket only carries bars that close while it is connected, so the bars
  that closed before start-up were never published. With
  `backfill_on_start = true` the gateway reads the last `warmup_bars` closed
  bars per stream from Binance's REST klines endpoint — once the socket is
  open, so no bar falls between the two — and publishes them before the live
  ones: a subscriber sees backfill and current bars as one continuous series.
  Only streams nothing has been published for yet are read, so a reconnect
  does not re-read what the socket already delivered, and a REST failure is
  logged without costing the live socket. Both default to off/5, so the
  behaviour of an existing `config/crypto.toml` does not change. Pair it with
  JetStream, which drops the replayed duplicates by `event_id`.
- **`[binance].klines_url` and `[binance].http_timeout_seconds`.** The REST
  endpoint that backfill reads, written out in full because its path differs
  per product (`/api/v3/klines` on spot and the testnet, `/fapi/v1/klines` on
  USD-M futures). Keep it on the same product as `ws_url`.
- `BinanceKlineDTO.from_rest_row()` reads Binance's positional REST rows;
  `KlineHistory` in `gateways/crypto/binance/history.py` is the HTTP seam,
  faked in tests like the websocket.

### Added (MT5)

- **Broker affix detection.** `[mt5].symbols` names the bare instrument
  (`XAUUSD`); the gateway asks the terminal what this broker calls it
  (`XAUUSDm` on Exness) and reads bars from that name. The published `symbol`
  and therefore `event_id` stay the configured name, so the wire contract is
  unchanged and survives a change of broker. `symbol_suffix` settles a tie
  between equally close candidates; a fully spelled name is used verbatim.
- **`[mt5].backfill_on_start`** (removed again before release — the top entry
  replaced it with history requests). Publishes the closed bars found at
  start-up instead of only recording them, so a crash no longer silently skips
  the bars that closed while the process was down. Bounded by `warmup_bars`;
  pair it with JetStream, which drops the replayed duplicates by `event_id`.
- **Errors in their own Telegram chat.** `TELEGRAM_LOG_ERRORS_ENABLED` mirrors
  every `ERROR` record to `TELEGRAM_LOG_CHAT_IDS` with an optional separate
  bot token, its own queue and a `TELEGRAM_LOG_DEDUP_WINDOW` suppression
  window.

### Changed

- **Start-up failures no longer stop the process.** An unreachable NATS or a
  gateway that will not start is logged, reported as **Ingester Degraded** and
  survived; NATS reconnects underneath. A supervisor restart would only drop
  more bars.
- One malformed record on one symbol is logged and skipped instead of aborting
  the whole poll cycle, so it can no longer starve the other symbols.
- JetStream: an existing stream whose subjects miss `NATS_SUBJECT_PREFIX`, or
  whose duplicate window is shorter than configured, is now reported. Streams
  are still never reconfigured.
- The **Ingester Failed To Start** notification is gone: there is no longer a
  start-up path that reports it. **Ingester Degraded** replaces it.
- Spelling harmonised repository-wide: `ingestor` → `ingester`. The Python
  package is now `ingester/` (`python -m ingester`), the project is
  `algo-trading-ingester`, and `APP_NAME` defaults to `algo-trading-ingester`.
  No environment variable name changed.
