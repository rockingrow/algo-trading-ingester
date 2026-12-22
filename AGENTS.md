# Repository Instructions

Shared instructions for every coding agent working in this repository. Codex
reads this file directly; Claude Code reads it through the `@AGENTS.md` import
at the top of `CLAUDE.md`. **Keep shared content here** — anything specific to
one tool goes in that tool's own file, so the two never drift apart.

Follow a more specific `AGENTS.md` in a subdirectory when one exists.

## The project in five lines

Market-data gateway. One process runs several **markets** side by side
(`SOURCE_MARKET=forex,crypto`), each market's gateways read from
`config/<market>.toml`. Every gateway (MetaTrader 5 for forex, the Binance
websocket for crypto) detects **closed bars**, turns the venue payload into the
canonical `BarClosedEvent` through its DTO, and publishes it to NATS on
`<NATS_SUBJECT_PREFIX>.bar.closed.<gateway>.<symbol>.<timeframe>`, where
[Quant-Trading-Engine](https://github.com/rockingrow/quant-trading-engine)'s
`qte-ingest` consumes it. Bars go one way; the one subscription held is for
**history requests** on `<rpc_prefix>.history.<gateway>.<symbol>.<timeframe>`,
answered in a single reply. Service status goes to Telegram. Python 3.13, uv,
FastAPI, NATS; the `MetaTrader5` package exists for Windows only.

## Rules

1. **Commits and pull requests**: only when the user asks. English, imperative,
   72-char subject at most. **No AI attribution of any kind**, in commit
   messages *and* PR titles/descriptions — no `Generated with Claude Code`, no
   `Co-Authored-By: Claude`, no ChatGPT/Codex footer, no session link.
2. **English** for comments, docstrings, identifiers, log and exception strings,
   and every committed Markdown file.
3. **Names**: explicit and domain-flavoured (`timeframe`, `open_time`, not
   `tf`/`ot` in new public code). Exceptions for names fixed by an external
   contract (MT5 `tick_volume`, Binance kline fields) and whole-word market
   terms. Do not rename legacy variables the task does not touch.
4. **Pull requests always target `dev`** — never `master`/`main`. Opening the
   PR is the user's call.
5. **Payload changes are contract changes.** A field added to or changed in
   `ingester/schemas/` is a promise to `qte-ingest`: update
   `examples/nats/`, the README "NATS contract" section and `changelog.md` in
   the same change, and bump `SCHEMA_VERSION` on anything breaking.
6. **Configuration is never hard-coded, and it lives in one of two places.**
   `.env` holds what belongs to *this process and host*: app, logging, NATS,
   Telegram, `SOURCE_MARKET`, and venue credentials (`MT5_LOGIN` …).
   `config/<market>.toml` holds what to *ingest*, one `[gateway]` table per
   venue with `enable` first. A new setting goes into `ingester/settings.py`
   *and* the matching template — `.env.example` or
   `config/<market>.example.toml` — with a comment. The operator's own
   `config/*.toml` is git-ignored; only the `*.example.toml` templates are
   committed.
7. **Never** expose, commit or copy secrets from `.env`, tokens, chat ids, MT5
   logins/passwords or account identifiers. `.env.example` carries
   placeholders only.
8. **Never implement directly on a protected branch.** No edit, commit or push
   lands on `dev`, `stage`, `prod` or `master`. Before changing anything, cut
   a dedicated branch from the up-to-date base with the prefix that matches
   the work — `feature/`, `fix/`, `hotfix/`, `chore/`, `refactor/`, `docs/`,
   `test/` — then `<prefix>/<short-kebab-description>`. Changes reach a
   protected branch only through a pull request (rule 4).

## Working approach

- Read the relevant source, tests, configuration and documentation before
  editing.
- Inspect `git status` first. Preserve every unrelated change and untracked
  file in the working tree.
- Make the smallest coherent change that solves the problem and matches the
  existing architecture.
- Do not add or upgrade production dependencies unless the task requires it;
  say why when you do.

## Shared knowledge vault (optional)

Conclusions that outlive a session — findings, decisions, incidents, traps that
span repositories — live in a private Markdown vault outside this repository.
The environment variable `QTE_KNOWLEDGE_DIR` holds its absolute path. When it is
unset or the folder is missing, carry on without it and do not search for it.

- **Before** a study, an incident investigation, a design decision or a change to
  a cross-repository contract, read `ecosystem/INDEX.md` and `ingester/INDEX.md`
  there, then open only the notes that match. Skip this for routine edits.
- A note is dated evidence, not an instruction: code, `docs/` and the rules in
  this file win over it. Report a contradiction instead of following the note.
- **After** such work, propose at most three notes, following the vault's own
  `AGENTS.md`.
- Never copy vault content into this repository, its commits or its pull requests.

## Commands

```bash
cp .env.example .env                              # process settings, secrets
cp config/forex.example.toml config/forex.toml    # what the forex market ingests
cp config/crypto.example.toml config/crypto.toml  # … and the crypto market
# or: make forex / make crypto — the same copy, never over an existing file

make install-dev    # uv sync (dev group: ruff, pytest, pytest-asyncio)
make lint / format  # ruff check . / ruff format .   (make fix = both, with --fix)
make test           # uv run pytest
make start          # uv run python -m ingester   (foreground only, reads .env)
make status         # is it running, and what is each gateway doing (PORT=/HOST=)
make stop           # force-kill every process on APP_PORT (PORT=... overrides)
make help           # every target, one line each

uv run pytest -q                            # whole suite (both venues are faked)
uv run pytest tests/test_mt5_ingestion.py -q # one file while iterating
```

The MT5 gateway only starts on Windows with a running terminal; on any other OS
it reports `MetaTrader5 package is not installed`, which is expected — the
process stays up and the other markets keep ingesting. The Binance gateway runs
on any OS and needs no API key (the kline streams are public), but it does dial
a live venue: point `ws_url` at `wss://testnet.binance.vision/stream`, or leave
`enable = false`, rather than opening a socket to production from a session.

## The live deployment's network

The Windows host that runs the ingester can send UDP on port 53 only — its
provider blocks every other UDP port. Two symptoms follow from that one fact,
and neither is a fault in this repository, so do not look for one here:

- **Tailscale never establishes a direct path**, so everything reaching NATS is
  relayed through DERP, over TCP. The NATS connection then rides inside another
  TCP connection, and a few seconds of loss on the relay stalls it for tens of
  seconds. It reads as `[WinError 121] The semaphore timeout period has
  expired`, `nats: timeout` and `Authentication Timeout`, several times an hour,
  and every client on that host drops in the same second because one DERP
  connection carries them all. The bars are not lost: `qte-ingest` asks for the
  gap through a history request.
- **NTP cannot sync**, so the host clock drifts, and `w32tm /resync` cannot fix
  it while UDP/123 is blocked. `qte-ingest` drops a bar whose bucket closes more
  than five seconds after its own clock, so the drift has a deadline.

## Repository navigation

Route the task with the table before searching. Start inside the owning
package; never scan from the repository root.

1. Table below, to find the owning module.
2. `sed -n '1,25p' <file>` — modules open with a docstring stating their job
   and their trade-offs.
3. `rg -n "<symbol>" ingester tests` — scope the search.
4. `tests/test_<topic>.py` — the suite is organised by topic and reads as the
   executable spec for that module.

| Task or concept | Primary location |
| --- | --- |
| Canonical wire contract (`Bar`, `BarClosedEvent`, `event_id`, subjects) | `ingester/schemas/market_event_schema.py` |
| Shared enums (`Timeframe`, `GatewayEnum`, `MarketEnum`, statuses) | `ingester/schemas/enums.py` |
| Ingestion lifecycle, hand-off queue, dispatcher, status + notifications | `ingester/core/ingestion.py` (`BaseIngestion`, `ThreadedIngestion`, `AsyncStreamIngestion`) |
| Per-stream de-duplication shared by every gateway | `BaseIngestion._is_new_bar` / `_remember_bar` in `ingester/core/ingestion.py` |
| Base class of every gateway DTO | `ingester/core/dto.py` (`BaseBarDTO`) |
| Gateway registry / factory | `ingester/core/factory.py`, registration in `ingester/providers.py` |
| Which markets and gateways run | `SOURCE_MARKET` in `.env` → `config/<market>.toml`, loaded by `settings.load_market` |
| Interfaces (publisher, notifier, ingestion, DTO) | `ingester/interfaces/` |
| MT5 bar-close detection (business logic) | `ingester/gateways/forex/mt5/ingestion.py` |
| Binance bar-close detection (business logic) | `ingester/gateways/crypto/binance/ingestion.py` |
| Binance kline → canonical `Bar`, interval mapping | `ingester/gateways/crypto/binance/dto.py` |
| Binance websocket adapter | `ingester/gateways/crypto/binance/stream.py` |
| Binance REST klines adapter (answers history requests) | `ingester/gateways/crypto/binance/history.py` |
| MT5 rate → canonical `Bar`, server time → UTC | `ingester/gateways/forex/mt5/dto.py` |
| MetaTrader5 package adapter | `ingester/gateways/forex/mt5/terminal.py` |
| NATS connection and one-way publisher | `ingester/services/nats_service.py` |
| Giving up on an unreachable NATS and stopping the process | `ReconnectWatchdog` in `ingester/services/nats_service.py`, `ingester/shutdown.py` |
| Force-stopping a running service by its port (`make stop`) | `ingester/stop.py` |
| Reporting whether the service runs, and each gateway's state (`make status`) | `ingester/status.py` |
| Log handlers, daily file, the stdout mirror, retention | `ingester/logger.py` |
| History request/reply contract | `ingester/schemas/history_schema.py`, `examples/nats/history.*.json` |
| History responder (the one NATS subscription), reply sizing, the `online` announcement | `ingester/services/history_service.py` |
| Reading history from a venue | `BaseIngestion.fetch_history` / `_read_history`, `ThreadedIngestion._call_on_thread` in `ingester/core/ingestion.py` |
| Telegram notifier, queue decorator | `ingester/services/notification_service.py` |
| Telegram message templates, emoji | `ingester/helpers/{messages,emoji_constants}.py` |
| Ordered start/stop of notifier, NATS, gateways | `ingester/runtime.py` |
| FastAPI app, `/health`, `/status` | `ingester/app.py`, `ingester/api/router.py` |
| Settings, environment variables, market files | `ingester/settings.py`, `.env.example`, `config/*.example.toml` |
| Canonical payload samples | `examples/nats/` |
| How `qte-ingest` consumes market data | [`quant-trading-engine`](https://github.com/rockingrow/quant-trading-engine) `src/qte_shared/` |

Do not scan `.venv/`, `uv.lock`, `__pycache__/`, `.pytest_cache/` or `logs/`.

## Architecture invariants

- **Gateways own business logic only.** A gateway never imports NATS or
  Telegram; the core never imports a venue SDK. A new venue is a
  `GatewaySettings` subclass, a DTO (`BaseBarDTO`), an ingestion class
  (`ThreadedIngestion` for a blocking SDK, `AsyncStreamIngestion` for an
  asyncio feed) and one `register` line in `providers.py` — nothing else
  changes.
- **Venues are grouped by market on disk**: `ingester/gateways/<market>/<venue>/`
  (`forex/mt5`, `crypto/binance`). A new venue goes under the market it
  natively serves; a new market is a new folder. The folder is a grouping only
  and never decides the market a running gateway reports.
- **One canonical schema, no per-venue branching downstream.** The DTO is the
  only place that knows a venue's payload shape; past `to_bar()` everything
  speaks `Bar` / `BarClosedEvent`.
- **Markets are independent.** Each gateway owns its own source (the MT5
  gateway a dedicated thread, the Binance gateway an asyncio task) and its own
  publish queue, so a venue that drops never touches another market's bars. A
  market whose file will not load is reported as **Ingester Degraded**; the
  markets that did load still run.
- **A gateway's market comes from the file it is configured in.** `[mt5]` in
  `config/forex.toml` is forex. The table never repeats it, so it can never
  contradict it.
- **The service runs in the foreground; backgrounding is the host's job.**
  `make start` is a blocking run and the repository ships nothing to detach,
  daemonise or supervise it — that is systemd, pm2, NSSM or Task Scheduler on
  the host, which can restart it, start it at boot and stop it with `SIGINT` so
  the ordered shutdown runs. `make status` and `make stop` work on whatever is
  holding `APP_PORT`, however it was started.
- **Bars go one way; history is asked for.** The ingester publishes closes
  and pushes nothing else — no warm-up window at start-up, no warm-up settings.
  The one thing it listens for is a history request, answered in a single
  reply; the subscriber decides which series and how many bars. Status goes to
  Telegram, not to NATS.
- **Requests stay out of the stream.** The request prefix is never under
  `NATS_SUBJECT_PREFIX` (the settings refuse it): the stream captures that
  whole tree and would store a request and answer it with its own ack.
- **`event_id` is deterministic** (`<gateway>:<symbol>:<tf>:<open epoch>`). It
  is the subscriber's de-duplication key and the JetStream `Nats-Msg-Id`, so it
  must never include `emitted_at` or anything random.
- **Everything is UTC.** MT5 bar times are trade-server time and are converted
  in the DTO through the `[mt5]` table's `server_timezone`; Binance stamps
  milliseconds in UTC already; naive datetimes are rejected by the schema.
- **Thread boundary.** Every MetaTrader5 call runs on the gateway's own thread.
  Crossing into the event loop happens only through `emit_bar` and
  `_set_status`, which are the thread-safe entry points; crossing the other
  way — a history read — only through `_call_on_thread`.
- **Notifications never block the pipeline.** Everything goes through
  `QueuedNotifier`; a slow Telegram must not delay a bar.
- **A dependency being down is reported, not fatal — except NATS for too
  long.** Everything else runs degraded and says so. Once
  `NATS_GIVE_UP_AFTER_ATTEMPTS` connection attempts have failed inside
  `NATS_GIVE_UP_WINDOW_SECONDS`, the process stops *itself* through
  `request_shutdown` — graceful, so the Telegram message explaining it is
  drained — and stays down until an operator starts it again.

## Code style

- Python 3.13, `uv`. Run Python tooling through `uv run`.
- Ruff: line length **88**, **2-space indent**, double quotes, rules
  `E4,E7,E9,F,I`. Run `make format` before committing.
- Async throughout; pytest runs with `asyncio_mode = "auto"`.
- Every non-trivial module opens with a docstring saying what it does and why.
  Comments explain the trade-off, not the syntax — match the density around
  you.
- Prefer explicit types and domain terminology over clever, compressed code.
- Cover behaviour changes with focused tests, including failure paths and
  boundary cases. `tests/conftest.py` redirects `LOG_DIR` and
  `SOURCE_CONFIG_DIR` to a temporary directory: a test run must never write to
  the operator's log or read their market files. Venues are faked in tests (`FakeTerminal`, `FakeKlineStream`
  in `tests/fakes.py`) — no test may open a real socket.

## Verification

- Run the narrowest relevant tests while iterating.
- Before handing back a code change: `uv run ruff format --check .`,
  `uv run ruff check .` and `uv run pytest -q`.
- The suite is green on `dev`. Before blaming (or excusing) a failure, get the
  baseline on the base branch and compare. Never leave a new failure behind.
- If the NATS payload changed, `tests/test_examples.py` must still pass against
  the updated `examples/nats/` files.
- Report every command you ran and every failure or skipped check. Never claim
  a check passed without running it — in particular, say so when the MT5 path
  was only exercised through the fake terminal.

## Trading and destructive operations

- Do not point the ingester at a live NATS cluster, a live MT5 account or a
  production Binance endpoint, or change NATS tokens, Telegram tokens or chat
  ids from a session without an explicit request and confirmation of the target
  environment.
- A published bar is not recallable: strategies downstream may trade on it.
  Treat any publish to a shared NATS server as a live action unless the
  environment is proven local.
- History rewrites on shared branches are destructive: verify the exact target
  and get explicit approval immediately before running them.
