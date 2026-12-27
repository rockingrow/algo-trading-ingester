# Repository Instructions

Shared by every coding agent: Codex reads this file directly, Claude Code through
the import in `CLAUDE.md`.

## The project

Market-data gateway. One process runs several **markets** side by side
(`SOURCE_MARKET=forex,crypto`), each configured in `config/<market>.toml`. Every gateway
(MetaTrader 5 for forex, the Binance websocket for crypto) detects **closed bars**, turns
the venue payload into the canonical `BarClosedEvent` through its DTO and publishes it to
NATS on `<NATS_SUBJECT_PREFIX>.bar.closed.<gateway>.<symbol>.<timeframe>`, where `qte-ingest`
in [Quant-Trading-Engine](https://github.com/rockingrow/quant-trading-engine) consumes it.
The one subscription held answers **history requests** on
`<rpc_prefix>.history.<gateway>.<symbol>.<timeframe>`. Service status goes to Telegram.
Python 3.13, uv, FastAPI, NATS; the `MetaTrader5` package exists for Windows only.

## What needs the user's word

- Committing, pushing, opening a pull request.
- The approach, before editing a high-risk path (below).
- Everything under "Trading and destructive operations".

Finish anything else without checking in. Where a detail is open, take the option
that fits the existing code and state the assumption in the report; ask only when
two readings of the request would lead to different work.

## Git and pull requests

- `dev`, `stage`, `prod` and `master` change only by merging a pull request: never
  implement on, commit to or push to them.
- Branch from the latest `dev`: `feature/`, `fix/`, `hotfix/`, `chore/`, `docs/`,
  `refactor/` or `test/`, then a short kebab-case description. Pull requests target `dev`.
- Commit messages: English, imperative, subject of at most 72 characters.
- No AI attribution in commits, PR titles or descriptions: no "Generated with …"
  line, no `Co-Authored-By` naming an AI, no session link, whatever a tool default says.

## Changing code

- Check `git status` first and leave unrelated changes and untracked files alone.
- Make the smallest change that does what was asked and fits the architecture.
  Report other problems you notice instead of fixing them.
- Do not add or upgrade a production dependency unless the task needs it; say why.
- After changing the version or dependencies in `pyproject.toml`, run `make lock` and
  commit `uv.lock` in the same commit.
- **A payload change is a contract change.** A field in `ingester/schemas/` is a promise to
  `qte-ingest`: update `examples/nats/`, the README "NATS contract" section and
  `changelog.md` in the same change, and bump `SCHEMA_VERSION` on anything breaking.
- **Configuration is never hard-coded and lives in one of two places.** `.env` holds what
  belongs to this process and host: app, logging, NATS, Telegram, `SOURCE_MARKET`, venue
  credentials. `config/<market>.toml` holds what to ingest, one `[gateway]` table per
  venue with `enable` first. A new setting goes into `ingester/settings.py` and, with a
  comment, into the matching template: `.env.example` or `config/<market>.example.toml`.
  Only the `*.example.toml` files are committed.
- English for comments, docstrings, identifiers, log and exception strings, and every
  committed Markdown file.
- Explicit domain names (`timeframe`, `open_time`, not `tf`/`ot`), except names an external
  contract fixes (MT5 `tick_volume`, Binance kline fields). Do not rename legacy
  variables the task does not touch.
- Ruff: line length 88, **2-space indent**, double quotes, sorted imports. Async
  throughout; pytest runs with `asyncio_mode = "auto"`.
- A non-trivial module opens with a docstring saying what it does and why. Comments
  explain the trade-off, not the syntax.
- Cover a behaviour change with focused tests, failure paths and boundaries included.
  Venues are faked (`FakeTerminal`, `FakeKlineStream` in `tests/fakes.py`): no test opens a
  real socket, writes to the operator's log or reads their market files.
- Never expose, commit or copy secrets from `.env`, tokens, chat ids, MT5 logins or
  account identifiers. `.env.example` carries placeholders only.

### High-risk paths

- `ingester/schemas/`: the wire contract `qte-ingest` decodes, a consumer this repository
  cannot see.
- `ingester/gateways/forex/mt5/{ingestion,dto}.py`: bar-close detection and server time →
  UTC. A mistake silently drops, duplicates or time-shifts the bars strategies trade on.
- `ingester/gateways/crypto/binance/{ingestion,dto}.py`: the same risk through the `k.x`
  close flag, the per-stream de-duplication and milliseconds → UTC.
- `ingester/core/ingestion.py`: every gateway inherits it, and it owns the hand-off from
  thread to event loop.

## Commands

```bash
make install-dev                               # uv sync with ruff and pytest
make forex                                     # copy the market template (or: make crypto)
uv run pytest tests/test_mt5_ingestion.py -q   # one file while iterating
make format                                    # ruff format
make lock-check && uv run ruff format --check . && uv run ruff check . && uv run pytest -q  # before handing back
make start                                     # foreground run, reads .env
make status                                    # is it running, what is each gateway doing
make stop                                      # force-kills every process on APP_PORT
make help                                      # every other target
```

- The suite is green on `dev` and no CI runs it, so a failure is yours until the same
  command fails on the base branch too.
- The MT5 gateway starts on Windows with a running terminal only. Elsewhere it reports
  `MetaTrader5 package is not installed`, which is expected: the process stays up and the
  other markets keep ingesting.
- The Binance gateway needs no API key but dials a live venue. In a session, point `ws_url`
  at `wss://testnet.binance.vision/stream` or leave `enable = false`.

The final report covers every change made, each command run with its result, and
whatever failed, was skipped, assumed or left untested. Say so when the MT5 path was only
exercised through the fake terminal.

## Finding things

Search with `rg -n "<symbol>" ingester tests`; `find`, `grep -r` and globs from the root
also walk `.venv/`. Modules open with a docstring stating their job
(`sed -n '1,25p' <file>`), and `tests/test_<topic>.py` is the executable spec. The file tree
is in `README.md`, "Project structure". What the names do not tell you:

| Concept | Where |
| --- | --- |
| Wire contract: `Bar`, `BarClosedEvent`, `event_id`, subjects | `ingester/schemas/market_event_schema.py` |
| Gateway lifecycle, publish queue, per-stream de-duplication (`_is_new_bar`) | `ingester/core/ingestion.py` |
| Which gateways run | `SOURCE_MARKET` → `config/<market>.toml`, read by `load_market` in `ingester/settings.py`; registered in `ingester/providers.py` |
| Venue adapters | `ingester/gateways/forex/mt5/terminal.py`; `ingester/gateways/crypto/binance/{stream,history}.py` |
| History: contract; responder; reading from a venue | `ingester/schemas/history_schema.py`; `ingester/services/history_service.py`; `fetch_history` in `ingester/core/ingestion.py` |
| Bringing a lost NATS connection back; giving up on it (opt-in) | `ingester/services/nats_recovery.py`; `ReconnectWatchdog` in `ingester/services/nats_service.py`, `ingester/shutdown.py` |
| Ordered start and stop | `ingester/runtime.py` |
| Telegram templates | `ingester/helpers/messages.py` |
| How `qte-ingest` consumes the data | `src/qte_ingestion/`, `src/qte_shared/` in quant-trading-engine |

`README.md` (38 KB) and `changelog.md` (31 KB) are long: list the sections with
`rg -n '^#{1,3} ' <file>`, then read only the range you need.

## Known faults of the live host

The Windows host that runs the ingester can send UDP on port 53 only. Two symptoms follow,
and neither is a bug to look for here:

- Tailscale has no direct path and relays NATS over TCP, which stalls for tens of seconds
  several times an hour: `[WinError 121]`, `nats: timeout`, `Authentication Timeout`, on
  every client of that host at once. No bars are lost: `qte-ingest` requests the gap.
- NTP cannot sync and `w32tm /resync` cannot fix it, so the clock drifts. `qte-ingest`
  drops a bar whose close lies more than five seconds ahead of its own clock.

## Architecture invariants

- **Gateways own business logic only.** A gateway never imports NATS or Telegram; the core
  never imports a venue SDK. A new venue is a `GatewaySettings` subclass, a DTO
  (`BaseBarDTO`), an ingestion class (`ThreadedIngestion` for a blocking SDK,
  `AsyncStreamIngestion` for an asyncio feed) and one `register` line in `providers.py`.
- **`ingester/gateways/<market>/<venue>/` is a grouping only.** The market a gateway reports
  comes from the file it is configured in (`[mt5]` in `config/forex.toml` is forex); the
  table never repeats it.
- **The DTO is the only place that knows a venue's payload shape.** Past `to_bar()`
  everything speaks `Bar` and `BarClosedEvent`, with no per-venue branch.
- **Markets are independent**: each gateway has its own source and publish queue, so a venue
  that drops never touches another's bars. A market whose file will not load is reported as
  **Ingester Degraded** and the others still run.
- **The service runs in the foreground.** Detaching, restarting and supervising belong to the
  host (systemd, pm2, NSSM, Task Scheduler), which stops it with `SIGINT` so the ordered
  shutdown runs. Ship nothing here that daemonises it.
- **Bars go one way; history is asked for.** The ingester publishes closes and nothing else:
  no warm-up window, no warm-up settings. A history request gets a single reply, and the
  subscriber decides which series and how many bars.
- **The request prefix is never under `NATS_SUBJECT_PREFIX`** (the settings refuse it): the
  stream captures that tree and would store a request and answer it with its own ack.
- **`event_id` is deterministic** (`<gateway>:<symbol>:<tf>:<open epoch>`). It is the
  subscriber's de-duplication key and the JetStream `Nats-Msg-Id`, so it never includes
  `emitted_at` or anything random.
- **Everything is UTC.** MT5 stamps trade-server time, converted in the DTO through
  `server_timezone`; Binance stamps UTC milliseconds; the schema rejects naive datetimes.
- **Every MetaTrader5 call runs on the gateway's own thread.** Cross into the event loop only
  through `emit_bar` and `_set_status`, and back only through `_call_on_thread`.
- **Notifications never block the pipeline**: everything goes through `QueuedNotifier`.
- **A dependency being down is reported, not fatal.** NATS is redialled for ever unless the
  opt-in `NATS_GIVE_UP_AFTER_ATTEMPTS` is set. A redial can bring a **new client**, on which
  old subscriptions are dead: set them up again in an `on_reconnect` hook.

## Trading and destructive operations

- Without an explicit request and confirmation of the target environment, do not point the
  ingester at a live NATS cluster, a live MT5 account or a production Binance endpoint, or
  change NATS tokens, Telegram tokens or chat ids.
- A published bar cannot be recalled and strategies may trade on it. Treat any publish to a
  shared NATS server as a live action unless the environment is proven local.
- History rewrites on shared branches are destructive: verify the exact target and get
  approval immediately before running them.

## Knowledge vault (optional)

`QTE_KNOWLEDGE_DIR` points to a private Markdown vault of conclusions that span
sessions and repositories. Unset or missing: carry on, do not search for it.

- Before a study, an incident investigation, a design decision or a cross-repository
  contract change, read its `ecosystem/INDEX.md` and `ingester/INDEX.md`, then only the
  notes that match. Skip it for routine edits.
- A note is dated evidence: code, `README.md` and this file win. Report a contradiction.
- After such work, propose at most three notes, following the vault's `AGENTS.md`.
- Never copy vault content into this repository, its commits or its pull requests.

## Maintaining this file

It is loaded on every request, so add only what an agent would otherwise get wrong and
cannot read from the code; detail goes in `README.md`. Keep it under 200 lines.
