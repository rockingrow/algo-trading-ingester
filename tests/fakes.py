"""Test doubles for the ingester's interfaces."""

from __future__ import annotations

import asyncio
import json
import threading
from fnmatch import fnmatchcase
from typing import Any

from ingester.schemas.enums import Timeframe
from ingester.schemas.market_event_schema import MarketEvent


class FakePublisher:
  def __init__(self) -> None:
    self.events: list[MarketEvent] = []
    self.is_connected = True
    self.subject_filter = "TEST.>"
    #: Raised instead of publishing while set, for the failure paths.
    self.fail_with: Exception | None = None
    #: How many of the next attempts :attr:`fail_with` applies to, so a test
    #: can let a retry through without racing the dispatcher. ``None`` leaves
    #: it applying to every attempt.
    self.fail_times: int | None = None
    #: Returned by :meth:`publish` — ``False`` is a broker that acknowledged
    #: the write and stored nothing, having seen this ``event_id`` already.
    #: ``None`` models a publisher written against the signature before the
    #: contract reported this, which the dispatcher must not read as a
    #: duplicate.
    self.stored: bool | None = True
    #: Every attempt, failures included: what a retry is counted by.
    self.attempts: list[MarketEvent] = []

  async def publish(self, event: MarketEvent) -> bool | None:
    self.attempts.append(event)
    if self.fail_with is not None and (self.fail_times is None or self.fail_times > 0):
      if self.fail_times is not None:
        self.fail_times -= 1
      raise self.fail_with
    self.events.append(event)
    return self.stored


class FakeNotifier:
  def __init__(self) -> None:
    self.messages: list[str] = []
    self.started = False
    self.stopped = False

  async def send_message(self, message_text: str) -> None:
    self.messages.append(message_text)

  async def start(self) -> None:
    self.started = True

  async def stop(self) -> None:
    self.stopped = True


class FakeConnection:
  def __init__(self, fail: bool = False) -> None:
    self.fail = fail
    self.connected = False
    self.closed = False

  async def connect(self) -> None:
    if self.fail:
      raise ConnectionError("nats down")
    self.connected = True

  async def close(self) -> None:
    self.closed = True


def kline(
  open_time_ms: int,
  *,
  symbol: str = "BTCUSDT",
  interval: str = "1m",
  price: float = 100.0,
  closed: bool = True,
  combined: bool = True,
) -> dict[str, Any]:
  """A Binance combined-stream frame carrying one kline update.

  Prices are strings, as Binance sends them. ``combined=False`` gives the bare
  event, the shape a single ``<symbol>@kline_<interval>`` stream delivers.
  """
  candle = {
    "t": open_time_ms,
    # Binance's close time is one millisecond before the next bar opens.
    "T": open_time_ms + 59_999,
    "s": symbol,
    "i": interval,
    "o": f"{price}",
    "c": f"{price + 0.5}",
    "h": f"{price + 1}",
    "l": f"{price - 1}",
    "v": "1.5",
    "q": "150.0",
    "n": 42,
    "x": closed,
  }
  event = {"e": "kline", "E": open_time_ms + 60_000, "s": symbol, "k": candle}
  if not combined:
    return event
  return {"stream": f"{symbol.lower()}@kline_{interval}", "data": event}


def rest_kline(
  open_time_ms: int, *, price: float = 100.0, interval_ms: int = 60_000
) -> list:
  """One row of Binance's REST klines response — positional, prices as strings.

  ``close_time`` is the bar's last millisecond, as Binance reports it.
  """
  return [
    open_time_ms,
    f"{price}",
    f"{price + 1}",
    f"{price - 1}",
    f"{price + 0.5}",
    "1.5",
    open_time_ms + interval_ms - 1,
    "150.0",
    42,
    "0",
    "0",
    "0",
  ]


class FakeKlineHistory:
  """Scriptable stand-in for Binance's REST klines endpoint.

  Rows are scripted per ``(symbol, interval)``; an unscripted stream answers
  with none, and :attr:`error` is raised instead of answering at all.
  """

  def __init__(self, rows: dict[tuple[str, str], list] | None = None) -> None:
    self.rows: dict[tuple[str, str], list] = dict(rows or {})
    self.calls: list[tuple[str, str, int]] = []
    #: The ``end_time_ms`` of each call, in the same order as :attr:`calls`.
    self.end_times: list[int | None] = []
    #: Raised by every :meth:`klines` call while it is set.
    self.error: Exception | None = None

  def set_rows(self, symbol: str, interval: str, rows: list) -> None:
    self.rows[(symbol, interval)] = list(rows)

  async def klines(
    self, *, symbol: str, interval: str, limit: int, end_time_ms: int | None = None
  ) -> list:
    self.calls.append((symbol, interval, limit))
    self.end_times.append(end_time_ms)
    if self.error is not None:
      raise self.error
    rows = list(self.rows.get((symbol, interval), []))
    if end_time_ms is not None:
      rows = [row for row in rows if row[0] <= end_time_ms]
    return rows[-limit:]


class FakeKlineStream:
  """Scriptable stand-in for a Binance websocket.

  Frames are queued up front or pushed while the ingestion runs; a queued
  ``Exception`` is raised out of :meth:`receive`, which is how a test drops the
  socket. An exhausted queue simply blocks, like a quiet connection.
  """

  def __init__(self, frames: list[Any] | None = None) -> None:
    self.queue: asyncio.Queue[Any] = asyncio.Queue()
    for frame in frames or []:
      self.queue.put_nowait(frame)
    self.opened: list[tuple[str, list[str]]] = []
    self.close_calls = 0
    #: Raised by the next :meth:`open` call, then cleared.
    self.open_error: Exception | None = None

  def push(self, frame: Any) -> None:
    self.queue.put_nowait(frame)

  async def open(self, url: str, streams: Any) -> None:
    self.opened.append((url, list(streams)))
    if self.open_error is not None:
      error, self.open_error = self.open_error, None
      raise error

  async def receive(self) -> Any:
    frame = await self.queue.get()
    if isinstance(frame, Exception):
      raise frame
    return frame

  async def close(self) -> None:
    self.close_calls += 1


def rate(time: int, price: float = 1.0) -> dict[str, Any]:
  """An MT5-shaped rate record."""
  return {
    "time": time,
    "open": price,
    "high": price + 0.5,
    "low": price - 0.5,
    "close": price + 0.25,
    "tick_volume": 42,
    "spread": 12,
    "real_volume": 0,
  }


class FakeTerminal:
  """Scriptable stand-in for MetaTrader5; thread-safe for the watcher thread."""

  def __init__(self) -> None:
    self._lock = threading.Lock()
    self.rates: dict[tuple[str, Timeframe], list[dict[str, Any]]] = {}
    #: Broker catalogue for symbol resolution. ``None`` = derive it from the
    #: scripted rates, so a test that does not care about affixes sees the
    #: symbol it configured.
    self.catalogue: list[str] | None = None
    self.connected = True
    self.initialize_ok = True
    self.initialize_calls = 0
    self.shutdown_calls = 0
    #: ``(thread name, count)`` per rates read — which thread touched the
    #: terminal, and how many bars it asked for.
    self.reads: list[tuple[str, int]] = []

  def set_rates(self, symbol: str, timeframe: Timeframe, records: list[dict]) -> None:
    with self._lock:
      self.rates[(symbol, timeframe)] = list(records)

  def initialize(self, **_: Any) -> bool:
    self.initialize_calls += 1
    return self.initialize_ok

  def shutdown(self) -> None:
    self.shutdown_calls += 1

  def last_error(self) -> tuple[int, str]:
    return (-1, "fake error")

  def is_connected(self) -> bool:
    return self.connected

  def server_name(self) -> str | None:
    return "Fake-Server"

  def symbol_names(self, pattern: str) -> list[str]:
    with self._lock:
      names = (
        list(self.catalogue)
        if self.catalogue is not None
        else sorted({symbol for symbol, _ in self.rates})
      )
    return [name for name in names if fnmatchcase(name, pattern)]

  def symbol_select(self, symbol: str, enable: bool = True) -> bool:
    return True

  def copy_rates_from_pos(
    self, symbol: str, timeframe: Timeframe, start_pos: int, count: int
  ) -> list[dict[str, Any]] | None:
    with self._lock:
      self.reads.append((threading.current_thread().name, count))
      records = self.rates.get((symbol, timeframe))
      if records is None:
        return None
      # MT5 returns oldest → newest; position 0 (the forming bar) is excluded
      # by the caller asking from start_pos=1, so the fake just returns tail.
      return records[-count:]


async def wait_for(predicate, timeout: float = 3.0, interval: float = 0.01) -> None:
  loop = asyncio.get_running_loop()
  deadline = loop.time() + timeout
  while not predicate():
    if loop.time() > deadline:
      raise AssertionError("condition not met in time")
    await asyncio.sleep(interval)


class FakeNatsServer:
  """A NATS server in memory, for nats-py's real client to connect to.

  :meth:`open_connection` stands in for ``asyncio.open_connection``, so the
  client's own parser, reconnect loop and callbacks run and no socket is
  opened. The switches below take effect on the next connection.
  """

  def __init__(self) -> None:
    self.connections: list[FakeNatsConnection] = []
    #: Refuse the dial itself, as a server that is not running does.
    self.down = False
    #: Accept the dial and never say a word.
    self.silent = False
    #: ``-ERR`` that answers the login, e.g. a password that was revoked.
    self.refuse_login: str | None = None
    #: ``-ERR`` sent right after a login that was accepted.
    self.kick: str | None = None
    #: Streams held, and whether a client may create one.
    self.streams: set[str] = set()
    self.may_create_stream = True

  async def open_connection(self, host=None, port=None, **_: Any):
    if self.down:
      raise ConnectionRefusedError("connection refused")
    connection = FakeNatsConnection(self)
    self.connections.append(connection)
    return connection.reader, connection

  @property
  def current(self) -> FakeNatsConnection:
    return self.connections[-1]


class FakeNatsConnection:
  """One client's connection. Doubles as the ``StreamWriter`` it writes to."""

  def __init__(self, server: FakeNatsServer) -> None:
    self._server = server
    self._unread = b""
    self._logged_in = False
    self.reader = asyncio.StreamReader()
    #: Set once the *client* closed its end; what a leaked client never does.
    self.closed_by_client = False
    self.subscriptions: dict[str, str] = {}
    self.published: list[tuple[str, bytes]] = []
    if not server.silent:
      self._send(
        b'INFO {"server_id":"fake","version":"2.10.0","proto":1,'
        b'"max_payload":1048576,"headers":true}\r\n'
      )

  # ── What the test makes the server do ─────────────────────────────

  def error(self, text: str) -> None:
    """Send ``-ERR`` and hang up, as nats-server does."""
    self._send(f"-ERR '{text}'\r\n".encode())
    self.drop()

  def drop(self) -> None:
    if not self.reader.at_eof():
      self.reader.feed_eof()

  def request(self, subject: str, data: bytes = b"{}") -> bool:
    """Deliver a request; ``False`` when nobody is subscribed to *subject*."""
    return self._deliver(subject, "_INBOX.test", data)

  # ── The StreamWriter the client holds ─────────────────────────────

  def write(self, data: bytes) -> None:
    self._unread += data
    if self._server.silent:
      return
    while b"\r\n" in self._unread:
      line, rest = self._unread.split(b"\r\n", 1)
      verb, *args = line.decode().split(" ")
      if verb in ("PUB", "HPUB"):
        size = int(args[-1])
        if len(rest) < size + 2:
          return
        body, rest = rest[:size], rest[size + 2 :]
        headers = int(args[-2]) if verb == "HPUB" else 0
        reply = args[1] if len(args) == (4 if verb == "HPUB" else 3) else ""
        self._unread = rest
        self._on_publish(args[0], reply, body[headers:])
        continue
      self._unread = rest
      if verb == "PING":
        self._on_ping()
      elif verb == "SUB":
        self.subscriptions[args[-1]] = args[0]
      elif verb == "UNSUB":
        self.subscriptions.pop(args[0], None)

  def writelines(self, lines: list[bytes]) -> None:
    self.write(b"".join(lines))

  async def drain(self) -> None:
    return None

  def close(self) -> None:
    self.closed_by_client = True
    self.drop()

  async def wait_closed(self) -> None:
    return None

  # ── The protocol ──────────────────────────────────────────────────

  def _send(self, data: bytes) -> None:
    if not self.reader.at_eof() and not self.closed_by_client:
      self.reader.feed_data(data)

  def _on_ping(self) -> None:
    first, self._logged_in = not self._logged_in, True
    if first and self._server.refuse_login is not None:
      self.error(self._server.refuse_login)
      return
    self._send(b"PONG\r\n")
    if first and self._server.kick is not None:
      asyncio.get_running_loop().call_later(0.005, self.error, self._server.kick)

  def _deliver(self, subject: str, reply: str, data: bytes) -> bool:
    for sid, pattern in self.subscriptions.items():
      if fnmatchcase(subject, pattern.replace(">", "*")):
        head = " ".join(filter(None, ("MSG", subject, sid, reply, str(len(data)))))
        self._send(head.encode() + b"\r\n" + data + b"\r\n")
        return True
    return False

  def _on_publish(self, subject: str, reply: str, data: bytes) -> None:
    if not subject.startswith("$JS.API."):
      self.published.append((subject, data))
      return
    *_, verb, name = subject.split(".")
    if verb == "CREATE":
      if not self._server.may_create_stream:
        self._send(
          f"-ERR 'Permissions Violation for Publish to {subject}'\r\n".encode()
        )
        return
      self._server.streams.add(name)
    if name in self._server.streams:
      state = {"messages": 0, "bytes": 0, "first_seq": 0, "last_seq": 0}
      answer = {
        "config": {"name": name, "subjects": [f"{name}.>"]},
        "state": {**state, "consumer_count": 0},
        "created": "2026-01-01T00:00:00Z",
      }
    else:
      answer = {"error": {"code": 404, "err_code": 10059, "description": "not found"}}
    self._deliver(reply, "", json.dumps(answer).encode())
