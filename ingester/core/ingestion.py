"""
ingester/core/ingestion.py — The reusable ingestion core.

Every gateway shares the same pipeline; only the part that talks to the venue
differs. The core owns the shared part, the gateway supplies the rest
(Template Method):

::

  venue ──▶ gateway business logic ──▶ DTO.to_bar() ──▶ emit_bar()
                                                          │  (thread-safe)
                                                          ▼
                              asyncio.Queue ──▶ dispatcher ──▶ EventPublisher
                                                               (NATS, one way)

* :class:`BaseIngestion` — lifecycle, the thread-safe hand-off queue, the
  dispatcher that publishes canonical events, status tracking and operator
  notifications. Subclasses implement ``_start_source`` / ``_stop_source``.
  It also keeps the per-stream record of the newest bar already emitted, so
  every gateway de-duplicates the same way, and declares
  :meth:`~BaseIngestion.fetch_history` — the one thing a gateway is *asked*
  rather than left to push.
* :class:`AsyncStreamIngestion` — for venues that push frames over an asyncio
  connection (the Binance websocket). Runs one task with a connect → receive →
  reconnect loop. Subclasses implement ``connect``, ``receive``, ``handle`` and
  ``disconnect``.
* :class:`ThreadedIngestion` — for venues whose SDK is blocking (MetaTrader 5).
  Runs one dedicated thread with a connect → poll → reconnect loop. Subclasses
  implement only ``connect``, ``poll`` and ``disconnect``. The same thread
  serves calls handed to it from the event loop, so a history read never
  touches a thread-affine SDK from the wrong thread.

The core depends on the :class:`EventPublisher` and :class:`Notifier`
abstractions, never on NATS or Telegram directly.
"""

from __future__ import annotations

import asyncio
import concurrent.futures
import queue
import threading
import time
from abc import ABC, abstractmethod
from collections.abc import Callable
from contextlib import suppress
from datetime import datetime
from typing import Any, ClassVar

from ingester.core.errors import (
  GatewayConnectionError,
  HistoryUnavailableError,
  UnknownSymbolError,
)
from ingester.helpers import messages
from ingester.interfaces.notifier_protocol import Notifier
from ingester.interfaces.publisher_protocol import EventPublisher
from ingester.logger import get_logger
from ingester.schemas.enums import GatewayEnum, GatewayStatusEnum, Timeframe
from ingester.schemas.market_event_schema import (
  Bar,
  BarClosedEvent,
  EventSource,
  MarketEvent,
  utcnow,
)
from ingester.settings import GatewaySettings

log = get_logger(__name__)

#: One stream of bars: a configured symbol on one timeframe.
StreamKey = tuple[str, Timeframe]

#: Statuses in which the source is live and ``start`` must not run again.
_ACTIVE = frozenset(
  {
    GatewayStatusEnum.STARTING,
    GatewayStatusEnum.RUNNING,
    GatewayStatusEnum.DISCONNECTED,
  }
)


class BaseIngestion(ABC):
  """Shared lifecycle + publish pipeline for one gateway.

  Thread-safety contract: :meth:`emit_bar` and :meth:`_set_status` may be
  called from any thread; everything else runs on the event loop.
  """

  #: Set by each concrete gateway.
  gateway: ClassVar[GatewayEnum]

  def __init__(
    self,
    *,
    config: GatewaySettings,
    publisher: EventPublisher,
    notifier: Notifier,
    instance_id: str,
    drain_timeout: float = 5.0,
    publish_attempts: int = 3,
    publish_retry_delay: float = 1.0,
  ) -> None:
    self._config = config
    self._publisher = publisher
    self._notifier = notifier
    self._instance_id = instance_id
    self._drain_timeout = drain_timeout
    self._publish_attempts = max(1, publish_attempts)
    self._publish_retry_delay = publish_retry_delay
    self._source = EventSource(
      gateway=self.gateway, market=config.MARKET, ingester_id=instance_id
    )
    self._status = GatewayStatusEnum.IDLE
    self._status_detail: str | None = None
    self._loop: asyncio.AbstractEventLoop | None = None
    self._queue: asyncio.Queue[MarketEvent] | None = None
    self._dispatcher: asyncio.Task[None] | None = None
    #: Set while shutdown is draining the queue. The waits between publish
    #: attempts end on it: ``drain_timeout`` is the budget for every bar still
    #: queued, and one bar's retry waits would otherwise spend all of it.
    self._draining = asyncio.Event()
    self._background: set[asyncio.Task[Any]] = set()
    # Stats, surfaced by ``snapshot`` for the /status endpoint.
    self._published = 0
    self._failed = 0
    #: Events the broker acknowledged and stored nothing for, because it had
    #: this ``event_id`` already. Counted apart from ``published``: no
    #: subscriber is handed one, so it must not read as a bar delivered.
    self._duplicates = 0
    self._last_published_at: datetime | None = None
    self._last_error: str | None = None
    #: Error class of the last failed publish, so a run of identical failures
    #: is reported once instead of once per bar. See ``_report_publish_error``.
    self._last_error_type: str | None = None
    self._last_bar: dict[str, str] = {}
    #: History requests answered and refused, for the /status endpoint.
    self._history_served = 0
    self._history_refused = 0
    #: Open time of the newest bar already emitted, per stream, in the venue's
    #: own integer clock (MT5: server-clock seconds, Binance: milliseconds).
    #: Kept across reconnects, so a replayed or re-read bar is recognised.
    self._open_marks: dict[StreamKey, int] = {}

  # ── Public API ────────────────────────────────────────────────────

  @property
  def symbols(self) -> list[str]:
    return list(self._config.SYMBOLS)

  @property
  def timeframes(self) -> list[Timeframe]:
    return list(self._config.TIMEFRAMES)

  @property
  def status(self) -> GatewayStatusEnum:
    return self._status

  async def start(self) -> None:
    """Start the dispatcher, then the gateway's source."""
    if self._status in _ACTIVE:
      return
    if not self.symbols or not self.timeframes:
      raise ValueError(
        f"{self.gateway.value}: at least one symbol and one timeframe must be "
        f"configured (got symbols={self.symbols}, timeframes={self.timeframes})"
      )

    self._loop = asyncio.get_running_loop()
    self._queue = asyncio.Queue()
    self._draining.clear()
    self._dispatcher = asyncio.create_task(
      self._dispatch_loop(), name=f"{self.gateway.value}-dispatcher"
    )
    self._set_status(GatewayStatusEnum.STARTING)
    log.info(
      "%s ingestion starting: symbols=%s timeframes=%s",
      self.gateway.value,
      ",".join(self.symbols),
      ",".join(tf.value for tf in self.timeframes),
    )
    try:
      await self._start_source()
    except Exception as exc:
      self._set_status(GatewayStatusEnum.FAILED, str(exc))
      await self._stop_dispatcher()
      raise

  async def stop(self) -> None:
    """Stop the source, publish whatever it already emitted, then report."""
    if self._status not in _ACTIVE:
      return
    try:
      await self._stop_source()
    finally:
      await self._stop_dispatcher()
      self._set_status(GatewayStatusEnum.STOPPED)
      await self._flush_background()

  def snapshot(self) -> dict[str, Any]:
    return {
      "gateway": self.gateway.value,
      "status": self._status.value,
      "status_detail": self._status_detail,
      "market": self._source.market.value,
      "venue": self._source.venue,
      "symbols": self.symbols,
      "timeframes": [tf.value for tf in self.timeframes],
      "published": self._published,
      "failed": self._failed,
      "duplicates": self._duplicates,
      "last_published_at": (
        self._last_published_at.isoformat() if self._last_published_at else None
      ),
      "last_error": self._last_error,
      "last_bar_open_time": dict(self._last_bar),
      "history_served": self._history_served,
      "history_refused": self._history_refused,
    }

  @property
  def source(self) -> EventSource:
    """Where this gateway's data comes from, as stamped on what it sends."""
    return self._source

  async def fetch_history(
    self, symbol: str, timeframe: Timeframe, count: int
  ) -> tuple[str, list[Bar]]:
    """The newest *count* closed bars of one series, oldest first.

    Returns the symbol as the market file spells it alongside the bars, so a
    request that named it in another case is answered with the same name a
    ``bar.closed`` event carries. Runs on the event loop; a gateway whose SDK
    is thread-affine hands the read to its own thread.

    Raises :class:`UnknownSymbolError` for a symbol this gateway is not
    configured for, and :class:`HistoryUnavailableError` when the venue cannot
    be read right now.
    """
    configured = self._configured_name(symbol)
    try:
      bars = await self._read_history(configured, timeframe, count)
    except BaseException:
      self._history_refused += 1
      raise
    self._history_served += 1
    return configured, bars

  def _configured_name(self, symbol: str) -> str:
    """*symbol* as the market file writes it, matched without regard to case."""
    wanted = symbol.strip().upper()
    for configured in self._config.SYMBOLS:
      if configured.upper() == wanted:
        return configured
    self._history_refused += 1
    raise UnknownSymbolError(
      f"{self.gateway.value} is not configured for {symbol!r} "
      f"(configured: {', '.join(self._config.SYMBOLS) or 'none'})"
    )

  # ── For subclasses ────────────────────────────────────────────────

  @abstractmethod
  async def _start_source(self) -> None:
    """Begin producing data (open a socket, start a thread …). Non-blocking."""

  @abstractmethod
  async def _stop_source(self) -> None:
    """Stop producing data. After it returns, no more ``emit_*`` calls happen."""

  async def _read_history(
    self, symbol: str, timeframe: Timeframe, count: int
  ) -> list[Bar]:
    """Read *count* closed bars of a configured *symbol* from the venue.

    Not abstract: a gateway with nothing to read history from keeps this, and
    its requests are answered ``unavailable`` rather than left to time out.
    """
    raise HistoryUnavailableError(f"{self.gateway.value} serves no history")

  def _set_venue(self, venue: str | None) -> None:
    """Record the venue-side origin (e.g. the MT5 trade server) on events."""
    if venue and venue != self._source.venue:
      self._source = self._source.model_copy(update={"venue": venue})

  def _open_mark(self, symbol: str, timeframe: Timeframe) -> int | None:
    """Open time of the newest bar remembered for a stream, ``None`` before the
    first one."""
    return self._open_marks.get((symbol, timeframe))

  def _is_new_bar(self, symbol: str, timeframe: Timeframe, open_mark: int) -> bool:
    """Whether a bar opening at *open_mark* is later than every bar this
    stream has already emitted.

    Together with :meth:`_remember_bar` this is the one de-duplication rule
    every gateway shares. Both are called from the gateway's own source — its
    thread or its task — never from two places at once.
    """
    last = self._open_marks.get((symbol, timeframe))
    return last is None or open_mark > last

  def _remember_bar(self, symbol: str, timeframe: Timeframe, open_mark: int) -> None:
    """Record *open_mark* as the newest bar handled for a stream."""
    self._open_marks[(symbol, timeframe)] = open_mark

  def emit_bar(self, symbol: str, timeframe: Timeframe, bar: Bar) -> None:
    """Hand one closed bar to the publish pipeline. Safe from any thread."""
    event = BarClosedEvent.create(
      source=self._source, symbol=symbol, timeframe=timeframe, bar=bar
    )
    self._last_bar[f"{symbol}:{timeframe.value}"] = bar.open_time.isoformat()
    self._call_in_loop(self._enqueue, event)

  def _set_status(self, status: GatewayStatusEnum, detail: str | None = None) -> None:
    """Record a status change and notify operators. Safe from any thread."""
    self._call_in_loop(self._apply_status, status, detail)

  # ── Internals ─────────────────────────────────────────────────────

  def _call_in_loop(self, callback: Any, *args: Any) -> None:
    loop = self._loop
    if loop is None or loop.is_closed():
      log.warning("%s: event loop gone, dropping %s", self.gateway.value, callback)
      return
    try:
      running = asyncio.get_running_loop()
    except RuntimeError:
      running = None
    if running is loop:
      callback(*args)
    else:
      loop.call_soon_threadsafe(callback, *args)

  def _enqueue(self, event: MarketEvent) -> None:
    if self._queue is None:
      log.warning("%s: not started, dropping %s", self.gateway.value, event.event_id)
      return
    self._queue.put_nowait(event)

  def _apply_status(self, status: GatewayStatusEnum, detail: str | None) -> None:
    if status == self._status:
      return
    previous, self._status, self._status_detail = self._status, status, detail
    log.info(
      "%s status %s → %s%s",
      self.gateway.value,
      previous.value,
      status.value,
      f" ({detail})" if detail else "",
    )
    text = messages.gateway_status(
      gateway=self.gateway,
      instance_id=self._instance_id,
      status=status,
      detail=detail,
    )
    task = asyncio.create_task(self._notifier.send_message(text))
    self._background.add(task)
    task.add_done_callback(self._background.discard)

  async def _dispatch_loop(self) -> None:
    # One event at a time, in the order the gateway emitted it: a subscriber
    # reads a series forward-only, so a bar overtaken by a newer one is a bar
    # it drops as stale.
    assert self._queue is not None
    while True:
      event = await self._queue.get()
      try:
        stored = await self._publish(event)
        # ``is False`` on purpose. A publisher written against the older
        # signature returns None, which means "sent, nothing to report" and
        # not "the broker already had it": counted as a duplicate, every bar
        # it delivers would read as one never delivered.
        if stored is False:
          self._duplicates += 1
          log.debug("Duplicate %s: the broker already had it", event.event_id)
        else:
          self._published += 1
          # Stamped for a bar a subscriber is handed, not for one the broker
          # dropped — the same mis-reading that keeps duplicates out of
          # ``published``, and an operator reads this line to tell a quiet
          # venue from a pipeline that stopped delivering.
          self._last_published_at = utcnow()
          log.debug("Published %s", event.event_id)
        # A publish that worked ends the run, so the next failure is reported
        # at ERROR even when it is the same kind as the last one.
        self._last_error_type = None
      except asyncio.CancelledError:
        raise
      except Exception as exc:
        self._failed += 1
        self._last_error = f"{type(exc).__name__}: {exc}"
        self._report_publish_error(event, exc)
      finally:
        self._queue.task_done()

  async def _publish(self, event: MarketEvent) -> bool:
    """Publish *event*, retrying a failure a bounded number of times.

    A failed publish is the one thing in this pipeline worth retrying. The
    bar is already closed and gone from the venue's push: drop it here and it
    is missing until a subscriber notices the gap and asks for history.
    Retrying costs nothing in correctness because ``event_id`` is
    deterministic — it is the subscriber's de-duplication key and JetStream's
    ``Nats-Msg-Id``, so a bar that did land after all is dropped on the other
    side rather than traded twice.

    Bounded, because the queue feeding this is not: a NATS that stays
    unreachable is the connection's business, not this loop's. Returns whether
    the broker stored the event — ``False`` for one it already had.

    **What de-duplicates depends on the deployment.** With JetStream enabled
    the broker drops a repeat by ``Nats-Msg-Id`` and it is reported here as a
    duplicate. With ``NATS_JETSTREAM_ENABLED=false`` — the default — nothing
    does, so a retry after an *ambiguous* failure (the publish reached the
    server and the acknowledgement did not) delivers the bar twice. That is
    the contract being used as written rather than a hole in it: ``event_id``
    is deterministic precisely so the subscriber can drop a repeat, and
    ``qte-ingest`` does. A subscriber that cannot wants
    ``NATS_PUBLISH_RETRIES=0`` and the at-most-once pipeline that comes with
    it.

    Shutdown skips the waits between attempts — see ``_draining``.
    """
    for attempt in range(1, self._publish_attempts + 1):
      try:
        return await self._publisher.publish(event)
      except asyncio.CancelledError:
        raise
      except Exception as exc:
        if attempt == self._publish_attempts:
          raise
        log.warning(
          "Publishing %s failed (%s: %s), attempt %d of %d; retrying in %.1fs",
          event.event_id,
          type(exc).__name__,
          exc,
          attempt,
          self._publish_attempts,
          self._publish_retry_delay,
        )
        if self._publish_retry_delay:
          # Interruptible on purpose. A wait already running when shutdown
          # begins would spend the drain budget on one bar's retry; ending it
          # there leaves the remaining attempts back to back and the queue
          # moving. A NATS that is really gone is the connection's business.
          with suppress(TimeoutError):
            await asyncio.wait_for(
              self._draining.wait(), timeout=self._publish_retry_delay
            )
    raise AssertionError("unreachable: the loop returns or raises")

  def _report_publish_error(self, event: MarketEvent, exc: Exception) -> None:
    """Log a failed publish: ERROR the first time, WARNING while it repeats.

    An unreachable NATS fails *every* bar, and the ERROR mirror forwards each
    one to Telegram. The first failure of a kind is what an operator needs;
    the ones that follow are the same outage seen again, already counted in
    ``failed`` on ``/status`` and already announced as *Ingester Degraded* —
    and an outage that lasts is reported by the connection itself. The
    level drops back to ERROR as soon as the failure changes, or after a
    successful publish has cleared the run.
    """
    error_type = type(exc).__name__
    repeated = error_type == self._last_error_type
    self._last_error_type = error_type
    if repeated:
      log.warning(
        "Failed to publish %s: %s (same failure as the previous bar)",
        event.event_id,
        exc,
      )
      return
    log.error("Failed to publish %s: %s", event.event_id, exc)

  async def _stop_dispatcher(self) -> None:
    """Give queued events a bounded chance to publish, then cancel."""
    self._draining.set()
    # Let hand-offs a stopped thread scheduled via call_soon_threadsafe land in
    # the queue first — ``join`` returns at once on an empty queue.
    await asyncio.sleep(0)
    if self._queue is not None and self._dispatcher is not None:
      try:
        await asyncio.wait_for(self._queue.join(), timeout=self._drain_timeout)
      except TimeoutError:
        log.warning(
          "%s: %d event(s) not published before shutdown",
          self.gateway.value,
          self._queue.qsize(),
        )
    if self._dispatcher is not None:
      self._dispatcher.cancel()
      try:
        await self._dispatcher
      except asyncio.CancelledError:
        pass
      self._dispatcher = None

  async def _flush_background(self) -> None:
    if self._background:
      await asyncio.gather(*self._background, return_exceptions=True)


class AsyncStreamIngestion(BaseIngestion):
  """Runs an asyncio-native venue feed on one task.

  The task owns the whole venue session: ``connect``, every ``receive`` and
  ``disconnect`` are awaited on it, and it dials again every
  ``reconnect_interval`` seconds after the session drops. Subclasses implement
  the four hooks and call :meth:`emit_bar` from ``handle``.
  """

  def __init__(self, *, reconnect_interval: float, **kwargs: Any) -> None:
    super().__init__(**kwargs)
    self._reconnect_interval = reconnect_interval
    self._task: asyncio.Task[None] | None = None

  # ── Hooks: the gateway's business logic ───────────────────────────

  @abstractmethod
  async def connect(self) -> None:
    """Open the venue session. Raise ``GatewayConnectionError`` on failure."""

  @abstractmethod
  async def receive(self) -> Any:
    """Next frame from the venue.

    Raise ``GatewayConnectionError`` when the session is gone or went quiet.
    """

  @abstractmethod
  def handle(self, frame: Any) -> None:
    """``emit_bar`` the closed bar a frame carries, if it carries one.

    Raise ``GatewayConnectionError`` when the frame says the session itself is
    broken; any other exception rejects this frame only.
    """

  @abstractmethod
  async def disconnect(self) -> None:
    """Close the venue session. Must be safe to call when not connected."""

  # ── BaseIngestion ─────────────────────────────────────────────────

  async def _start_source(self) -> None:
    self._task = asyncio.create_task(
      self._run(), name=f"{self.gateway.value}-ingestion"
    )

  async def _stop_source(self) -> None:
    task, self._task = self._task, None
    if task is not None:
      task.cancel()
      try:
        await task
      except asyncio.CancelledError:
        pass
    # Closed here rather than in the task: a session closed while the task is
    # being cancelled can have its own close cancelled out from under it.
    await self.disconnect()

  # ── Task body: connect → consume → reconnect ──────────────────────

  async def _run(self) -> None:
    while True:
      try:
        await self.connect()
      except asyncio.CancelledError:
        raise
      except Exception as exc:
        log.warning("%s connect failed: %s", self.gateway.value, exc)
        self._set_status(GatewayStatusEnum.DISCONNECTED, str(exc))
        await self.disconnect()
        await asyncio.sleep(self._reconnect_interval)
        continue

      try:
        await self._consume()
      except asyncio.CancelledError:
        raise
      except GatewayConnectionError as exc:
        log.warning("%s connection lost: %s", self.gateway.value, exc)
        self._set_status(GatewayStatusEnum.DISCONNECTED, str(exc))
      except Exception as exc:
        # A bug in the read loop must not end the feed; reconnect and carry on.
        log.exception("%s stream failed", self.gateway.value)
        self._set_status(GatewayStatusEnum.DISCONNECTED, f"{type(exc).__name__}: {exc}")
      await self.disconnect()
      await asyncio.sleep(self._reconnect_interval)

  async def _consume(self) -> None:
    """Read frames until the session drops.

    The gateway counts as RUNNING on the first frame, not on the handshake: a
    session the venue accepts and drops at once — a rate limit, say — would
    otherwise flap RUNNING → DISCONNECTED on every reconnect and fill the
    status chat with it.
    """
    live = False
    while True:
      frame = await self.receive()
      if not live:
        live = True
        self._set_status(GatewayStatusEnum.RUNNING)
      try:
        self.handle(frame)
      except (asyncio.CancelledError, GatewayConnectionError):
        # The venue rejecting the session is the connection's problem, not
        # this frame's — it belongs to the reconnect loop.
        raise
      except Exception:
        # One malformed frame must not cost the connection; the next one is
        # read as usual.
        log.exception("%s frame rejected: %s", self.gateway.value, frame)


class ThreadedIngestion(BaseIngestion):
  """Runs a blocking venue SDK on one dedicated thread.

  The thread owns the whole venue session — ``connect``, every ``poll`` and
  ``disconnect`` run on it — which matters for SDKs such as MetaTrader5 that
  keep global, thread-affine state. Subclasses implement the three hooks and
  call :meth:`emit_bar` from ``poll``.
  """

  def __init__(
    self,
    *,
    poll_interval: float,
    reconnect_interval: float,
    join_timeout: float = 10.0,
    **kwargs: Any,
  ) -> None:
    super().__init__(**kwargs)
    self._poll_interval = poll_interval
    self._reconnect_interval = reconnect_interval
    self._join_timeout = join_timeout
    self._stop_event = threading.Event()
    self._thread: threading.Thread | None = None
    #: Calls handed over from the event loop, each with the future its result
    #: goes back on. Served between polls, on the gateway thread.
    self._calls: queue.SimpleQueue[
      tuple[Callable[[], Any], concurrent.futures.Future[Any]]
    ] = queue.SimpleQueue()
    #: Ends the wait between polls early: a call is queued, or a stop was asked.
    self._wake = threading.Event()

  # ── Hooks: the gateway's business logic ───────────────────────────

  @abstractmethod
  def connect(self) -> None:
    """Open the venue session. Raise ``GatewayConnectionError`` on failure."""

  @abstractmethod
  def poll(self) -> None:
    """Check for new closed bars and ``emit_bar`` each one.

    Raise ``GatewayConnectionError`` when the session is gone.
    """

  @abstractmethod
  def disconnect(self) -> None:
    """Close the venue session. Must be safe to call when not connected."""

  # ── BaseIngestion ─────────────────────────────────────────────────

  async def _start_source(self) -> None:
    if self._thread is not None and self._thread.is_alive():
      # The previous run's thread is still inside a venue call. Clearing the
      # stop event now would wake it back up, and two threads would share one
      # process-global SDK session — the MetaTrader5 case this class exists
      # for. Refused instead, so the gateway reads as FAILED and says why.
      raise GatewayConnectionError(
        f"{self.gateway.value}: the previous ingestion thread has not stopped"
      )
    self._stop_event.clear()
    self._wake.clear()
    self._thread = threading.Thread(
      target=self._thread_main, name=f"{self.gateway.value}-ingestion", daemon=True
    )
    self._thread.start()

  async def _stop_source(self) -> None:
    self._stop_event.set()
    self._wake.set()
    if self._thread is not None:
      await asyncio.to_thread(self._thread.join, self._join_timeout)
      if self._thread.is_alive():
        # The handle is kept on purpose: it is the only thing that can stop a
        # later ``start`` from running a second thread beside this one.
        log.warning(
          "%s thread did not stop within %.0fs", self.gateway.value, self._join_timeout
        )
        return
      self._thread = None

  # ── Calls from the event loop ─────────────────────────────────────

  async def _call_on_thread(self, call: Callable[[], Any]) -> Any:
    """Run *call* on the gateway thread and return what it returns.

    The thread owns the venue session, and an SDK such as MetaTrader5 keeps
    thread-affine global state, so anything that reads the venue outside a poll
    has to be queued here rather than run where it was asked for. Raises
    whatever *call* raises, and :class:`HistoryUnavailableError` when the
    thread is not there to run it or the venue is not connected.
    """
    thread = self._thread
    if thread is None or not thread.is_alive() or self._stop_event.is_set():
      raise HistoryUnavailableError(f"{self.gateway.value} is not running")
    future: concurrent.futures.Future[Any] = concurrent.futures.Future()
    self._calls.put((call, future))
    self._wake.set()
    return await asyncio.wrap_future(future)

  def _serve_calls(self, connected: bool) -> None:
    """Run every queued call. Only ever called on the gateway thread."""
    while True:
      try:
        call, future = self._calls.get_nowait()
      except queue.Empty:
        return
      if not future.set_running_or_notify_cancel():
        continue
      if not connected:
        future.set_exception(
          HistoryUnavailableError(f"{self.gateway.value} is not connected to its venue")
        )
        continue
      try:
        future.set_result(call())
      except BaseException as exc:
        future.set_exception(exc)

  def _idle(self, seconds: float, *, connected: bool) -> None:
    """Wait out *seconds*, serving queued calls as they arrive."""
    deadline = time.monotonic() + seconds
    while not self._stop_event.is_set():
      self._serve_calls(connected)
      remaining = deadline - time.monotonic()
      if remaining <= 0:
        return
      self._wake.wait(remaining)
      self._wake.clear()

  # ── Thread body ───────────────────────────────────────────────────

  def _thread_main(self) -> None:
    connected = False
    try:
      while not self._stop_event.is_set():
        if not connected:
          connected = self._try_connect()
          if not connected:
            self._idle(self._reconnect_interval, connected=False)
            continue

        try:
          self.poll()
        except GatewayConnectionError as exc:
          log.warning("%s connection lost: %s", self.gateway.value, exc)
          self._set_status(GatewayStatusEnum.DISCONNECTED, str(exc))
          self._safe_disconnect()
          connected = False
          # Wait out the reconnect interval before dialling again — serving
          # whoever is waiting meanwhile. Without it, a venue whose connect
          # succeeds while its poll fails (an MT5 terminal that is up but cut
          # off from its trade server) is dialled again at once, in a loop
          # with no pause that flips the status, and notifies, on every turn.
          self._idle(self._reconnect_interval, connected=False)
          continue
        except Exception:
          # A bug in one poll must not kill the feed; the next poll retries.
          log.exception("%s poll failed", self.gateway.value)

        self._idle(self._poll_interval, connected=True)
    finally:
      # Nobody will serve these now; answer them rather than leave their
      # callers waiting on a thread that has gone.
      self._serve_calls(connected=False)
      if connected:
        self._safe_disconnect()

  def _try_connect(self) -> bool:
    try:
      self.connect()
    except Exception as exc:
      log.warning("%s connect failed: %s", self.gateway.value, exc)
      self._set_status(GatewayStatusEnum.DISCONNECTED, str(exc))
      self._safe_disconnect()
      return False
    self._set_status(GatewayStatusEnum.RUNNING)
    return True

  def _safe_disconnect(self) -> None:
    try:
      self.disconnect()
    except Exception:
      log.exception("%s disconnect failed", self.gateway.value)
