"""
ingester/services/nats_service.py — The NATS connection and bar publishing.

:class:`NatsConnection` owns the connection lifecycle and its callbacks;
:class:`NatsPublisher` implements :class:`~ingester.interfaces.EventPublisher`
on top of it. Publishing is one way and expects no reply. The same connection
also carries the one subscription the ingester holds — history requests, in
:mod:`ingester.services.history_service`.

Two delivery modes, chosen by ``NATS_JETSTREAM_ENABLED``:

* **Core NATS** (default) — fire-and-forget. While reconnecting, nats-py buffers
  writes and flushes them once the link is back.
* **JetStream** — each event is persisted on a stream named after
  ``NATS_SUBJECT_PREFIX`` so a subscriber that was down can replay it.
  ``event_id`` rides as ``Nats-Msg-Id``, so a re-publish of the same bar is
  dropped by the stream.

**Losing the connection never ends the ingester by default.** nats-py
reconnects by itself after a dropped socket; a client it closed for good, or one
that never connected, is replaced by
:class:`~ingester.services.nats_recovery.ConnectionSupervisor`. Either way the
stream is checked again and the reconnect hooks run, so the history
subscriptions and the ``online`` announcement land as they would after a start.
Operators get one message once the outage has lasted
``NATS_OUTAGE_ALERT_SECONDS`` and one when it is over.

:class:`ReconnectWatchdog` is the opt-in alternative: with
``NATS_GIVE_UP_AFTER_ATTEMPTS`` set, that many failures inside a rolling window
stop the whole service, for a host where a process that is plainly down is
noticed sooner than one that keeps retrying.
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections import deque
from collections.abc import Awaitable, Callable
from contextlib import suppress
from typing import Any

from nats.aio.client import Client as NATSClient
from nats.js import JetStreamContext
from nats.js import api as js_api
from nats.js.errors import NotFoundError

from ingester.helpers import messages
from ingester.interfaces.notifier_protocol import Notifier
from ingester.logger import get_logger
from ingester.schemas.market_event_schema import MarketEvent
from ingester.services.nats_recovery import ConnectionSupervisor
from ingester.settings import NatsSettings
from ingester.shutdown import request_shutdown

log = get_logger(__name__)

#: Floor for the watchdog's and the supervisor's tick, so a very small
#: ``RECONNECT_TIME_WAIT`` cannot turn either into a busy loop.
_MIN_CHECK_INTERVAL = 0.5


class ReconnectWatchdog:
  """Counts failed NATS connection attempts inside a rolling window.

  One attempt is recorded per retry cadence while the link is down, and
  anything older than the window is forgotten. A successful reconnect
  deliberately does **not** clear the count: a link that keeps flapping never
  carries bars reliably either, so it has to be able to trip this too.

  It trips once. Giving up stops the process, and the caller must not be told
  to do that twice.
  """

  def __init__(
    self,
    max_attempts: int,
    window_seconds: float,
    clock: Callable[[], float] = time.monotonic,
  ) -> None:
    self._max_attempts = max_attempts
    self._window_seconds = window_seconds
    self._clock = clock
    self._failures: deque[float] = deque()
    self._tripped = False

  @property
  def enabled(self) -> bool:
    """``NATS_GIVE_UP_AFTER_ATTEMPTS=0``, the default: retry for as long as we run."""
    return self._max_attempts > 0

  @property
  def attempts(self) -> int:
    """Failed attempts still inside the window."""
    return len(self._failures)

  def record_failure(self) -> bool:
    """Record one failed attempt; ``True`` when that was one too many."""
    if not self.enabled or self._tripped:
      return False
    now = self._clock()
    self._failures.append(now)
    cutoff = now - self._window_seconds
    while self._failures and self._failures[0] < cutoff:
      self._failures.popleft()
    if len(self._failures) < self._max_attempts:
      return False
    self._tripped = True
    return True


class NatsConnection:
  """Owns the NATS client and reports connection changes to operators."""

  def __init__(
    self,
    config: NatsSettings,
    notifier: Notifier,
    instance_id: str,
    *,
    stop_service: Callable[[str], None] = request_shutdown,
    clock: Callable[[], float] = time.monotonic,
  ) -> None:
    self._config = config
    self._notifier = notifier
    self._instance_id = instance_id
    self._nc: NATSClient | None = None
    self._js: JetStreamContext | None = None
    # Set while we close on purpose, so the drain's own disconnect callback is
    # not reported to operators as an outage.
    self._closing = False
    # Set while a client that failed its set-up is closed, for the same reason.
    self._discarding = False
    #: Called after every re-established connection, in registration order.
    self._reconnect_hooks: list[Callable[[], Awaitable[None]]] = []
    # How the connection stops the process once it has given up. Injected so
    # tests can watch the decision without taking the test runner down.
    self._stop_service = stop_service
    self._watchdog = ReconnectWatchdog(
      config.GIVE_UP_AFTER_ATTEMPTS, config.GIVE_UP_WINDOW_SECONDS, clock=clock
    )
    self._watchdog_task: asyncio.Task[None] | None = None
    #: Replaces a client that cannot come back by itself, and reports outages.
    self._supervisor = ConnectionSupervisor(
      is_connected=lambda: self.is_connected,
      is_closed=lambda: self._nc is None or self._nc.is_closed,
      redial=self._redial,
      on_outage=self._report_outage,
      on_recovery=self._report_recovery,
      first_wait=max(config.RECONNECT_TIME_WAIT, _MIN_CHECK_INTERVAL),
      max_wait=config.RECONNECT_MAX_WAIT,
      alert_after=config.OUTAGE_ALERT_SECONDS,
      clock=clock,
    )
    #: The latest reason the connection failed, for the message about it.
    self._last_error: Exception | None = None
    #: Errors already logged at ERROR during the current outage.
    self._outage_errors: set[str] = set()

  def on_reconnect(self, hook: Callable[[], Awaitable[None]]) -> None:
    """Run *hook* each time the connection comes back after a drop."""
    self._reconnect_hooks.append(hook)

  @property
  def config(self) -> NatsSettings:
    return self._config

  @property
  def is_connected(self) -> bool:
    return self._nc is not None and self._nc.is_connected

  @property
  def nc(self) -> NATSClient:
    if self._nc is None:
      raise RuntimeError("NATS is not connected — call connect() first")
    return self._nc

  @property
  def js(self) -> JetStreamContext:
    if self._js is None:
      self._js = self.nc.jetstream()
    return self._js

  async def connect(self) -> None:
    """Dial NATS once, and keep trying in the background if that failed.

    The caller is told about a failed first connect — the service reports
    itself degraded over it — but the process does not stay cut off: the
    supervisor dials until NATS answers, so an ingester started before its NATS
    server reaches it later.
    """
    # Started before the first attempt, so a server that is already down at
    # boot is counted too.
    self._start_watchdog()
    try:
      await self._dial()
    except Exception:
      # Whatever it was: the caller keeps the process up, so something has to
      # keep dialling. The caller also tells operators, which leaves only the
      # recovery to report.
      self._supervisor.start(already_reported=True)
      raise
    self._supervisor.start()

  async def _dial(self) -> None:
    """One bounded connect attempt, plus what a fresh connection needs."""
    self._last_error = None
    options: dict[str, Any] = {
      "servers": [self._config.url],
      "name": f"ingester-{self._instance_id}",
      "connect_timeout": self._config.CONNECT_TIMEOUT,
      # Retry forever once up; the initial connect is bounded below.
      "max_reconnect_attempts": -1,
      "reconnect_time_wait": self._config.RECONNECT_TIME_WAIT,
      "disconnected_cb": self._on_disconnected,
      "reconnected_cb": self._on_reconnected,
      "closed_cb": self._on_closed,
      "error_cb": self._on_error,
      **self._config.auth_options,
    }

    # nats-py applies max_reconnect_attempts to the first connect too, so -1
    # would hang forever against a dead server. Bound it: fail fast at boot.
    client = NATSClient()
    try:
      await asyncio.wait_for(
        client.connect(**options), timeout=self._config.CONNECT_TIMEOUT
      )
    except TimeoutError as exc:
      # nats-py retries inside connect(), so a refused login ends up here too:
      # the error it reported is the difference between the two.
      reason = (
        "" if self._last_error is None else f" (last error: {self._last_error!r})"
      )
      raise ConnectionError(
        f"NATS at {self._config.url} did not accept the connection within "
        f"{self._config.CONNECT_TIMEOUT:.1f}s{reason}"
      ) from exc
    except OSError as exc:
      # A name that does not resolve, a refused port: the same outage as a
      # timeout from here, and one error type is all the caller has to handle.
      raise ConnectionError(
        f"NATS at {self._config.url} is unreachable: {exc}"
      ) from exc
    finally:
      # A dial that was cut short leaves its socket open, and nothing else
      # holds the client: with no limit on the retries, that adds up.
      if not client.is_connected:
        await self._discard(client)
    # A fresh client gets a fresh JetStream context: a cached one would still
    # point at whichever client came before it.
    self._nc, self._js = client, None
    log.info("NATS connected to %s", self._config.url)

    if not self._config.JETSTREAM_ENABLED:
      return
    try:
      await self._ensure_stream()
    except Exception as exc:
      # Without its stream every JetStream publish fails, so this connection is
      # no use. It is closed rather than kept: the supervisor retries with a
      # new client, and one left open here would leak — a live socket and its
      # own reconnect loop — on every attempt. Raised as the same
      # ConnectionError a refused dial is, so both are treated as one.
      self._nc = self._js = None
      await self._discard(client)
      raise ConnectionError(
        f"NATS at {self._config.url}: JetStream stream "
        f"{self._config.stream_name} could not be set up: {type(exc).__name__}: {exc}"
      ) from exc

  async def _discard(self, client: NATSClient) -> None:
    """Close *client* without reporting it as an outage."""
    # nats-py awaits the disconnected and closed callbacks inside close(); this
    # flag keeps them from reading as a connection that was lost.
    self._discarding = True
    try:
      # Bounded: a dead peer must not hold up the next dial.
      await asyncio.wait_for(client.close(), timeout=self._config.CONNECT_TIMEOUT)
    except Exception as exc:
      log.debug("Closing a discarded NATS client failed: %s", exc)
    finally:
      self._discarding = False

  async def _redial(self) -> None:
    """Replace a client that cannot come back; the supervisor calls this.

    The new client knows nothing of the old one's subscriptions, so the
    reconnect hooks run here as they do after nats-py's own reconnect.
    """
    try:
      await self._dial()
      if not self.is_connected:
        raise ConnectionError(
          f"NATS at {self._config.url} dropped the new connection at once "
          f"(last error: {self._last_error!r})"
        )
    except ConnectionError as exc:
      self._last_error = exc
      raise
    await self._run_reconnect_hooks()

  async def _run_reconnect_hooks(self) -> None:
    for hook in self._reconnect_hooks:
      try:
        await hook()
      except Exception:
        # One hook failing must not cost the others, nor nats-py its callback.
        log.exception("A NATS reconnect hook failed")

  async def close(self) -> None:
    # Set first: it keeps the drain's own disconnect from reading as an outage.
    self._closing = True
    # Before the early return: both of these outlive a connect that failed,
    # and a shutdown must not leave them running.
    await self._stop_watchdog()
    await self._supervisor.stop()
    if self._nc is None:
      self._closing = False
      return
    try:
      # Drain flushes anything still buffered instead of dropping it.
      await self._nc.drain()
    except Exception as exc:
      log.warning("NATS drain failed, closing hard: %s", exc)
      await self._nc.close()
    finally:
      self._nc = None
      self._js = None
      self._closing = False
      log.info("NATS connection closed")

  async def _ensure_stream(self) -> None:
    """Create the stream if absent; never reconfigure one that exists.

    Only a stream the server says is **not there** is created. A read that
    fails for any other reason — a timeout on a relayed link, which this
    deployment sees several times an hour — leaves the question open, and
    this returns rather than guessing: creating a stream blind would raise on
    the one that already exists, and the caller discards the whole connection
    over that. A stream that really is missing is reported by the first
    publish instead.
    """
    name = self._config.stream_name
    subjects = [f"{self._config.SUBJECT_PREFIX}.>"]
    try:
      info = await self.js.stream_info(name)
    except NotFoundError:
      info = None
    except Exception as exc:
      log.warning(
        "JetStream stream %s could not be read (%s); assuming it is there and "
        "publishing to %s as configured",
        name,
        exc,
        subjects[0],
      )
      return
    if info is not None:
      log.info("JetStream stream %s already exists", name)
      self._warn_stream_drift(info, subjects[0])
      return
    await self.js.add_stream(
      js_api.StreamConfig(
        name=name,
        subjects=subjects,
        retention=js_api.RetentionPolicy.LIMITS,
        storage=js_api.StorageType.FILE,
        max_age=self._config.STREAM_MAX_AGE_SECONDS,
        duplicate_window=self._config.DUPLICATE_WINDOW_SECONDS,
      )
    )
    log.info("JetStream stream %s created (subjects=%s)", name, subjects)

  def _warn_stream_drift(self, info: Any, wanted_subject: str) -> None:
    """Report an existing stream that no longer matches these settings.

    A stream is never reconfigured once it exists, so both of these fail
    quietly long after the change that caused them: a stream whose subjects
    miss our prefix rejects every publish, and one whose duplicate window is
    shorter than a reconnect's recovery read lets a re-read bar through twice.
    """
    config = getattr(info, "config", None)
    if config is None:
      return

    subjects = list(getattr(config, "subjects", None) or [])
    if wanted_subject not in subjects:
      log.error(
        "JetStream stream %s listens on %s but this ingester publishes to %s — "
        "publishes will be rejected unless an existing subject covers it. "
        "The stream pre-dates this NATS_SUBJECT_PREFIX; recreate it or publish "
        "under the prefix it already carries.",
        self._config.stream_name,
        subjects or "nothing",
        wanted_subject,
      )

    window = getattr(config, "duplicate_window", None)
    wanted_window = self._config.DUPLICATE_WINDOW_SECONDS
    if window is not None and window < wanted_window:
      log.warning(
        "JetStream stream %s de-duplicates over %.0fs, less than the "
        "configured %.0fs; a bar re-read after a longer outage than that is "
        "stored twice. Recreate the stream to widen the window.",
        self._config.stream_name,
        window,
        wanted_window,
      )

  # ── Giving up ─────────────────────────────────────────────────────

  def _start_watchdog(self) -> None:
    if not self._watchdog.enabled or self._watchdog_task is not None:
      return
    self._watchdog_task = asyncio.get_running_loop().create_task(
      self._watch_connection(), name="nats-reconnect-watchdog"
    )
    log.info(
      "NATS watchdog armed: stopping the service after %d failed attempts "
      "within %.0f min",
      self._config.GIVE_UP_AFTER_ATTEMPTS,
      self._config.GIVE_UP_WINDOW_SECONDS / 60,
    )

  async def _stop_watchdog(self) -> None:
    task, self._watchdog_task = self._watchdog_task, None
    if task is None:
      return
    task.cancel()
    with suppress(asyncio.CancelledError):
      await task

  async def _watch_connection(self) -> None:
    """Count one failed attempt per retry cadence while the link is down.

    Polling rather than nats-py's ``error_cb``: that callback also fires for
    errors raised on a healthy connection, and it never fires at all when the
    first connect was abandoned — the two cases this has to cover.
    """
    interval = max(self._config.RECONNECT_TIME_WAIT, _MIN_CHECK_INTERVAL)
    while True:
      await asyncio.sleep(interval)
      if await self._check_connection():
        return

  async def _check_connection(self) -> bool:
    """One watchdog tick. ``True`` once it has given up and said so."""
    if self._closing or self.is_connected:
      return False
    if not self._watchdog.record_failure():
      return False
    await self._give_up()
    return True

  async def _give_up(self) -> None:
    """Report that NATS is unreachable and stop the service for good."""
    attempts = self._watchdog.attempts
    window_seconds = self._config.GIVE_UP_WINDOW_SECONDS
    reason = (
      f"NATS at {self._config.url} is unreachable: {attempts} failed "
      f"connection attempts within {window_seconds / 60:.0f} min, nothing can "
      "be published"
    )
    log.error("%s. Giving up; the service will not restart on its own.", reason)
    # Queued, and the graceful shutdown drains that queue — so the message
    # explaining the stop is delivered before the process is gone.
    await self._notifier.send_message(
      messages.nats_gave_up(
        url=self._config.url,
        instance_id=self._instance_id,
        attempts=attempts,
        window_seconds=window_seconds,
      )
    )
    self._stop_service(reason)

  # ── Callbacks ─────────────────────────────────────────────────────

  # None of these messages operators: most drops on a relayed link are over in
  # seconds, so the supervisor decides which ones are an outage.

  async def _on_disconnected(self) -> None:
    if self._closing or self._discarding:
      return
    if not self._supervisor.in_outage:
      self._outage_errors.clear()
    self._supervisor.link_lost()
    log.warning("NATS disconnected from %s", self._config.url)

  async def _on_reconnected(self) -> None:
    """nats-py brought the same client back, subscriptions included."""
    log.info("NATS reconnected to %s", self._config.url)
    if self._config.JETSTREAM_ENABLED:
      # The server may have come back without its data. Not worth dropping the
      # connection over: where another service creates the stream, publishes
      # work again as soon as it has.
      try:
        await self._ensure_stream()
      except Exception as exc:
        log.error(
          "JetStream stream %s could not be set up after a reconnect: %r",
          self._config.stream_name,
          exc,
        )
    await self._run_reconnect_hooks()

  async def _on_closed(self) -> None:
    """nats-py gave the client up; it will never reconnect."""
    if self._closing or self._discarding:
      return
    if self._nc is not None and self._nc.last_error is not None:
      self._last_error = self._nc.last_error
    self._log_error("NATS closed the connection for good, dialling a new one")
    self._supervisor.link_lost()

  async def _on_error(self, exc: Exception) -> None:
    self._last_error = exc
    self._log_error("NATS error")

  def _log_error(self, what: str) -> None:
    """Log the last error: ERROR the first time in an outage, then WARNING.

    ERROR records are mirrored to Telegram, and an outage repeats the same one
    every few seconds for as long as it lasts.
    """
    # nats-py hands some failures an exception whose str() is empty — a bare
    # TimeoutError from a reconnect attempt is the common one — and %s then
    # logs "NATS error:" with nothing after it, which tells an operator
    # working through an outage nothing at all. %r always carries the type.
    level = logging.ERROR
    if not self.is_connected:
      key = f"{what}: {self._last_error!r}"
      if key in self._outage_errors:
        level = logging.WARNING
      self._outage_errors.add(key)
    log.log(level, "%s: %r", what, self._last_error)

  # ── What operators are told ───────────────────────────────────────

  async def _report_outage(self, seconds: float) -> None:
    error = self._last_error
    reason = "no answer" if error is None else str(error) or repr(error)
    # Not at ERROR: that is mirrored to Telegram, and this is one alarm.
    log.warning(
      "No stable NATS connection to %s for %.0fs: %s", self._config.url, seconds, reason
    )
    await self._notifier.send_message(
      messages.nats_unavailable(
        url=self._config.url,
        instance_id=self._instance_id,
        seconds=seconds,
        reason=reason,
      )
    )

  async def _report_recovery(self, seconds: float) -> None:
    log.info("NATS is back at %s after %.0fs", self._config.url, seconds)
    await self._notifier.send_message(
      messages.nats_reconnected(
        url=self._config.url, instance_id=self._instance_id, seconds=seconds
      )
    )


class NatsPublisher:
  """:class:`EventPublisher` that writes canonical events to NATS subjects.

  Subject: ``<NATS_SUBJECT_PREFIX>.<event.subject_tokens…>``, e.g.
  ``INGEST.bar.closed.mt5.XAUUSD.M15``. Body: the event as JSON.
  """

  def __init__(self, connection: NatsConnection) -> None:
    self._connection = connection
    self._config = connection.config

  @property
  def is_connected(self) -> bool:
    return self._connection.is_connected

  @property
  def subject_filter(self) -> str:
    """Wildcard matching everything this publisher can emit."""
    return f"{self._config.SUBJECT_PREFIX}.>"

  def subject_for(self, event: MarketEvent) -> str:
    return ".".join((self._config.SUBJECT_PREFIX, *event.subject_tokens))

  async def publish(self, event: MarketEvent) -> bool:
    subject = self.subject_for(event)
    data = event.model_dump_json().encode()
    if self._config.JETSTREAM_ENABLED:
      # A JetStream publish while reconnecting would sit out the whole ack
      # timeout; fail fast instead so the error is reported immediately.
      if not self.is_connected:
        raise ConnectionError(f"NATS ({self._config.url}) is not connected")
      ack = await self._connection.js.publish(
        subject,
        data,
        timeout=self._config.PUBLISH_TIMEOUT,
        headers={js_api.Header.MSG_ID.value: event.event_id},
      )
      if ack.duplicate:
        # The stream acknowledged the publish and stored nothing: this
        # ``Nats-Msg-Id`` was already seen inside the duplicate window. No
        # JetStream consumer will ever be handed this message, so it must not
        # read as "published" in the log.
        log.warning(
          "JetStream DROPPED %s as a duplicate → %s (stream=%s, kept seq=%s) — "
          "no consumer receives this message",
          event.event_id,
          subject,
          ack.stream,
          ack.seq,
        )
        return False
      log.info(
        "Published %s → %s (stream=%s seq=%s)",
        event.event_id,
        subject,
        ack.stream,
        ack.seq,
      )
    else:
      await self._connection.nc.publish(subject, data)
      log.info("Published %s → %s", event.event_id, subject)
    if log.isEnabledFor(logging.DEBUG):
      log.debug("Published payload %s: %s", event.event_id, data.decode())
    return True
