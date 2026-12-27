"""
ingester/services/nats_recovery.py — Brings a lost NATS connection back.

nats-py reconnects by itself after a dropped socket, a stale connection or an
expired authentication. Any other ``-ERR`` on a live connection (a revoked
login, too many connections, a payload over the limit) **closes the client for
good**, and a client that never connected has no reconnect loop at all.
:class:`ConnectionSupervisor` covers both: it watches one connection, dials a
new client whenever the current one cannot come back, and tells operators about
an outage once.

It imports neither nats-py nor anything of the ingester's: what to watch, how
to dial and whom to tell are passed in as callables. The rules are:

* **The wait between dials doubles up to a limit, and only a stable connection
  resets it.** A server that accepts a login and then closes it would otherwise
  be dialled in a tight loop, each short success starting the wait over.
* **An outage ends once the connection has held for that same limit.** A link
  that keeps flapping is therefore one outage, reported once, instead of a pair
  of messages for every turn.
* **It polls as well as listens.** :meth:`ConnectionSupervisor.link_lost` makes
  it react at once, but nats-py can close a client without calling back.
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import Awaitable, Callable
from contextlib import suppress

from ingester.logger import get_logger

log = get_logger(__name__)


class ConnectionSupervisor:
  """Keeps one connection alive, and reports an outage once.

  *redial* replaces the client and raises ``ConnectionError`` when it could
  not. *on_outage* and *on_recovery* receive how long the connection was away,
  in seconds; the second is only called after the first, or after a
  :meth:`start` that was told the outage is already reported.
  """

  def __init__(
    self,
    *,
    is_connected: Callable[[], bool],
    is_closed: Callable[[], bool],
    redial: Callable[[], Awaitable[None]],
    on_outage: Callable[[float], Awaitable[None]],
    on_recovery: Callable[[float], Awaitable[None]],
    first_wait: float,
    max_wait: float,
    alert_after: float,
    clock: Callable[[], float] = time.monotonic,
  ) -> None:
    self._is_connected = is_connected
    self._is_closed = is_closed
    self._redial = redial
    self._on_outage = on_outage
    self._on_recovery = on_recovery
    self._first_wait = first_wait
    self._max_wait = max(first_wait, max_wait)
    self._alert_after = alert_after
    self._clock = clock

    self._down_since: float | None = None
    # Set while the connection is back but has not held long enough to count.
    self._up_since: float | None = None
    self._reported = False
    self._next_wait = first_wait
    self._next_dial_at = 0.0
    self._wake = asyncio.Event()
    self._task: asyncio.Task[None] | None = None

  @property
  def in_outage(self) -> bool:
    """Down, or back for too short a time to be trusted."""
    return self._down_since is not None

  def start(self, *, already_reported: bool = False) -> None:
    """Begin watching.

    *already_reported* is for a first connect that failed and that the caller
    reports itself: operators then hear of the recovery, not of the outage a
    second time.
    """
    if self._task is not None:
      return
    if self._is_closed():
      # The caller has just dialled; the next attempt waits its turn.
      self.link_lost()
      self._schedule_next_dial()
      self._reported = already_reported
    self._task = asyncio.get_running_loop().create_task(
      self._run(), name="nats-supervisor"
    )

  async def stop(self) -> None:
    """Stop watching. A dial in progress is cancelled."""
    task, self._task = self._task, None
    if task is None:
      return
    task.cancel()
    with suppress(asyncio.CancelledError):
      await task

  def link_lost(self) -> None:
    """The connection has just dropped, for a while or for good."""
    if self._down_since is None:
      self._down_since = self._clock()
    self._up_since = None
    self._wake.set()

  async def _run(self) -> None:
    while True:
      self._wake.clear()
      try:
        await self.step()
      except Exception:
        # The one task that can bring the connection back must outlive a bug.
        log.exception("Supervising the NATS connection failed; carrying on")
      with suppress(TimeoutError):
        await asyncio.wait_for(self._wake.wait(), timeout=self._first_wait)

  async def step(self) -> None:
    """One look at the connection: report it, and dial again when it is due."""
    await self._observe()
    if not self._is_closed() or self._clock() < self._next_dial_at:
      return
    try:
      await self._redial()
    except ConnectionError as exc:
      wait = self._schedule_next_dial()
      log.warning("NATS is still unreachable, next attempt in %.1fs: %s", wait, exc)
    except Exception:
      self._schedule_next_dial()
      log.exception("Replacing the NATS client failed unexpectedly")
    else:
      # Kept after a success too: see the module docstring.
      self._schedule_next_dial()
    await self._observe()

  def _schedule_next_dial(self) -> float:
    wait = self._next_wait
    self._next_dial_at = self._clock() + wait
    self._next_wait = min(wait * 2, self._max_wait)
    return wait

  async def _observe(self) -> None:
    now = self._clock()
    if not self._is_connected():
      if self._down_since is None:
        self._down_since = now
      self._up_since = None
      away = now - self._down_since
      if not self._reported and away >= self._alert_after:
        self._reported = True
        await self._on_outage(away)
      return

    if self._down_since is None:
      return
    if self._up_since is None:
      self._up_since = now
    if now - self._up_since < self._max_wait:
      return
    away = self._up_since - self._down_since
    reported, self._reported = self._reported, False
    self._down_since = self._up_since = None
    self._next_wait, self._next_dial_at = self._first_wait, 0.0
    if reported:
      await self._on_recovery(away)
