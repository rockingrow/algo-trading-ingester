"""Bringing a lost NATS connection back.

The supervisor's rules run against a fake clock. Everything else runs nats-py's
real client against :class:`~tests.fakes.FakeNatsServer`, because what is under
test is how that client behaves once the server has sent ``-ERR``.
"""

import asyncio

import pytest
from nats.aio.client import Client as NATSClient

from ingester.services.history_service import HistoryResponder
from ingester.services.nats_recovery import ConnectionSupervisor
from ingester.services.nats_service import NatsConnection
from ingester.settings import NatsSettings
from tests.fakes import FakeNatsServer, FakeNotifier, wait_for
from tests.test_history_service import FakeIngestion

HISTORY = "INGEST_RPC.history.mt5.XAUUSD.M15"


# ── The supervisor's rules ─────────────────────────────────────────


class Link:
  """A connection the test switches by hand, and its supervisor."""

  def __init__(self) -> None:
    self.now = 1000.0
    self.connected = True
    self.closed = False
    self.dials: list[float] = []
    #: What a dial does: raise this, or connect when it is ``None``.
    self.dial_error: Exception | None = None
    self.reports: list[tuple[str, float]] = []
    self.supervisor = ConnectionSupervisor(
      is_connected=lambda: self.connected,
      is_closed=lambda: self.closed,
      redial=self._redial,
      on_outage=lambda seconds: self._report("outage", seconds),
      on_recovery=lambda seconds: self._report("recovery", seconds),
      first_wait=2.0,
      max_wait=30.0,
      alert_after=300.0,
      clock=lambda: self.now,
    )

  async def _redial(self) -> None:
    self.dials.append(self.now)
    if self.dial_error is not None:
      raise self.dial_error
    self.connected, self.closed = True, False

  async def _report(self, what: str, seconds: float) -> None:
    self.reports.append((what, seconds))

  def lose(self, *, for_good: bool) -> None:
    self.connected, self.closed = False, for_good
    self.supervisor.link_lost()

  async def run(self, seconds: float) -> None:
    """Step once a second, as the task does on its own cadence."""
    for _ in range(int(seconds)):
      await self.supervisor.step()
      self.now += 1.0


def gaps(moments: list[float]) -> list[float]:
  return [after - before for before, after in zip(moments, moments[1:], strict=False)]


async def test_a_closed_client_is_replaced_at_once():
  link = Link()
  link.lose(for_good=True)
  await link.supervisor.step()
  assert link.dials == [1000.0]
  assert link.connected


async def test_a_client_that_reconnects_by_itself_is_left_alone():
  link = Link()
  link.lose(for_good=False)
  await link.run(200)
  assert link.dials == []


async def test_a_client_closed_without_a_callback_is_noticed():
  link = Link()
  link.connected, link.closed = False, True  # link_lost() was never called
  await link.supervisor.step()
  assert link.dials == [1000.0]


async def test_the_wait_between_dials_doubles_up_to_the_limit():
  link = Link()
  link.dial_error = ConnectionError("refused")
  link.lose(for_good=True)
  await link.run(150)
  assert gaps(link.dials) == [2.0, 4.0, 8.0, 16.0, 30.0, 30.0, 30.0]


async def test_a_login_accepted_and_then_closed_does_not_reset_the_wait():
  link = Link()
  link.lose(for_good=True)
  for _ in range(150):
    await link.supervisor.step()
    if link.connected:  # accepted, and closed again within the second
      link.lose(for_good=True)
    link.now += 1.0
  assert gaps(link.dials) == [2.0, 4.0, 8.0, 16.0, 30.0, 30.0, 30.0]


async def test_a_connection_that_held_starts_the_wait_over():
  link = Link()
  link.dial_error = ConnectionError("refused")
  link.lose(for_good=True)
  await link.run(100)
  link.dial_error = None
  await link.run(100)
  assert link.connected and not link.supervisor.in_outage

  link.dials.clear()
  link.dial_error = ConnectionError("refused")
  link.lose(for_good=True)
  await link.run(10)
  assert gaps(link.dials) == [2.0, 4.0]


async def test_an_unexpected_failure_backs_off_too():
  link = Link()
  link.dial_error = RuntimeError("a bug")
  link.lose(for_good=True)
  await link.run(10)
  assert gaps(link.dials) == [2.0, 4.0]


async def test_a_long_outage_is_reported_once_and_so_is_its_end():
  link = Link()
  link.lose(for_good=False)
  await link.run(8 * 3600)
  assert link.reports == [("outage", 300.0)]

  link.connected = True
  await link.run(30)
  assert len(link.reports) == 1  # back, but not for long enough to say so
  await link.run(60)
  # How long it was away, not counting the time it had to prove itself.
  assert link.reports[1:] == [("recovery", 8 * 3600.0)]


async def test_a_short_drop_is_not_reported():
  link = Link()
  link.lose(for_good=False)
  await link.run(299)
  link.connected = True
  await link.run(100)
  assert link.reports == []


async def test_a_flapping_link_is_one_outage():
  link = Link()
  for _ in range(60):
    link.lose(for_good=False)
    await link.run(5)
    link.connected = True
    await link.run(10)
  assert [what for what, _ in link.reports] == ["outage"]
  await link.run(60)
  assert [what for what, _ in link.reports] == ["outage", "recovery"]


async def test_the_task_survives_a_report_that_fails():
  link = Link()
  link.supervisor._first_wait = 0.01

  async def fail(seconds: float) -> None:
    raise RuntimeError("telegram")

  link.supervisor._on_outage = fail
  link.supervisor._alert_after = 0.0
  link.supervisor.start()
  link.lose(for_good=True)
  await wait_for(lambda: link.connected)
  await link.supervisor.stop()


# ── nats-py's own client against a fake server ─────────────────────


@pytest.fixture
def server(monkeypatch):
  fake = FakeNatsServer()
  monkeypatch.setattr(
    "nats.aio.transport.asyncio.open_connection", fake.open_connection
  )
  # The cadence is floored for production; a test does not wait it out.
  monkeypatch.setattr("ingester.services.nats_service._MIN_CHECK_INTERVAL", 0.01)
  return fake


def make_connection(**config):
  settings = {
    "RECONNECT_TIME_WAIT": 0.01,
    "RECONNECT_MAX_WAIT": 0.05,
    "CONNECT_TIMEOUT": 0.2,
    "OUTAGE_ALERT_SECONDS": 60.0,
    **config,
  }
  notifier = FakeNotifier()
  stops: list[str] = []
  connection = NatsConnection(
    NatsSettings(_env_file=None, **settings),
    notifier,
    "host-1",
    stop_service=stops.append,
  )
  return connection, notifier, stops


@pytest.mark.parametrize(
  "error",
  [
    "Authorization Violation",
    "Maximum Connections Exceeded",
    "Maximum Payload Violation",
  ],
)
async def test_a_client_closed_for_good_is_replaced_and_answers_history(server, error):
  connection, notifier, stops = make_connection()
  responder = HistoryResponder(connection, connection.config)
  await connection.connect()
  await responder.start([FakeIngestion()])
  first_client, first = connection.nc, server.current
  assert first.request(HISTORY)

  first.error(error)
  await wait_for(lambda: first_client.is_closed)
  await wait_for(lambda: server.current.request(HISTORY))

  assert connection.nc is not first_client
  assert connection.is_connected
  assert len(server.connections) == 2
  # A blip: logged, and nobody is messaged about it.
  assert (notifier.messages, stops) == ([], [])
  await connection.close()


@pytest.mark.parametrize("error", [None, "Stale Connection"])
async def test_what_nats_py_recovers_keeps_the_same_client(server, error):
  connection, _, _ = make_connection()
  responder = HistoryResponder(connection, connection.config)
  await connection.connect()
  await responder.start([FakeIngestion()])
  client = connection.nc

  if error is None:
    server.current.drop()
  else:
    server.current.error(error)
  await wait_for(lambda: len(server.connections) == 2 and connection.is_connected)

  assert connection.nc is client
  await wait_for(lambda: server.current.request(HISTORY))
  # Subscribed once: by nats-py, not a second time by the responder.
  history = [s for s in server.current.subscriptions.values() if "history" in s]
  assert len(history) == 1
  await connection.close()


@pytest.mark.parametrize("closed_for_good", [True, False])
async def test_the_stream_is_checked_on_the_new_connection(server, closed_for_good):
  connection, _, _ = make_connection(JETSTREAM_ENABLED=True)
  await connection.connect()
  assert server.streams == {"INGEST"}

  server.streams.clear()  # the server came back without its data
  if closed_for_good:
    server.current.error("Authorization Violation")
  else:
    server.current.drop()

  await wait_for(lambda: server.streams == {"INGEST"})
  await wait_for(lambda: connection.is_connected)
  await connection.close()


async def test_a_login_that_may_not_create_the_stream_waits_for_it(server, monkeypatch):
  # QTE creates it in that mode, so the ingester has to keep trying until then.
  # A refused request is never answered; nats-py waits five seconds for it.
  jetstream = NATSClient.jetstream
  monkeypatch.setattr(NATSClient, "jetstream", lambda nc: jetstream(nc, timeout=0.05))
  server.may_create_stream = False
  connection, _, _ = make_connection(JETSTREAM_ENABLED=True)
  with pytest.raises(ConnectionError, match="JetStream stream"):
    await connection.connect()

  server.streams.add("INGEST")
  await wait_for(lambda: connection.is_connected)
  await connection.close()


async def test_a_first_connect_that_failed_is_retried(server):
  server.down = True
  connection, notifier, _ = make_connection()
  responder = HistoryResponder(connection, connection.config)
  with pytest.raises(ConnectionError):
    await connection.connect()
  with pytest.raises(RuntimeError):
    await responder.start([FakeIngestion()])

  server.down = False
  await wait_for(lambda: server.connections and server.current.request(HISTORY))
  # The start-up report said it was down, so its return is announced even
  # though the outage was short.
  await wait_for(lambda: notifier.messages)
  assert len(notifier.messages) == 1
  assert "NATS Reconnected" in notifier.messages[0]
  await connection.close()


async def test_any_failure_of_the_first_connect_is_retried(server):
  # The runtime keeps the process up whatever connect() raised.
  connection, _, _ = make_connection()
  dial, failures = connection._dial, [ValueError("not a NATS server")]

  async def fail_once():
    if failures:
      raise failures.pop()
    await dial()

  connection._dial = fail_once
  with pytest.raises(ValueError):
    await connection.connect()
  await wait_for(lambda: connection.is_connected)
  await connection.close()


async def test_a_refused_login_is_named_and_not_hammered(server):
  connection, notifier, stops = make_connection(
    OUTAGE_ALERT_SECONDS=0.3, RECONNECT_MAX_WAIT=0.2, CONNECT_TIMEOUT=0.05
  )
  responder = HistoryResponder(connection, connection.config)
  await connection.connect()
  await responder.start([FakeIngestion()])
  server.refuse_login = "Authorization Violation"
  server.current.error("Authorization Violation")

  await wait_for(lambda: notifier.messages)
  await asyncio.sleep(0.5)

  # nats-py itself dials every RECONNECT_TIME_WAIT inside one bounded connect;
  # between those the supervisor's growing wait applies.
  assert len(server.connections) < 40
  assert len(notifier.messages) == 1
  assert "NATS Unavailable" in notifier.messages[0]
  assert "Authorization Violation" in notifier.messages[0]
  assert stops == []

  server.refuse_login = None  # the login is given back
  await wait_for(lambda: len(notifier.messages) == 2)
  assert "NATS Reconnected" in notifier.messages[1]
  assert connection.is_connected
  assert server.current.request(HISTORY)
  await connection.close()


async def test_a_login_refused_after_a_drop_recovers_too(server):
  # Here the client is not closed: nats-py keeps retrying the refused login.
  connection, notifier, _ = make_connection(OUTAGE_ALERT_SECONDS=0.1)
  responder = HistoryResponder(connection, connection.config)
  await connection.connect()
  await responder.start([FakeIngestion()])
  server.refuse_login = "Authorization Violation"
  server.current.drop()
  await wait_for(lambda: notifier.messages)
  assert "Authorization Violation" in notifier.messages[0]

  server.refuse_login = None
  await wait_for(lambda: connection.is_connected)
  await wait_for(lambda: server.current.request(HISTORY))
  await connection.close()


async def test_a_login_accepted_then_closed_is_one_outage(server):
  connection, notifier, _ = make_connection(
    OUTAGE_ALERT_SECONDS=0.3, RECONNECT_MAX_WAIT=0.1
  )
  server.kick = "Authorization Violation"
  await connection.connect()

  await wait_for(lambda: notifier.messages)
  await asyncio.sleep(0.3)

  assert len(server.connections) < 20
  assert len(notifier.messages) == 1
  await connection.close()


async def test_a_dial_that_times_out_leaves_no_connection_open(server):
  server.silent = True
  connection, _, _ = make_connection(CONNECT_TIMEOUT=0.03)
  with pytest.raises(ConnectionError, match="did not accept"):
    await connection.connect()
  await wait_for(lambda: len(server.connections) >= 3)
  await connection.close()

  assert all(dialled.closed_by_client for dialled in server.connections)


async def test_a_stream_that_cannot_be_set_up_leaves_no_connection_open(server):
  connection, _, _ = make_connection(JETSTREAM_ENABLED=True)

  async def refuse():
    raise RuntimeError("JetStream not enabled")

  connection._ensure_stream = refuse
  with pytest.raises(ConnectionError, match="JetStream stream"):
    await connection.connect()
  await wait_for(lambda: len(server.connections) >= 3)
  await connection.close()

  assert not connection.is_connected
  assert all(dialled.closed_by_client for dialled in server.connections)


async def test_a_stream_that_cannot_be_read_keeps_the_connection(server, monkeypatch):
  # The live host's link stalls for tens of seconds at a time, so stream_info
  # times out on a stream that is perfectly there. Creating it blind would
  # fail on "already in use" and throw a working connection away.
  connection, _, _ = make_connection(JETSTREAM_ENABLED=True)

  class Unreadable:
    async def stream_info(self, name):
      raise TimeoutError

    async def add_stream(self, config):
      raise AssertionError("created blind")

  monkeypatch.setattr(NatsConnection, "js", Unreadable())
  await connection.connect()

  assert connection.is_connected
  assert len(server.connections) == 1
  await connection.close()


# ── Stopping on purpose ────────────────────────────────────────────


async def test_a_deliberate_close_is_final_and_silent(server):
  connection, notifier, _ = make_connection()
  await connection.connect()
  await connection.close()
  await asyncio.sleep(0.1)

  assert len(server.connections) == 1
  assert server.current.closed_by_client
  assert notifier.messages == []


async def test_closing_during_an_outage_ends_it(server):
  connection, _, _ = make_connection()
  await connection.connect()
  server.refuse_login = "Authorization Violation"
  server.current.error("Authorization Violation")
  await wait_for(lambda: len(server.connections) >= 2)

  await asyncio.wait_for(connection.close(), timeout=2.0)
  dialled = len(server.connections)
  await asyncio.sleep(0.1)

  assert len(server.connections) == dialled
  assert all(each.closed_by_client for each in server.connections)


# ── The error chat ─────────────────────────────────────────────────


async def test_a_repeated_outage_error_is_logged_as_error_once(caplog):
  connection, _, _ = make_connection()
  with caplog.at_level("WARNING", logger="ingester.services.nats_service"):
    for _ in range(3):
      await connection._on_error(TimeoutError())
    await connection._on_error(ConnectionRefusedError("refused"))
  assert [record.levelname for record in caplog.records] == [
    "ERROR",
    "WARNING",
    "WARNING",
    "ERROR",
  ]
