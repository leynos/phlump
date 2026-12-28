"""Worker ownership, cancellation and checkout boundaries without a Node dependency."""

import asyncio

from itertools import product
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from py_pglite.worker import WorkerCrashedError
from py_pglite.worker import WorkerDatabase


class Server:
    """A private child with observable cleanup and injectable launch failure."""

    def __init__(self, config):
        self.directory = Path(config.socket_path).parent
        self.process = None
        self.stops = 0

    def start(self):
        assert self.directory.is_dir()
        self.process = SimpleNamespace(pid=123)

    def stop(self):
        self.stops += 1
        self.process = None

    def is_running(self):
        return self.process is not None


@pytest.fixture
def servers():
    return []


@pytest.fixture
def factory(servers):
    def make(config):
        server = Server(config)
        servers.append(server)
        return server

    return make


async def test_recycles_only_between_setups(factory, servers):
    probe, health = AsyncMock(), AsyncMock()
    db = WorkerDatabase(
        probe=probe, health_probe=health, manager_factory=factory, recycle_after=2
    )
    first = await db.start()
    assert first.socket_path == first.directory / ".s.PGSQL.5432"
    for _ in range(2):
        async with db.lease() as current:
            assert current == first
            with pytest.raises(RuntimeError, match="busy"):
                db.close()
            with pytest.raises(RuntimeError, match="busy"):
                async with db.lease():
                    pytest.fail("admitted a second user")
    async with db.lease() as new:
        assert new.directory != first.directory and not first.directory.exists()
        assert (new.generation, db.starts, db.recycles, db.crashes) == (2, 2, 1, 0)
    db.close()
    db.close()
    assert not new.directory.exists()
    assert [s.stops for s in servers] == [1, 1]
    assert probe.await_count == health.await_count == 2
    with pytest.raises(RuntimeError, match="closed"):
        await db.start()


async def test_crash_is_reported_and_next_setup_can_recover(factory, servers):
    db = WorkerDatabase(probe=AsyncMock(), manager_factory=factory)
    await db.start()
    servers[0].process = None
    with pytest.raises(WorkerCrashedError):
        async with db.lease():
            pytest.fail("a crash must be visible")
    assert db.crashes == 1
    async with db.lease() as ep:
        assert ep.generation == 2 and db.recycles == 0
    db.close()


async def test_failed_body_is_not_replayed(factory):
    db = WorkerDatabase(probe=AsyncMock(), manager_factory=factory, recycle_after=1)
    with pytest.raises(LookupError):
        async with db.lease():
            raise LookupError
    assert db.starts == 1
    async with db.lease() as next_database:
        assert next_database.generation == 2
    db.close()


@pytest.mark.parametrize("error", [OSError, asyncio.CancelledError])
async def test_failed_probe_never_publishes_endpoint(factory, servers, error):
    db = WorkerDatabase(probe=AsyncMock(side_effect=error), manager_factory=factory)
    with pytest.raises(error):
        await db.start()
    assert db.endpoint is None and servers[0].stops == 1
    assert not servers[0].directory.exists()
    db.close()


def test_ephemeral_lifetime_across_event_loops(factory):
    db = WorkerDatabase(probe=AsyncMock(), manager_factory=factory, recycle_after=None)

    async def setup():
        async with db.lease() as ep:
            return ep

    assert asyncio.run(setup()) == asyncio.run(setup())
    db.close()


def test_invalid_budget():
    with pytest.raises(ValueError):
        WorkerDatabase(probe=AsyncMock(), recycle_after=0)


async def test_cancel_during_spawn_joins_before_cleanup(servers):
    import threading

    entered, release = threading.Event(), threading.Event()

    class Delayed(Server):
        def start(self):
            entered.set()
            assert release.wait(5)
            super().start()

    def create(config):
        servers.append(Delayed(config))
        return servers[-1]

    db = WorkerDatabase(probe=AsyncMock(), manager_factory=create)
    launch = asyncio.create_task(db.start())
    assert await asyncio.to_thread(entered.wait, 5)
    launch.cancel()
    await asyncio.sleep(0)
    launch.cancel()
    release.set()
    with pytest.raises(asyncio.CancelledError):
        await launch
    assert db.endpoint is None and servers[0].stops == 1
    assert not servers[0].is_running()


async def test_health_failure_invalidates_generation(factory):
    health = AsyncMock(side_effect=ConnectionError)
    db = WorkerDatabase(probe=AsyncMock(), health_probe=health, manager_factory=factory)
    first = await db.start()
    with pytest.raises(ConnectionError):
        async with db.lease():
            pytest.fail("an unhealthy endpoint must not reach the test")
    assert not first.directory.exists()
    async with db.lease() as second:
        assert second.generation == 2
    db.close()


async def test_failed_launch_cleans_partial_child(servers):
    class Failed(Server):
        def start(self):
            super().start()
            raise OSError("failed after spawn")

    def create(config):
        servers.append(Failed(config))
        return servers[-1]

    db = WorkerDatabase(probe=AsyncMock(), manager_factory=create)
    with pytest.raises(OSError, match="after spawn"):
        await db.start()
    assert db.endpoint is None and servers[0].stops == 1
    assert not servers[0].directory.exists()


async def _checkout(db, action):
    """Exercise both collection-time primes and lazy leases."""
    if action != "use":
        return await db.start()
    async with db.lease() as endpoint:
        return endpoint


@pytest.mark.parametrize("history", list(product(("prime", "use", "crash"), repeat=4)))
async def test_short_checkout_history(factory, servers, history):
    db = WorkerDatabase(probe=AsyncMock(), manager_factory=factory, recycle_after=2)
    live = False
    uses = generations = 0
    for action in history:
        if action == "crash" and live:
            servers[-1].process = None
            with pytest.raises(WorkerCrashedError):
                await db.start()
            live = False
            continue
        at_limit = action == "use" and uses == 2
        if not live or at_limit:
            live = True
            uses = 0
            generations += 1
        endpoint = await _checkout(db, action)
        uses += int(action == "use")
        assert endpoint.generation == generations
    db.close()
    assert [server.stops for server in servers] == [1] * generations


@pytest.mark.parametrize("failure", ["exit", "unhealthy"])
async def test_optional_repair_before_checkout_only(factory, servers, failure):
    health = AsyncMock(side_effect=ConnectionError)
    db = WorkerDatabase(
        probe=AsyncMock(),
        health_probe=health,
        recover_before_checkout=True,
        manager_factory=factory,
    )
    await db.start()
    if failure == "exit":
        servers[0].process = None
    with pytest.warns(RuntimeWarning, match="replacing"):
        async with db.lease() as endpoint:
            assert endpoint.generation == 2
    assert db.starts == 2 and db.recycles == 0
    assert db.crashes == int(failure == "exit")
    assert db.health_failures == int(failure == "unhealthy")
    db.close()
