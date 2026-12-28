"""Own one private PGlite listener across non-overlapping test setups.

Consumers choose the backend and supply a driver probe. Engines and schema
policy stay inside the lease, so the worker owns no event-loop-bound objects.
"""

from __future__ import annotations

import asyncio
import tempfile
import threading
import warnings

from collections.abc import AsyncIterator
from collections.abc import Awaitable
from collections.abc import Callable
from collections.abc import Iterator
from contextlib import ExitStack
from contextlib import asynccontextmanager
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path

from py_pglite.config import PGliteConfig
from py_pglite.manager import PGliteManager


class WorkerCrashedError(RuntimeError):
    """A previously verified child died before the next setup."""


@dataclass(frozen=True)
class Endpoint:
    """Identity of one verified listener, valid until its owner retires it."""

    directory: Path
    generation: int
    pid: int

    @property
    def socket_path(self) -> Path:
        """Return the standard PostgreSQL Unix socket in the private directory."""
        return self.directory / ".s.PGSQL.5432"


Probe = Callable[[Endpoint], Awaitable[None]]


@dataclass(kw_only=True, eq=False, repr=False)
class WorkerDatabase:
    """Own one worker or ephemeral database with exclusive setup leases.

    Await start during collection or acquire lazily. Hold a lease until all
    connections are disposed. A checkout consumes one setup even if the caller
    fails. Close the worker after the last lease. None disables recycling.
    """

    probe: Probe
    health_probe: Probe | None = None
    recover_before_checkout: bool = False
    recycle_after: int | None = 400
    config_factory: Callable[..., PGliteConfig] = PGliteConfig
    manager_factory: Callable[[PGliteConfig], PGliteManager] = PGliteManager

    def __post_init__(self) -> None:
        if self.recycle_after is not None and self.recycle_after < 1:
            raise ValueError("recycle_after must be positive or None")
        self._lock = threading.Lock()
        self._resources = ExitStack()
        self._closed = False
        self._manager: PGliteManager | None = None
        self._endpoint: Endpoint | None = None
        self._uses = 0
        self.starts = 0
        self.recycles = 0
        self.crashes = 0
        self.health_failures = 0

    @property
    def endpoint(self) -> Endpoint | None:
        """Return the last verified endpoint for diagnostics."""
        return self._endpoint

    @contextmanager
    def _exclusive(self) -> Iterator[None]:
        """Reject overlap even across threads or independent event loops."""
        if not self._lock.acquire(blocking=False):
            raise RuntimeError("worker database is busy")
        try:
            yield
        finally:
            self._lock.release()

    async def start(self) -> Endpoint:
        """Prime the listener without consuming the first setup."""
        with self._exclusive():
            return await self._ready(checkout=False)

    @asynccontextmanager
    async def lease(self) -> AsyncIterator[Endpoint]:
        """Keep the selected generation alive for exactly one setup and body."""
        with self._exclusive():
            endpoint = await self._ready(checkout=True)
            self._uses += 1
            yield endpoint

    async def _ready(self, *, checkout: bool) -> Endpoint:
        if self._closed:
            raise RuntimeError("worker database is closed")
        if self._manager is None or self._endpoint is None:
            return await self._launch()
        if not checkout:
            self._verify_process(self._manager)
            return self._endpoint
        if await self._reusable(self._manager, self._endpoint):
            return self._endpoint
        return await self._launch()

    async def _reusable(self, manager: PGliteManager, endpoint: Endpoint) -> bool:
        """Recover once at the checkout boundary, never around a test body."""
        try:
            self._verify_process(manager)
            if self._budget_exhausted():
                self._retire()
                self.recycles += 1
                return False
            if self.health_probe is not None:
                await self._check_health(endpoint, self.health_probe)
        except Exception as error:
            if not self.recover_before_checkout or self._endpoint is not None:
                raise
            warnings.warn(
                f"replacing unhealthy worker before checkout: {error}",
                RuntimeWarning,
                stacklevel=3,
            )
            return False
        return True

    def _budget_exhausted(self) -> bool:
        """Count failed test setups as well as successful ones."""
        return self.recycle_after is not None and self._uses >= self.recycle_after

    def _verify_process(self, manager: PGliteManager) -> None:
        """Report an unexpected exit even at the planned recycling boundary."""
        if not manager.is_running():
            self.crashes += 1
            self._retire()
            raise WorkerCrashedError("worker exited before checkout")

    async def _check_health(self, endpoint: Endpoint, probe: Probe) -> None:
        """Invalidate an unhealthy generation without replaying the caller."""
        try:
            await probe(endpoint)
        except BaseException:
            self.health_failures += 1
            self._retire()
            raise

    async def _launch(self) -> Endpoint:
        """Publish only after startup and the consumer's readiness probe."""
        with ExitStack() as stack:
            directory = Path(
                stack.enter_context(tempfile.TemporaryDirectory(prefix="ph-"))
            )
            config = self.config_factory(
                socket_path=str(directory / ".s.PGSQL.5432"),
                work_dir=directory / "server",
            )
            manager = self.manager_factory(config)
            stack.callback(manager.stop)
            await _start_owned(manager)
            if manager.process is None or not manager.is_running():
                raise WorkerCrashedError("worker exited during startup")
            endpoint = Endpoint(directory, self.starts + 1, manager.process.pid)
            await self.probe(endpoint)
            if not manager.is_running():
                raise WorkerCrashedError("worker exited during readiness probe")
            self._resources = stack.pop_all()
        self._manager = manager
        self._endpoint = endpoint
        self.starts += 1
        return endpoint

    def _retire(self) -> None:
        self._resources.close()
        self._manager = None
        self._endpoint = None
        self._uses = 0

    def close(self) -> None:
        """Stop only this worker's child, after all engines have been disposed."""
        with self._exclusive():
            self._closed = True
            self._retire()


async def _start_owned(manager: PGliteManager) -> None:
    """Join an in-progress spawn before cancellation unwinds its owner."""
    launch = asyncio.create_task(asyncio.to_thread(manager.start))
    try:
        await asyncio.shield(launch)
    except asyncio.CancelledError:
        # Cancelling to_thread cannot stop the synchronous launcher. A late
        # spawn would outlive its ExitStack if cleanup ran before it finished.
        while not launch.done():
            try:
                await asyncio.shield(launch)
            except asyncio.CancelledError:
                continue
            except Exception:
                break
        if not launch.cancelled():
            launch.exception()
        raise
