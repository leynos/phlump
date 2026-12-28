# Reusing PGlite in test workers

Use one `py_pglite.worker.WorkerDatabase` per pytest worker. Each generation
owns a child process, private directory and Unix listener. A worker can
start during collection or at its first lease. No engine or event loop is
retained between leases. The caller chooses the backend, resets its schema,
owns its pools and decides which fixtures trigger collection-time startup.

For example, an asyncpg fixture can use a shared verified cache and a fresh
connection per setup. Install the asyncpg extra and configure pytest-asyncio.

```python
from functools import partial

import asyncpg
import pytest
import pytest_asyncio

from py_pglite import PGliteConfig, provision_dependencies
from py_pglite.worker import WorkerDatabase


async def connect(endpoint):
    return await asyncpg.connect(
        host=str(endpoint.directory), port=5432, user="postgres",
        database="postgres", statement_cache_size=0,
    )


async def verify(endpoint):
    for _ in range(2):
        connection = await connect(endpoint)
        try:
            assert await connection.fetchval("SELECT 1") == 1
        finally:
            connection.terminate()


@pytest.fixture(scope="session")
def worker():
    provision_dependencies()
    owner = WorkerDatabase(
        probe=verify,
        config_factory=partial(PGliteConfig, dependency_offline=True),
    )
    try:
        yield owner
    finally:
        owner.close()


@pytest_asyncio.fixture
async def database(worker):
    async with worker.lease() as endpoint:
        connection = await connect(endpoint)
        try:
            # Run the application's migrations or reset here.
            yield connection
        finally:
            connection.terminate()
```

- Await `start()` to prime the owner without consuming a setup. The manager
  waits for the socket. The supplied probe must verify actual SQL and close
  all its connections before the endpoint becomes available. A launch or
  probe failure cleans up the unpublished generation. Cancellation waits for
  any in-progress spawn so it cannot leave a late child behind.
- Only one lease may be active. Overlapping startup, checkout and shutdown
  fail immediately. Dispose engines inside the lease, including on failure.
  Count a setup even if migration or the test fails. Never retain a URL
  across replacements without updating its socket directory.
- The next checkout after 400 setups stops the old server before starting
  and probing a new one. Set `recycle_after` to another positive count, or
  `None` for an explicitly unbounded lifetime. Create a separate owner with
  its own lease for ephemeral runtime tests. Closing an idle owner is final
  and idempotent.
- An unexpected exit raises `WorkerCrashedError` and increments `crashes`.
  An optional `health_probe` checks reused endpoints. With
  `recover_before_checkout=True` a dead or unhealthy generation can be
  replaced once before yielding, with a warning. Initial launch failures,
  cancellation and test failures propagate. Inspect `starts`, `recycles`,
  `health_failures` and `crashes` separately.
- For SQLAlchemy with psycopg, disable automatic preparation with
  `connect_args={"prepare_threshold": None}`. Use loop-local engines and
  dispose them before lease exit. The async SQLAlchemy manager's
  `restart()` must now be awaited so that it disposes its engine and stops
  its child before replacement. The async manager now shares a process owner
  with the synchronous manager and no longer subclasses `PGliteManager`.
  Use real PostgreSQL for independent sessions
  and concurrent writers.

## Sustained schema reset measurements

On Linux x86-64 with Node 26.13.0, npm 11.20.0 and Python 3.13.11, each
cycle recreated the public schema and twelve tables with primary keys,
unique constraints, JSONB columns and one row each. Both engines completed
2,100 cycles. The engine-only experiment recreates the database in the same
process. RSS is the process high-water mark in KiB. Heap and array buffer
columns show maximum sampled bytes at cycle one and every 100 cycles.

| Engine | Budget | Median ms | p95 ms | Peak RSS KiB | JS heap | Array buffers |
|---|---:|---:|---:|---:|---:|---:|
| 0.3.3 | unlimited | 53.19 | 75.44 | 1492732 | 72437008 | 895990848 |
| 0.3.3 | 400 | 45.29 | 63.43 | 917640 | 49782200 | 297054023 |
| 0.5.17 | unlimited | 50.10 | 78.45 | 1665476 | 99706920 | 969948400 |
| 0.5.17 | 400 | 41.20 | 59.22 | 916348 | 54077344 | 263506413 |

The smaller workload did not reproduce the previously reported exhaustion
near 2,000 resets. The memory growth on both versions supports retaining
the conservative 400-setup bound. This comparison does not establish an
optimal threshold. Host load varied throughout the runs.

Run from the repository root with a fresh absolute directory in `ROOT`
and an environment containing the development and asyncpg dependencies.

```sh
for version in 0.3.3 0.5.17; do
  npm install --prefix "$ROOT/$version" --ignore-scripts --save-exact "@electric-sql/pglite@$version"
  for budget in 0 400; do
    node benchmarks/schema-reset.mjs "$ROOT/$version" 2100 "$budget"
  done
done
python benchmarks/worker_load.py
```

The Python benchmark uses the pinned runtime, one fresh asyncpg connection
per cycle and two parallel workers. Every checkout checks the child count.
Failure to reconnect, read committed data or reap a child aborts the run.
The initial bridge run stalled in asyncpg graceful close after a successful
probe. Using explicit client termination, the same policy as Ghillie, each
worker completed 2,100 setups, six starts and five planned replacements.
There were no crashes, reconnect errors or leaked children. All twelve children
stopped gracefully. Under concurrent build load, peak sampled child RSS
was 733,327,360 and 772,710,400 bytes. Median cycle times were 90.06 and
93.00 ms, with p95 of 352.97 and 358.72 ms. Start and first probe took
5.37 to 12.07 seconds including cached dependency verification.
