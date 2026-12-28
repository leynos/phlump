"""Measure two real, isolated workers. Any reconnect or SQL failure aborts the run."""

import asyncio
import json
import statistics

from concurrent.futures import ProcessPoolExecutor
from functools import partial
from time import perf_counter

import asyncpg
import psutil

from py_pglite import PGliteConfig
from py_pglite import provision_dependencies
from py_pglite.worker import WorkerDatabase


RESET = "DROP SCHEMA public CASCADE; CREATE SCHEMA public;" + "".join(
    f"CREATE TABLE t{i} (k integer PRIMARY KEY, slug text NOT NULL UNIQUE, payload jsonb);"
    f"INSERT INTO t{i} VALUES (1,'cycle','{{}}');"
    for i in range(12)
)


async def connect(endpoint):
    return await asyncpg.connect(
        host=str(endpoint.directory),
        port=5432,
        user="postgres",
        database="postgres",
        timeout=10,
        command_timeout=30,
    )


async def probe(endpoint):
    connection = await connect(endpoint)
    try:
        if await connection.fetchval("SELECT 1") != 1:
            raise RuntimeError("failed readiness query")
    finally:
        connection.terminate()


async def reset_schema(endpoint):
    before = perf_counter()
    connection = await connect(endpoint)
    try:
        await connection.execute(RESET)
        if await connection.fetchval("SELECT slug FROM t11") != "cycle":
            raise RuntimeError("schema did not reset")
    finally:
        connection.terminate()
    return perf_counter() - before


async def measure(worker):
    db = WorkerDatabase(
        probe=probe, config_factory=partial(PGliteConfig, dependency_offline=True)
    )
    latencies, startups, children = [], [], []
    peak = 0
    try:
        for _ in range(2100):
            started = perf_counter()
            async with db.lease() as endpoint:
                if len(children) < endpoint.generation:
                    startups.append(perf_counter() - started)
                    children.append(psutil.Process(endpoint.pid))
                if sum(child.is_running() for child in children) != 1:
                    raise RuntimeError("unexpected live process count")
                latencies.append(await reset_schema(endpoint))
                peak = max(peak, children[-1].memory_info().rss)
    finally:
        db.close()
    if any(child.is_running() for child in children):
        raise RuntimeError("leaked child")
    return {
        "worker": worker,
        "setups": len(latencies),
        "rss_bytes": peak,
        "start_seconds": startups,
        "median_seconds": statistics.median(latencies),
        "p95_seconds": statistics.quantiles(latencies, n=20)[-1],
        "recycles": db.recycles,
        "crashes": db.crashes,
    }


def run(worker):
    return asyncio.run(measure(worker))


if __name__ == "__main__":
    print(provision_dependencies().key, flush=True)  # noqa: T201
    with ProcessPoolExecutor(max_workers=2) as pool:
        for result in pool.map(run, range(2)):
            print(json.dumps(result), flush=True)  # noqa: T201
