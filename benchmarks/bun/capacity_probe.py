"""Classify Bun socket capacity without changing the conformance test."""

import argparse
import asyncio
import json
import socket
import tempfile
import time

from dataclasses import dataclass
from pathlib import Path

import asyncpg
import psutil

from compare import MODES

from py_pglite import PGliteConfig
from py_pglite import PGliteManager
from py_pglite import provision_dependencies


@dataclass(frozen=True)
class CapacityCase:
    """One measured installer, transport, client load and cache combination."""

    mode: str
    transport: str
    count: int
    cache_root: Path
    settle_seconds: float


def available_tcp_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
        listener.bind(("127.0.0.1", 0))
        return int(listener.getsockname()[1])


async def _query_connections(
    connections: list[asyncpg.Connection],
) -> tuple[int, list[BaseException]]:
    if not connections:
        return 0, []
    results = await asyncio.gather(
        *(
            connection.fetchval("SELECT $1::integer", index)
            for index, connection in enumerate(connections)
        ),
        return_exceptions=True,
    )
    return (
        sum(isinstance(item, int) for item in results),
        [item for item in results if isinstance(item, BaseException)],
    )


async def probe(config: PGliteConfig, count: int) -> dict[str, object]:
    attempts = await asyncio.gather(
        *(
            asyncpg.connect(
                config.get_asyncpg_uri(),
                ssl=False,
                timeout=10,
                command_timeout=10,
            )
            for _ in range(count)
        ),
        return_exceptions=True,
    )
    connections = [item for item in attempts if isinstance(item, asyncpg.Connection)]
    errors = [item for item in attempts if isinstance(item, BaseException)]
    try:
        queried, query_errors = await _query_connections(connections)
        errors.extend(query_errors)
    finally:
        await asyncio.gather(
            *(connection.close() for connection in connections),
            return_exceptions=True,
        )
    return {
        "connected": len(connections),
        "queried": queried,
        "errors": sorted(
            {f"{type(error).__name__}: {error}"[:240] for error in errors}
        ),
    }


def run(case: CapacityCase) -> dict[str, object]:
    installer, runtime_binary = MODES[case.mode]
    tools = {"npm_binary": str(installer), "node_binary": str(runtime_binary)}
    runtime = provision_dependencies(case.cache_root, offline=True, **tools)
    with tempfile.TemporaryDirectory(prefix="phlump-cap-") as temp:
        root = Path(temp)
        config = PGliteConfig(
            socket_path=str(root / ".s.PGSQL.5432"),
            work_dir=root / "server",
            use_tcp=case.transport == "tcp",
            tcp_port=available_tcp_port() if case.transport == "tcp" else 5432,
            dependency_cache_dir=case.cache_root,
            dependency_offline=True,
            **tools,
        )
        with PGliteManager(config) as manager:
            executable = Path(psutil.Process(manager.process.pid).exe()).name
            if executable != case.mode.split("-")[-1]:
                raise RuntimeError(f"unexpected runtime executable: {executable}")
            time.sleep(case.settle_seconds)
            result = asyncio.run(probe(config, case.count))
        return {
            "mode": case.mode,
            "transport": case.transport,
            "count": case.count,
            "settle_seconds": case.settle_seconds,
            "runtime": executable,
            "cache_key": runtime.key,
            **result,
        }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode", choices=MODES, default="bun-bun")
    parser.add_argument("--transport", choices=("unix", "tcp"), default="unix")
    parser.add_argument("--count", type=int, action="append", required=True)
    parser.add_argument("--cache-root", type=Path, required=True)
    parser.add_argument("--settle-seconds", type=float, default=0)
    args = parser.parse_args()
    if args.settle_seconds < 0:
        parser.error("--settle-seconds cannot be negative")
    for count in args.count:
        if not 1 <= count <= 32:
            parser.error("--count must be between 1 and 32")
        print(  # noqa: T201
            json.dumps(
                run(
                    CapacityCase(
                        args.mode,
                        args.transport,
                        count,
                        args.cache_root,
                        args.settle_seconds,
                    )
                )
            ),
            flush=True,
        )
