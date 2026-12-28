"""Exercise the Phlump provisioner with explicit tools and disposable caches."""

import argparse
import asyncio
import hashlib
import json
import os
import platform
import re
import subprocess
import tempfile

from concurrent.futures import ThreadPoolExecutor
from functools import partial
from importlib.resources import files
from pathlib import Path
from time import perf_counter

import asyncpg
import psutil

from py_pglite import PGliteConfig
from py_pglite import provision_dependencies
from py_pglite.provisioning import ProvisioningError
from py_pglite.worker import WorkerDatabase


HERE = Path(__file__).resolve().parent
LOCK = files("py_pglite").joinpath("node/package-lock.json")
MANIFEST = files("py_pglite").joinpath("node/package.json")
MODES = {
    "npm-node": ("npm", "node"),
    "bun-node": (HERE / "bun-ci", "node"),
    "bun-bun": (HERE / "bun-ci", HERE / "bun-runtime"),
}


def verify_tools(mode):
    """Refuse comparisons made with a different toolchain."""
    installer, runtime = MODES[mode]
    bun_lock_hash = hashlib.sha256((HERE / "bun.lock").read_bytes()).hexdigest()
    expected = {
        "npm-node": ("11.20.0", "v26.13.0"),
        "bun-node": (f"bun-1.4.3-{bun_lock_hash}", "v26.13.0"),
        "bun-bun": (f"bun-1.4.3-{bun_lock_hash}", "bun-1.4.3"),
    }[mode]
    for binary, version in zip((installer, runtime), expected, strict=True):
        actual = subprocess.run(
            [str(binary), "--version"],
            check=True,
            capture_output=True,
            text=True,
            timeout=5,
        ).stdout.strip()
        if actual != version:
            raise RuntimeError(f"{binary} version changed: {actual} != {version}")


def verify_lock_parity():
    """Require identical transitive versions and integrity hashes."""
    manifest = json.loads(MANIFEST.read_text())
    npm_packages = json.loads(LOCK.read_text())["packages"]
    expected = {
        path.removeprefix("node_modules/"): (item["version"], item["integrity"])
        for path, item in npm_packages.items()
        if path
    }
    bun_lock = (HERE / "bun.lock").read_text()
    pattern = re.compile(
        r'^\s+"(?P<name>@electric-sql/[^"]+)": '
        r'\["(?P=name)@(?P<version>[^"]+)",.*'
        r'"(?P<integrity>sha512-[^"]+)"\],?\s*$',
        re.MULTILINE,
    )
    actual = {
        name: (version, integrity)
        for name, version, integrity in pattern.findall(bun_lock)
    }
    if actual != expected:
        raise RuntimeError("Bun lockfile differs from pinned npm resolution")
    for name, version in manifest["dependencies"].items():
        if expected[name][0] != version:
            raise RuntimeError(f"manifest/lock version mismatch: {name}")


def verify(modules):
    packages = json.loads(LOCK.read_text())["packages"]
    expected = {path: item["version"] for path, item in packages.items() if path}
    actual = {
        str(path.parent.relative_to(modules.parent)): json.loads(path.read_text())[
            "version"
        ]
        for path in modules.rglob("package.json")
    }
    if expected != actual:
        raise RuntimeError(f"dependency drift: {actual}")


def timed(data, label, operation):
    start = perf_counter()
    result = operation()
    data[label] = round(perf_counter() - start, 5)
    return result


def reject_offline_miss(install, root, data):
    """Prove an empty cache cannot trigger an implicit installer run."""
    try:
        install(root / "cold", offline=True)
    except ProvisioningError as error:
        if "Offline" not in str(error):
            raise
        data["offline_miss"] = "rejected"
    else:
        raise RuntimeError("offline miss unexpectedly succeeded")


def provision(root, tools, data):
    install = partial(provision_dependencies, retries=0, **tools)
    reject_offline_miss(install, root, data)
    runtime = timed(data, "cold", lambda: install(root / "cold"))
    verify(runtime.node_modules)
    data["key"] = runtime.key
    timed(data, "warm", lambda: install(root / "cold"))
    timed(data, "offline", lambda: install(root / "cold", offline=True))
    (root / "partial" / runtime.key / "node_modules").mkdir(parents=True)
    verify(timed(data, "repair", lambda: install(root / "partial")).node_modules)
    with ThreadPoolExecutor(max_workers=4) as pool:
        entries = timed(
            data, "parallel", lambda: list(pool.map(install, [root / "parallel"] * 4))
        )
    if any(item.key != runtime.key for item in entries):
        raise RuntimeError("concurrent installs disagree")
    return runtime


async def query(endpoint):
    connection = await asyncpg.connect(
        host=str(endpoint.directory),
        port=5432,
        user="postgres",
        database="postgres",
        statement_cache_size=0,
        timeout=10,
        command_timeout=15,
    )
    try:
        return await connection.fetchval("SELECT 1")
    finally:
        connection.terminate()


async def exercise(root, tools, data):
    async def ready(endpoint):
        if await query(endpoint) != 1:
            raise RuntimeError("first query failed")
        process = psutil.Process(endpoint.pid)
        data["runtime"] = Path(process.exe()).name
        data["rss"] = process.memory_info().rss

    db = WorkerDatabase(
        probe=ready,
        config_factory=partial(
            PGliteConfig,
            dependency_cache_dir=root / "cold",
            dependency_offline=True,
            **tools,
        ),
    )
    started = perf_counter()
    try:
        await db.start()
        data["first_query"] = perf_counter() - started
        if data["runtime"] != data["mode"].split("-")[-1]:
            raise RuntimeError("unexpected executable")
    finally:
        db.close()


def run(mode, root):
    verify_tools(mode)
    installer, runtime = MODES[mode]
    tools = {"npm_binary": str(installer), "node_binary": str(runtime)}
    os.environ.update(
        npm_config_cache=str(root / "npm"), BUN_INSTALL_CACHE_DIR=str(root / "bun")
    )
    data = {
        "mode": mode,
        "platform": platform.platform(),
        "cpus": len(os.sched_getaffinity(0)),
    }
    entry = provision(root, tools, data)
    data.update(
        {key: entry.receipt[key] for key in ("installer", "platform", "architecture")}
    )
    data["runtime_version"] = entry.receipt["runtime"]
    asyncio.run(exercise(root, tools, data))
    return data


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--mode", choices=MODES, action="append")
    args = parser.parse_args()
    if args.repeats < 1:
        parser.error("--repeats must be positive")
    verify_lock_parity()
    for repeat in range(args.repeats):
        for mode in args.mode or MODES:
            with tempfile.TemporaryDirectory() as temp:
                data = run(mode, Path(temp))
                data["repeat"] = repeat + 1
                print(json.dumps(data), flush=True)  # noqa: T201
