"""Shared pinned Node runtime provisioning tests."""

import concurrent.futures
import json
import os
import subprocess

from pathlib import Path

import pytest

from py_pglite import PGliteConfig
from py_pglite import PGliteManager
from py_pglite import ProvisioningError
from py_pglite import provision_dependencies


FAKE_NPM = """#!/usr/bin/env python3
import json
import os
import pathlib
import sys
import time
if '--version' in sys.argv:
    print(os.environ.get('FAKE_NPM_VERSION', '11.0.0'))
    raise SystemExit(0)
root = pathlib.Path.cwd()
with (root.parent / 'installs.log').open('a') as log:
    log.write('install\\n')
mode = os.environ.get('FAKE_NPM_MODE', '')
if mode == 'timeout':
    time.sleep(10)
if mode == 'fail' or (mode == 'partial-once' and not (root.parent / 'failed').exists()):
    (root / 'node_modules').mkdir()
    if mode == 'partial-once':
        (root.parent / 'failed').touch()
    raise SystemExit(2)
for name, version in json.loads((root / 'package.json').read_text())['dependencies'].items():
    path = root / 'node_modules' / name
    path.mkdir(parents=True)
    (path / 'package.json').write_text(json.dumps({'version': version}))
"""
FAKE_NODE = """#!/usr/bin/env python3
import os
print(os.environ.get('FAKE_NODE_VERSION', 'v22.0.0'))
"""


def fake_tools(tmp_path: Path) -> tuple[str, str]:
    npm = tmp_path / "npm"
    node = tmp_path / "node"
    npm.write_text(FAKE_NPM)
    node.write_text(FAKE_NODE)
    npm.chmod(0o755)
    node.chmod(0o755)
    return str(npm), str(node)


def provision(cache: Path, npm: str, node: str, **kwargs: object):
    return provision_dependencies(cache, npm_binary=npm, node_binary=node, **kwargs)


def test_cold_then_offline_reuses_verified_tree(tmp_path: Path, monkeypatch):
    npm, node = fake_tools(tmp_path)
    cache = tmp_path / "cache"
    first = provision(cache, npm, node)
    monkeypatch.setenv("FAKE_NPM_MODE", "fail")
    second = provision(cache, npm, node, offline=True)
    assert first.node_modules == second.node_modules
    assert (cache / "installs.log").read_text().splitlines() == ["install"]
    assert second.receipt["dependencies"]["@electric-sql/pglite"] == "0.5.17"


def test_offline_miss_does_not_invoke_installer(tmp_path: Path):
    npm, node = fake_tools(tmp_path)
    cache = tmp_path / "cache"
    with pytest.raises(ProvisioningError, match="Offline.*miss"):
        provision(cache, npm, node, offline=True)
    assert not (cache / "installs.log").exists()


def test_unknown_provisioning_option_is_rejected(tmp_path: Path):
    npm, node = fake_tools(tmp_path)
    cache = tmp_path / "cache"
    with pytest.raises(TypeError, match="Unknown provisioning option.*retry_count"):
        provision(cache, npm, node, retry_count=1)
    assert not cache.exists()


def test_partial_failure_retries_without_publishing(tmp_path: Path, monkeypatch):
    npm, node = fake_tools(tmp_path)
    cache = tmp_path / "cache"
    monkeypatch.setenv("FAKE_NPM_MODE", "partial-once")
    runtime = provision(cache, npm, node, retries=1)
    assert len((cache / "installs.log").read_text().splitlines()) == 2
    assert runtime.node_modules.is_dir()
    assert not list(cache.glob("*.stage-*"))


def test_timeout_leaves_no_published_runtime(tmp_path: Path, monkeypatch):
    npm, node = fake_tools(tmp_path)
    cache = tmp_path / "cache"
    monkeypatch.setenv("FAKE_NPM_MODE", "timeout")
    with pytest.raises(ProvisioningError, match="timed out"):
        provision(cache, npm, node, timeout=0.2, retries=0)
    assert not list(cache.glob("*/receipt.json"))


def test_corrupt_cache_is_rejected_without_harming_peer(tmp_path: Path):
    npm, node = fake_tools(tmp_path)
    cache = tmp_path / "cache"
    runtime = provision(cache, npm, node)
    peer_file = runtime.node_modules / "@electric-sql/pglite/package.json"
    peer_file.chmod(0o644)
    peer_file.write_text('{"version":"0.0.0"}')
    with pytest.raises(ProvisioningError, match="Corrupt"):
        provision(cache, npm, node)
    assert peer_file.exists()


def test_incomplete_cache_is_rebuilt(tmp_path: Path):
    npm, node = fake_tools(tmp_path)
    cache = tmp_path / "cache"
    with pytest.raises(ProvisioningError, match="miss") as error:
        provision(cache, npm, node, offline=True)
    key = str(error.value).rsplit(" ", 1)[-1]
    partial = cache / key
    (partial / "node_modules").mkdir(parents=True)

    runtime = provision(cache, npm, node)

    assert runtime.key == key
    assert (partial / "receipt.json").is_file()


def test_platform_change_invalidates_cache(tmp_path: Path, monkeypatch):
    npm, node = fake_tools(tmp_path)
    cache = tmp_path / "cache"
    provision(cache, npm, node)
    monkeypatch.setattr("py_pglite.provisioning.platform.machine", lambda: "other")
    with pytest.raises(ProvisioningError, match="Offline.*miss"):
        provision(cache, npm, node, offline=True)


def test_runtime_and_installer_versions_change_key(tmp_path: Path, monkeypatch):
    npm, node = fake_tools(tmp_path)
    cache = tmp_path / "cache"
    first = provision(cache, npm, node)
    monkeypatch.setenv("FAKE_NODE_VERSION", "v23.0.0")
    with pytest.raises(ProvisioningError, match="Offline.*miss"):
        provision(cache, npm, node, offline=True)
    monkeypatch.delenv("FAKE_NODE_VERSION")
    monkeypatch.setenv("FAKE_NPM_VERSION", "12.0.0")
    second = provision(cache, npm, node)
    assert first.key != second.key


def test_parallel_cold_provisioning_installs_once(tmp_path: Path):
    npm, node = fake_tools(tmp_path)
    cache = tmp_path / "cache"
    with concurrent.futures.ProcessPoolExecutor(max_workers=4) as pool:
        results = list(pool.map(provision, [cache] * 4, [npm] * 4, [node] * 4))
    assert len({result.key for result in results}) == 1
    assert (cache / "installs.log").read_text().splitlines() == ["install"]


def test_manager_uses_private_workdir_and_never_changes_cwd(
    tmp_path: Path, monkeypatch
):
    npm, node = fake_tools(tmp_path)
    cache = tmp_path / "cache"
    runtime = provision(cache, npm, node)
    work = tmp_path / "server"
    config = PGliteConfig(
        work_dir=work,
        socket_path=str(tmp_path / ".s.PGSQL.5432"),
        dependency_cache_dir=cache,
        dependency_offline=True,
        npm_binary=npm,
        node_binary=node,
    )
    manager = PGliteManager(config)
    before = Path.cwd()
    monkeypatch.setattr(manager, "_setup_work_dir", lambda: work)
    work.mkdir()
    manager._install_dependencies(work)
    assert Path.cwd() == before
    assert (work / "node_modules").resolve() == runtime.node_modules
    assert not (tmp_path / "installs.log").exists()


def test_external_modules_are_rejected(tmp_path: Path):
    npm, node = fake_tools(tmp_path)
    cache = tmp_path / "cache"
    work = tmp_path / "server"
    work.mkdir()
    (work / "node_modules").mkdir()
    manager = PGliteManager(
        PGliteConfig(
            work_dir=work,
            dependency_cache_dir=cache,
            npm_binary=npm,
            node_binary=node,
        )
    )
    with pytest.raises(ProvisioningError, match="Unverified external"):
        manager._install_dependencies(work)


def test_stale_manager_script_is_rejected(tmp_path: Path):
    script = tmp_path / "pglite_manager.js"
    script.write_text("// old bridge")
    manager = PGliteManager(PGliteConfig(work_dir=tmp_path))
    with pytest.raises(ProvisioningError, match="Incompatible PGlite manager"):
        manager._setup_work_dir()


def test_incompatible_work_manifest_rejected_before_install(tmp_path: Path):
    work = tmp_path / "server"
    work.mkdir()
    (work / "package.json").write_text('{"dependencies": {}}')
    manager = PGliteManager(PGliteConfig(work_dir=work))
    with pytest.raises(ProvisioningError, match="Incompatible package manifest"):
        manager._install_dependencies(work)
