"""Exercise the public provisioning contract before a server can start."""

import json
import sys

from importlib import import_module
from importlib.resources import files
from pathlib import Path
from unittest.mock import patch

import pytest

from test_provisioning import fake_tools

from py_pglite import PGliteConfig
from py_pglite import PGliteManager
from py_pglite import ProvisioningError
from py_pglite import provision_dependencies


def test_core_install_can_prime_a_cache_without_database_extras(tmp_path: Path) -> None:
    """Pre-provisioning workers must not need a client, ORM or framework."""
    npm, node = fake_tools(tmp_path)
    cache = tmp_path / "cache"
    optional = ("asyncpg", "psycopg", "django", "sqlalchemy", "sqlmodel", "fastapi")
    # Pytest has already imported the package through its plugin. Exercise the
    # first import a user of the base distribution sees, then restore the plugin.
    with patch.dict(sys.modules, dict.fromkeys(optional)):
        for name in tuple(sys.modules):
            if name == "py_pglite" or name.startswith("py_pglite."):
                del sys.modules[name]
        core = import_module("py_pglite")
        runtime = core.provision_dependencies(cache, npm_binary=npm, node_binary=node)
        assert isinstance(runtime, core.ProvisionedRuntime)
        assert runtime.node_modules.is_dir()

    # A separately imported consumer must be able to verify that receipt.
    reused = provision_dependencies(
        cache, offline=True, npm_binary=npm, node_binary=node
    )
    assert reused.receipt == runtime.receipt
    assert (cache / "installs.log").read_text().splitlines() == ["install"]


@pytest.mark.parametrize(
    ("option", "value"),
    [
        ("dependency_install_timeout", 0),
        ("dependency_install_retries", -1),
        ("npm_binary", ""),
        ("node_binary", ""),
    ],
)
def test_invalid_manager_controls_name_the_option(option: str, value: object) -> None:
    """Misconfigured managers fail before they run external tools."""
    with pytest.raises(ValueError, match=option):
        PGliteConfig(**{option: value})


@pytest.mark.parametrize(
    "options", [{"timeout": 0}, {"lock_timeout": 0}, {"retries": -1}]
)
def test_invalid_budgets_leave_cache_untouched(tmp_path: Path, options: dict) -> None:
    """A rejected budget cannot start an install or take a writer lock."""
    cache = tmp_path / "cache"
    with pytest.raises(ValueError, match="positive"):
        provision_dependencies(cache, **options)
    assert not cache.exists()


def test_missing_installer_is_identified_before_cache_use(tmp_path: Path) -> None:
    """An unavailable tool cannot silently borrow another installer's cache."""
    cache = tmp_path / "cache"
    missing = tmp_path / "missing-npm"
    with pytest.raises(ProvisioningError, match="Cannot identify") as error:
        provision_dependencies(cache, npm_binary=str(missing), offline=True)
    assert str(missing) in str(error.value)
    assert isinstance(error.value.__cause__, FileNotFoundError)
    assert not cache.exists()


@pytest.mark.parametrize("override", [False, True], ids=["xdg", "explicit-env"])
def test_cache_location_precedence(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, override: bool
) -> None:
    """An explicit cache directory overrides both environment defaults."""
    npm, node = fake_tools(tmp_path)
    xdg = tmp_path / "xdg"
    monkeypatch.setenv("XDG_CACHE_HOME", str(xdg))
    monkeypatch.delenv("PY_PGLITE_CACHE_DIR", raising=False)
    expected = xdg / "py-pglite"
    if override:
        expected = tmp_path / "custom"
        monkeypatch.setenv("PY_PGLITE_CACHE_DIR", str(expected))
    runtime = provision_dependencies(npm_binary=npm, node_binary=node)
    assert runtime.node_modules.parent.parent == expected
    other = tmp_path / "other"
    with pytest.raises(ProvisioningError, match="Offline.*miss"):
        provision_dependencies(other, offline=True, npm_binary=npm, node_binary=node)
    assert not (other / "installs.log").exists()


@pytest.mark.parametrize("mode", ["mismatch", "unversioned", "no-integrity"])
def test_reject_inconsistent_bundled_lock_before_launch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, mode: str
) -> None:
    """A broken release must not resolve replacement dependencies at runtime."""
    resource = files("py_pglite").joinpath("node")
    manifest = resource.joinpath("package.json").read_bytes()
    lock = json.loads(resource.joinpath("package-lock.json").read_bytes())
    packages = lock["packages"]
    expected = "unpinned"
    if mode == "mismatch":
        packages[""]["dependencies"] = {}
        expected = "differs"
    else:
        field = "version" if mode == "unversioned" else "integrity"
        del packages["node_modules/@electric-sql/pglite"][field]
    monkeypatch.setattr(
        "py_pglite.provisioning._manifest_bytes",
        lambda: (manifest, json.dumps(lock).encode()),
    )
    cache = tmp_path / "cache"
    with pytest.raises(ProvisioningError, match=expected):
        provision_dependencies(cache, npm_binary=str(tmp_path / "unavailable"))
    assert not cache.exists()


@pytest.mark.parametrize("contents", ["{", "[]", "null"])
def test_malformed_receipt_is_preserved_for_diagnosis(
    tmp_path: Path, contents: str
) -> None:
    """Do not rebuild a published entry that a peer may still be using."""
    npm, node = fake_tools(tmp_path)
    cache = tmp_path / "cache"
    runtime = provision_dependencies(cache, npm_binary=npm, node_binary=node)
    receipt = runtime.node_modules.parent / "receipt.json"
    receipt.write_text(contents)
    with pytest.raises(ProvisioningError, match="Corrupt"):
        provision_dependencies(cache, npm_binary=npm, node_binary=node)
    assert receipt.read_text() == contents
    assert runtime.node_modules.is_dir()
    assert (cache / "installs.log").read_text().splitlines() == ["install"]


def test_manager_rejects_foreign_link_without_retargeting_it(tmp_path: Path) -> None:
    """A private work directory cannot silently select a different cache."""
    npm, node = fake_tools(tmp_path)
    cache = tmp_path / "cache"
    provision_dependencies(cache, npm_binary=npm, node_binary=node)
    foreign = tmp_path / "foreign"
    foreign.mkdir()
    work = tmp_path / "work"
    work.mkdir()
    link = work / "node_modules"
    link.symlink_to(foreign, target_is_directory=True)
    manager = PGliteManager(
        PGliteConfig(
            work_dir=work,
            socket_path=str(tmp_path / "db.sock"),
            dependency_cache_dir=cache,
            auto_install_deps=False,
            npm_binary=npm,
            node_binary=node,
        )
    )
    with pytest.raises(ProvisioningError, match="Incompatible node_modules link"):
        manager.start()
    assert manager.process is None
    assert link.resolve() == foreign
    assert (cache / "installs.log").read_text().splitlines() == ["install"]


def test_busy_cache_lock_times_out_and_recovers(tmp_path: Path) -> None:
    """A waiting worker must neither install nor invalidate a peer's entry."""
    fcntl = pytest.importorskip("fcntl")
    npm, node = fake_tools(tmp_path)
    cache = tmp_path / "cache"
    runtime = provision_dependencies(cache, npm_binary=npm, node_binary=node)
    with (cache / f"{runtime.key}.lock").open("a+b") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        with pytest.raises(ProvisioningError, match="Timed out waiting for cache lock"):
            provision_dependencies(
                cache, npm_binary=npm, node_binary=node, lock_timeout=0.02
            )

    recovered = provision_dependencies(
        cache, offline=True, npm_binary=npm, node_binary=node
    )
    assert recovered == runtime
    assert (cache / "installs.log").read_text().splitlines() == ["install"]


def test_non_object_package_metadata_cannot_be_published(tmp_path: Path) -> None:
    """A successful installer exit cannot make malformed metadata valid."""
    npm, node = fake_tools(tmp_path)
    with Path(npm).open("a") as installer:
        installer.write(
            "\nfrom pathlib import Path\n"
            "Path('node_modules/@electric-sql/pglite/package.json').write_text('[]')\n"
        )

    cache = tmp_path / "cache"
    with pytest.raises(ProvisioningError, match="incomplete PGlite runtime"):
        provision_dependencies(cache, npm_binary=npm, node_binary=node, retries=0)
    assert not list(cache.glob("*/receipt.json"))
    assert not list(cache.glob("*.stage-*"))
