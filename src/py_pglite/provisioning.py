"""Reproducible, process-safe provisioning of the pinned PGlite Node runtime."""

import errno
import hashlib
import json
import os
import platform
import shutil
import subprocess  # nosec B404 - npm and Node are explicit local tools
import tempfile
import time

from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from importlib.resources import files
from pathlib import Path
from typing import BinaryIO
from typing import TypedDict

from typing_extensions import Unpack


class ProvisioningError(RuntimeError):
    """The pinned Node runtime could not be provisioned or verified."""


@dataclass(frozen=True)
class ProvisionedRuntime:
    """A verified, immutable dependency tree shared by private server work dirs."""

    key: str
    node_modules: Path
    receipt: dict[str, object]


@dataclass(frozen=True)
class _RuntimeSpec:
    """Pinned inputs and receipt expected from one installer/runtime pair."""

    key: str
    manifest: bytes
    lockfile: bytes
    expected: dict[str, object]


@dataclass(frozen=True)
class _Installation:
    """The bounded installer operation for one immutable cache key."""

    root: Path
    spec: _RuntimeSpec
    npm_binary: str
    timeout: float
    retries: int


class _ProvisionOptions(TypedDict, total=False):
    timeout: float
    retries: int
    lock_timeout: float
    npm_binary: str
    node_binary: str


def _manifest_bytes() -> tuple[bytes, bytes]:
    resource = files("py_pglite").joinpath("node")
    return (
        resource.joinpath("package.json").read_bytes(),
        resource.joinpath("package-lock.json").read_bytes(),
    )


def _tool_version(binary: str, timeout: float) -> str:
    try:
        result = subprocess.run(
            [binary, "--version"],
            capture_output=True,
            text=True,
            check=True,
            timeout=timeout,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        raise ProvisioningError(f"Cannot identify {binary}: {exc}") from exc
    return result.stdout.strip()


def _inventory_value(path: Path, relative: str) -> str | None:
    if path.is_symlink():
        target = os.readlink(path)
        if Path(target).is_absolute():
            raise ProvisioningError(f"Absolute link in runtime: {relative}")
        return "link:" + target
    if path.is_file():
        return hashlib.sha256(path.read_bytes()).hexdigest()
    if not path.is_dir():
        raise ProvisioningError(f"Unsupported runtime entry: {relative}")
    return None


def _inventory(root: Path) -> dict[str, str]:
    """Hash every installed file so a directory alone is never accepted."""
    inventory: dict[str, str] = {}
    for path in sorted(root.rglob("*")):
        relative = path.relative_to(root).as_posix()
        value = _inventory_value(path, relative)
        if value is not None:
            inventory[relative] = value
    return inventory


def _read_metadata(path: Path) -> dict[str, object]:
    """Treat valid JSON of the wrong shape like other malformed metadata."""
    data = json.loads(path.read_text())
    if not isinstance(data, dict):
        raise ValueError(f"Expected a JSON object in {path}")
    return data


def _packages_match(modules: Path, dependencies: object) -> bool:
    """Check the installed package identities, not just their directory names."""
    if not isinstance(dependencies, dict):
        return False
    required = ("pglite", "pglite-socket", "pglite-pgvector")
    if not all(
        (modules / "@electric-sql" / name / "package.json").is_file()
        for name in required
    ):
        return False
    return all(
        _read_metadata(modules / package / "package.json").get("version")
        == pinned_version
        for package, pinned_version in dependencies.items()
    )


def _verify(entry: Path, expected: dict[str, object]) -> ProvisionedRuntime | None:
    receipt_path = entry / "receipt.json"
    modules = entry / "node_modules"
    if not receipt_path.is_file() or not modules.is_dir():
        return None
    try:
        receipt = _read_metadata(receipt_path)
        is_expected = all(
            receipt.get(field) == value for field, value in expected.items()
        )
        if not is_expected or receipt.get("inventory") != _inventory(modules):
            return None
        if not _packages_match(modules, receipt.get("dependencies")):
            return None
    except (OSError, ValueError, TypeError):
        return None
    return ProvisionedRuntime(str(expected["key"]), modules, receipt)


def _try_lock(lock_file: BinaryIO) -> None:
    if os.name == "nt":
        import msvcrt

        lock_file.seek(0)
        msvcrt.locking(lock_file.fileno(), msvcrt.LK_NBLCK, 1)  # type: ignore[attr-defined]
    else:
        import fcntl

        fcntl.flock(lock_file, fcntl.LOCK_EX | fcntl.LOCK_NB)


def _unlock(lock_file: BinaryIO) -> None:
    if os.name == "nt":
        import msvcrt

        lock_file.seek(0)
        msvcrt.locking(lock_file.fileno(), msvcrt.LK_UNLCK, 1)  # type: ignore[attr-defined]
    else:
        import fcntl

        fcntl.flock(lock_file, fcntl.LOCK_UN)


def _prepare_lock_file(lock_file: BinaryIO) -> None:
    if os.name != "nt":
        return
    if lock_file.tell() != 0:
        return
    lock_file.write(b"0")
    lock_file.flush()


@contextmanager
def _key_lock(path: Path, timeout: float) -> Iterator[None]:
    """Bound contention across processes; OS releases the lock on crash."""
    with path.open("a+b") as lock_file:
        _prepare_lock_file(lock_file)
        deadline = time.monotonic() + timeout
        while True:
            try:
                _try_lock(lock_file)
                break
            except OSError as exc:
                if exc.errno not in (errno.EACCES, errno.EAGAIN, errno.EWOULDBLOCK):
                    raise
                if time.monotonic() >= deadline:
                    raise ProvisioningError(
                        f"Timed out waiting for cache lock {path}"
                    ) from exc
                time.sleep(0.05)
        try:
            yield
        finally:
            _unlock(lock_file)


def _check_manifest_lock(manifest_data: dict, lock_data: dict) -> None:
    if lock_data.get("packages", {}).get("", {}).get(
        "dependencies"
    ) != manifest_data.get("dependencies"):
        raise ProvisioningError("Bundled npm lockfile differs from package manifest")


def _check_pinned_packages(lock_data: dict) -> None:
    packages = lock_data["packages"]
    if any(
        not package.get("version") or not package.get("integrity")
        for name, package in packages.items()
        if name
    ):
        raise ProvisioningError("Bundled npm lockfile has unpinned dependencies")


def _validated_manifest(manifest: bytes, lockfile: bytes) -> dict[str, object]:
    """Reject lockfiles that do not pin the bundled runtime manifest."""
    manifest_data = json.loads(manifest)
    lock_data = json.loads(lockfile)
    _check_manifest_lock(manifest_data, lock_data)
    _check_pinned_packages(lock_data)
    return manifest_data


def _runtime_spec(npm_binary: str, node_binary: str, timeout: float) -> _RuntimeSpec:
    manifest, lockfile = _manifest_bytes()
    manifest_data = _validated_manifest(manifest, lockfile)
    versions = {
        "npm": _tool_version(npm_binary, timeout),
        "node": _tool_version(node_binary, timeout),
    }
    identity = {
        "manifest_sha256": hashlib.sha256(manifest).hexdigest(),
        "lock_sha256": hashlib.sha256(lockfile).hexdigest(),
        "installer": versions["npm"],
        "runtime": versions["node"],
        "platform": platform.system(),
        "architecture": platform.machine(),
        "options": ["--ignore-scripts", "--no-audit", "--no-fund"],
    }
    key = hashlib.sha256(json.dumps(identity, sort_keys=True).encode()).hexdigest()
    expected: dict[str, object] = {
        **identity,
        "key": key,
        "dependencies": manifest_data["dependencies"],
        "compatibility": manifest_data["pyPgliteCompatibility"],
    }
    return _RuntimeSpec(key, manifest, lockfile, expected)


def _cache_root(cache_dir: Path | None) -> Path:
    if cache_dir is not None:
        return Path(cache_dir)
    override = os.environ.get("PY_PGLITE_CACHE_DIR")
    if override:
        return Path(override)
    return Path(os.environ.get("XDG_CACHE_HOME", Path.home() / ".cache")) / "py-pglite"


def _cached_runtime(
    entry: Path, spec: _RuntimeSpec, offline: bool
) -> ProvisionedRuntime | None:
    verified = _verify(entry, spec.expected)
    if verified is not None:
        return verified
    if entry.exists():
        if (entry / "receipt.json").exists():
            raise ProvisioningError(f"Corrupt or incompatible runtime cache: {entry}")
        # A receipt-free directory was never published as a usable runtime.
        shutil.rmtree(entry)
    if offline:
        raise ProvisioningError(f"Offline PGlite runtime cache miss: {spec.key}")
    return None


def _freeze_files(modules: Path) -> None:
    for path in modules.rglob("*"):
        if path.is_file() and not path.is_symlink():
            path.chmod(path.stat().st_mode & ~0o222)


def _freeze_directories(modules: Path) -> None:
    for path in modules.rglob("*"):
        if path.is_dir() and not path.is_symlink():
            path.chmod(path.stat().st_mode & ~0o222)
    modules.chmod(modules.stat().st_mode & ~0o222)


def _install_once(request: _Installation) -> ProvisionedRuntime:
    root = request.root
    spec = request.spec
    stage = Path(tempfile.mkdtemp(prefix=f".{spec.key}.stage-", dir=root))
    try:
        (stage / "package.json").write_bytes(spec.manifest)
        (stage / "package-lock.json").write_bytes(spec.lockfile)
        env = os.environ.copy()
        env["npm_config_update_notifier"] = "false"
        # nosec B603 - explicitly selected npm executable and fixed arguments
        subprocess.run(
            [request.npm_binary, "ci", "--ignore-scripts", "--no-audit", "--no-fund"],
            cwd=stage,
            env=env,
            capture_output=True,
            text=True,
            check=True,
            timeout=request.timeout,
        )
        modules = stage / "node_modules"
        receipt = {**spec.expected, "inventory": _inventory(modules)}
        (stage / "receipt.json").write_text(json.dumps(receipt, sort_keys=True))
        if _verify(stage, spec.expected) is None:
            raise ProvisioningError("npm ci produced an incomplete PGlite runtime")
        # The staged files are frozen before publication; readers only see
        # an immutable verified tree after the rename.
        _freeze_files(modules)
        _freeze_directories(modules)
        stage.rename(root / spec.key)
        return ProvisionedRuntime(spec.key, root / spec.key / "node_modules", receipt)
    finally:
        if stage.exists():
            shutil.rmtree(stage)


def _installation_error(exc: Exception, attempt: int) -> ProvisioningError:
    detail = str(exc)
    if isinstance(exc, subprocess.CalledProcessError) and exc.stderr:
        detail = f"{detail}: {exc.stderr[-2000:]}"
    return ProvisioningError(
        f"PGlite npm ci failed after {attempt + 1} attempt(s): {detail}"
    )


def _install_with_retries(request: _Installation) -> ProvisionedRuntime:
    for attempt in range(request.retries + 1):
        try:
            return _install_once(request)
        except (OSError, subprocess.SubprocessError, ProvisioningError) as exc:
            if attempt >= request.retries:
                raise _installation_error(exc, attempt) from exc
    raise AssertionError("at least one installation attempt is required")


def _validate_options(timeout: float, lock_timeout: float, retries: int) -> None:
    message = "timeout and lock_timeout must be positive; retries nonnegative"
    if timeout <= 0:
        raise ValueError(message)
    if lock_timeout <= 0:
        raise ValueError(message)
    if retries < 0:
        raise ValueError(message)


def provision_dependencies(
    cache_dir: Path | None = None,
    *,
    offline: bool = False,
    **options: Unpack[_ProvisionOptions],
) -> ProvisionedRuntime:
    """Return a verified runtime, installing from the pinned lockfile on a miss.

    Offline mode never invokes npm install. A cache entry is published only
    after all files and pinned package versions are checked.
    """
    # Keep the established keyword call syntax without requiring more than
    # the two domain inputs in the public signature on Python 3.10.
    unknown = options.keys() - _ProvisionOptions.__annotations__.keys()
    if unknown:
        raise TypeError(f"Unknown provisioning option(s): {', '.join(sorted(unknown))}")
    timeout = options.get("timeout", 120)
    lock_timeout = options.get("lock_timeout", 300)
    retries = options.get("retries", 1)
    npm_binary = options.get("npm_binary", "npm")
    node_binary = options.get("node_binary", "node")
    _validate_options(timeout, lock_timeout, retries)
    spec = _runtime_spec(npm_binary, node_binary, timeout)
    root = _cache_root(cache_dir)
    root.mkdir(parents=True, exist_ok=True)
    with _key_lock(root / f"{spec.key}.lock", lock_timeout):
        verified = _cached_runtime(root / spec.key, spec, offline)
        if verified is not None:
            return verified
        return _install_with_retries(
            _Installation(root, spec, npm_binary, timeout, retries)
        )
