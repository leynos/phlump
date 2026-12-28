"""Regressions for Unix socket ownership during startup and shutdown."""

import json
import os
import socket
import subprocess
import time

from pathlib import Path
from unittest.mock import Mock
from unittest.mock import patch

import pytest

from py_pglite.config import PGliteConfig
from py_pglite.manager import PGliteManager
from py_pglite.ownership import InvalidReadinessError


def _listener(path: Path) -> socket.socket:
    """Bind a real Unix listener so its socket inode can be checked."""
    listener = socket.socket(socket.AF_UNIX)
    listener.bind(str(path))
    listener.listen()
    return listener


def _assert_accepts_connections(path: Path) -> None:
    """Check that cleanup left a competing listener reachable."""
    with socket.socket(socket.AF_UNIX) as client:
        client.connect(str(path))


def _socket_marker(path: Path, *, pid: int, token: str) -> dict[str, object]:
    """Represent the identity published by the child after binding."""
    entry = path.stat()
    return {
        "pid": pid,
        "token": token,
        "socket": {"dev": str(entry.st_dev), "ino": str(entry.st_ino)},
    }


def test_failed_start_preserves_listener_bound_after_precheck(tmp_path: Path) -> None:
    """A competing bind between precheck and child start is never ours to unlink."""
    path = tmp_path / ".s.PGSQL.5432"
    manager = PGliteManager(
        PGliteConfig(socket_path=str(path), work_dir=tmp_path / "work")
    )
    child = Mock(pid=12345)
    child.poll.return_value = 1
    peer: socket.socket | None = None

    def competing_bind(*args: object, **kwargs: object) -> Mock:
        nonlocal peer
        peer = _listener(path)
        return child

    try:
        with (
            patch.object(
                manager,
                "_assert_socket_available",
                wraps=manager._assert_socket_available,
            ) as precheck,
            patch.object(manager, "_kill_existing_processes"),
            patch.object(manager, "_install_dependencies"),
            patch("py_pglite.manager.find_pglite_modules", return_value=None),
            patch("py_pglite.manager.subprocess.Popen", side_effect=competing_bind),
            patch(
                "py_pglite.manager.wait_for_listener",
                side_effect=RuntimeError("child bind failed"),
            ),
        ):
            with pytest.raises(RuntimeError, match="child bind failed"):
                manager.start()
        precheck.assert_called_once()
        assert peer is not None
        manager.stop()
        assert path.is_socket()
        _assert_accepts_connections(path)
    finally:
        if peer is not None:
            peer.close()


def test_stop_preserves_listener_replacing_owned_socket(tmp_path: Path) -> None:
    """An inode at the same pathname is not proof of the original owner."""
    path = tmp_path / ".s.PGSQL.5432"
    manager = PGliteManager(PGliteConfig(socket_path=str(path)))
    owned = _listener(path)
    peer: socket.socket | None = None
    try:
        entry = path.stat()
        manager._record_socket((entry.st_dev, entry.st_ino))
        original_inode = entry.st_ino
        path.unlink()
        peer = _listener(path)
        assert path.stat().st_ino != original_inode
        child = Mock(pid=12345)
        child.poll.return_value = 1
        manager.process = child
        manager.stop()
        assert path.is_socket()
        _assert_accepts_connections(path)
    finally:
        owned.close()
        if peer is not None:
            peer.close()


def _deny_socket_stat(monkeypatch: pytest.MonkeyPatch, path: Path) -> None:
    """Fail only the ownership check after the child publishes its identity."""
    stat = Path.stat

    def restricted(candidate: Path, **kwargs: bool) -> os.stat_result:
        """Preserve unrelated file accesses during teardown."""
        if candidate == path:
            raise PermissionError("cannot inspect child socket")
        return stat(candidate, **kwargs)

    monkeypatch.setattr(Path, "stat", restricted)


@pytest.mark.parametrize("deny_stat", [False, True])
def test_child_exit_before_probe_releases_only_its_published_socket(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    deny_stat: bool,
) -> None:
    """A bound child can die before polling without leaving a stale socket."""
    path = tmp_path / ".s.PGSQL.5432"
    manager = PGliteManager(
        PGliteConfig(socket_path=str(path), work_dir=tmp_path / "work")
    )
    original = Path.cwd()
    child = Mock(pid=12345, returncode=1)
    child.poll.return_value = 1
    child.communicate.return_value = ("child exited", None)
    owned: socket.socket | None = None

    def bind_then_exit(*args: object, **kwargs: object) -> Mock:
        nonlocal owned
        owned = _listener(path)
        marker = Path(str(kwargs["env"]["PY_PGLITE_READY_FILE"]))
        token = str(kwargs["env"]["PY_PGLITE_READY_TOKEN"])
        marker.write_text(json.dumps(_socket_marker(path, pid=child.pid, token=token)))
        if deny_stat:
            _deny_socket_stat(monkeypatch, path)
        return child

    try:
        with (
            patch.object(manager, "_kill_existing_processes"),
            patch.object(manager, "_install_dependencies"),
            patch("py_pglite.manager.find_pglite_modules", return_value=None),
            patch("py_pglite.manager.subprocess.Popen", side_effect=bind_then_exit),
        ):
            with pytest.raises(RuntimeError, match="died during startup"):
                with manager:
                    pytest.fail("a dead child cannot be ready")
        assert manager.process is None
        assert Path.cwd() == original
        monkeypatch.undo()
        assert path.exists() == deny_stat
        assert not list((tmp_path / "work").glob(".pglite-ready-*"))
    finally:
        if owned is not None:
            owned.close()


def test_probe_rejects_foreign_path_after_child_published_inode(
    tmp_path: Path,
) -> None:
    """A replacement path cannot be claimed from a valid child marker."""
    path = tmp_path / ".s.PGSQL.5432"
    manager = PGliteManager(PGliteConfig(socket_path=str(path)))
    owned = _listener(path)
    peer: socket.socket | None = None
    try:
        manager.process = Mock(pid=12345)
        manager.process.poll.return_value = 1
        manager._readiness_path = tmp_path / "ready"
        manager._readiness_token = "token"
        manager._readiness_path.write_text(
            json.dumps(_socket_marker(path, pid=12345, token="token"))
        )
        original_inode = path.stat().st_ino
        path.unlink()
        peer = _listener(path)
        assert path.stat().st_ino != original_inode
        with pytest.raises(InvalidReadinessError, match="changed"):
            manager._probe_listener(manager.config, 1.0)
        assert manager._owned_socket_identity is None
        manager.stop()
        assert path.is_socket()
        _assert_accepts_connections(path)
    finally:
        owned.close()
        if peer is not None:
            peer.close()


@pytest.mark.parametrize("invalid_field", ["pid", "token", "socket", "oversize"])
def test_unproven_marker_never_claims_a_socket(
    tmp_path: Path, invalid_field: str
) -> None:
    """Cleanup ignores markers that do not prove this child bound the path."""
    path = tmp_path / ".s.PGSQL.5432"
    manager = PGliteManager(PGliteConfig(socket_path=str(path)))
    with _listener(path):
        manager.process = Mock(pid=12345)
        manager.process.poll.return_value = 1
        manager._readiness_path = tmp_path / "ready"
        manager._readiness_token = "token"
        marker = _socket_marker(path, pid=12345, token="token")
        if invalid_field == "oversize":
            marker["socket"] = {"dev": "2", "ino": "1" * 5000}
        else:
            marker[invalid_field] = "unproven"
        manager._readiness_path.write_text(json.dumps(marker))
        manager.stop()
        assert path.is_socket()


def test_tcp_marker_never_claims_a_socket_file(tmp_path: Path) -> None:
    """TCP readiness accepts a child token without Unix cleanup evidence."""
    with socket.socket(socket.AF_INET) as listener:
        listener.bind(("127.0.0.1", 0))
        listener.listen()
        port = listener.getsockname()[1]
        path = tmp_path / ".s.PGSQL.5432"
        manager = PGliteManager(
            PGliteConfig(socket_path=str(path), use_tcp=True, tcp_port=port)
        )
        manager.process = Mock(pid=12345)
        manager.process.poll.return_value = 1
        manager._readiness_path = tmp_path / "ready"
        manager._readiness_token = "token"
        manager._readiness_path.write_text(
            json.dumps({"pid": 12345, "token": "token", "socket": None})
        )
        with _listener(path) as foreign:
            original = path.stat()
            manager._probe_listener(manager.config, 1.0)
            manager.stop()
            assert manager._owned_socket_identity is None
            assert path.stat().st_ino == original.st_ino
            with socket.socket(socket.AF_UNIX) as client:
                client.connect(foreign.getsockname())


def _write_node_stubs(tmp_path: Path) -> Path:
    """Provide only the bridge interfaces needed to exercise marker publication."""
    modules = tmp_path / "modules" / "@electric-sql"
    (modules / "pglite").mkdir(parents=True)
    (modules / "pglite-socket").mkdir()
    (modules / "pglite" / "index.js").write_text(
        "exports.PGlite = class { isInTransaction() { return false; } async close() {} };"
    )
    (modules / "pglite-socket" / "index.js").write_text(
        """const net = require('node:net');
exports.PGLiteSocketServer = class {
  constructor({ path, host, port }) {
    this.address = path ? path : {host, port};
    this.listener = net.createServer();
    this.server = this.listener;
    this.queryQueue = {enqueue: async () => 0,
      clearTransactionIfNeeded: async () => {}, getQueueLength: () => 0};
    this.originalQueue = this.queryQueue;
  }
  addEventListener(name, callback) { if (name === 'listening') this.ready = callback; }
  async start() {
    if (this.originalQueue === this.queryQueue) throw Error('missing cycle protection');
    await new Promise((resolve, reject) => {
      this.listener.once('error', reject);
      this.listener.listen(this.address, () => { this.ready(); resolve(); });
    });
  }
  async stop() { await new Promise(resolve => this.listener.close(resolve)); }
};
"""
    )
    return tmp_path / "modules"


def _wait_for_marker(marker: Path, child: subprocess.Popen[bytes]) -> None:
    """Wait briefly for a marker, failing promptly if the child exits."""
    for _ in range(500):
        if marker.exists():
            return
        if child.poll() is not None:
            break
        time.sleep(0.01)
    pytest.fail("child failed to publish readiness")


def _assert_marker_contents(
    marker: Path, child: subprocess.Popen[bytes], path: Path, use_tcp: bool
) -> None:
    """Check that the published proof names the child and bound endpoint."""
    assert not Path(f"{marker}.pending").exists()
    published = json.loads(marker.read_text())
    assert published["pid"] == child.pid
    assert published["token"] == "test-token"
    if use_tcp:
        assert published["socket"] is None
        return
    entry = path.stat()
    assert published["socket"] == {
        "dev": str(entry.st_dev),
        "ino": str(entry.st_ino),
    }


@pytest.mark.parametrize("use_tcp", [False, True])
def test_generated_child_publishes_bound_socket_identity(
    tmp_path: Path, use_tcp: bool
) -> None:
    """Run the generated JavaScript against a real Node listener in both modes."""
    modules = _write_node_stubs(tmp_path)
    path = tmp_path / ".s.PGSQL.5432"
    with socket.socket(socket.AF_INET) as reservation:
        reservation.bind(("127.0.0.1", 0))
        port = reservation.getsockname()[1]
    config = PGliteConfig(socket_path=str(path), use_tcp=use_tcp, tcp_port=port)
    manager = PGliteManager(config)
    script = tmp_path / "pglite_manager.js"
    script.write_text(manager._listener_script())
    marker = tmp_path / "ready"
    env = {
        **os.environ,
        "NODE_PATH": str(modules),
        "PY_PGLITE_READY_FILE": str(marker),
        "PY_PGLITE_READY_TOKEN": "test-token",
    }
    child = subprocess.Popen(
        ["node", str(script)], cwd=tmp_path, env=env, stdout=subprocess.DEVNULL
    )
    try:
        _wait_for_marker(marker, child)
        _assert_marker_contents(marker, child, path, use_tcp)
    finally:
        child.terminate()
        child.wait(timeout=5)


def test_unpublished_bind_requires_a_fresh_private_path(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An unproven path must survive failure and a retry on a fresh listener."""
    modules = _write_node_stubs(tmp_path)
    monkeypatch.setenv("NODE_PATH", str(modules))
    monkeypatch.setattr(PGliteManager, "_install_dependencies", lambda *_: None)
    path = tmp_path / "old.sock"
    manager = PGliteManager(
        PGliteConfig(
            socket_path=str(path), work_dir=tmp_path / "old", auto_install_deps=False
        )
    )
    # Simulate a child dying between bind and publication. No proof exists.
    with patch.object(manager, "_ready_marker_script", return_value="process.exit(1);"):
        with pytest.raises(RuntimeError, match="died during startup"):
            manager.start()
        assert manager.process is None
        assert path.is_socket()
        with pytest.raises(RuntimeError, match="socket already exists"):
            manager.start()
    path.unlink()
    with _listener(path) as peer:
        retry = PGliteConfig(
            socket_path=str(tmp_path / "fresh.sock"),
            work_dir=tmp_path / "fresh",
            auto_install_deps=False,
        )
        with PGliteManager(retry) as live:
            assert live.is_running()
        _assert_accepts_connections(path)
        assert peer.fileno() >= 0


def test_late_marker_survives_unconfirmed_shutdown(tmp_path: Path) -> None:
    """Recover a bind published after the first cleanup attempt failed."""
    path = tmp_path / ".s.PGSQL.5432"
    manager = PGliteManager(PGliteConfig(socket_path=str(path), work_dir=tmp_path))
    child = Mock(pid=12345)
    child.poll.return_value = None
    with (
        patch.object(manager, "_setup_work_dir", return_value=tmp_path),
        patch.object(manager, "_kill_existing_processes", create=True),
        patch.object(manager, "_install_dependencies"),
        patch("py_pglite.manager.find_pglite_modules", return_value=None),
        patch("py_pglite.manager.subprocess.Popen", return_value=child) as spawn,
        patch(
            "py_pglite.manager.wait_for_listener", side_effect=RuntimeError("deadline")
        ),
        patch.object(manager, "_signal_child", side_effect=PermissionError),
    ):
        with pytest.raises(RuntimeError, match="deadline"):
            manager.start()
        env = spawn.call_args.kwargs["env"]
        marker = Path(env["PY_PGLITE_READY_FILE"])
        with _listener(path):
            payload = _socket_marker(
                path, pid=child.pid, token=env["PY_PGLITE_READY_TOKEN"]
            )
            marker.write_text(json.dumps(payload))
            with pytest.raises(RuntimeError, match="shutdown"):
                manager.restart()
            assert path.is_socket()
            child.poll.return_value = 1
            manager.stop()
            assert not path.exists()
            assert not marker.exists()
            assert manager.process is None


def test_generated_shutdown_failure_is_reported(tmp_path, monkeypatch, caplog):
    """A database close failure is visible without exposing the error text."""
    modules = _write_node_stubs(tmp_path)
    stub = modules / "@electric-sql" / "pglite" / "index.js"
    stub.write_text(
        stub.read_text().replace(
            "async close() {}", "async close() {throw Error('private detail');}"
        )
    )
    monkeypatch.setenv("NODE_PATH", str(modules))
    monkeypatch.setattr(PGliteManager, "_install_dependencies", lambda *_: None)
    config = PGliteConfig(
        socket_path=str(tmp_path / "db.sock"),
        work_dir=tmp_path / "server",
        auto_install_deps=False,
    )
    with PGliteManager(config) as manager:
        child = manager.process
    assert child.returncode == 1
    assert caplog.text.count("Bridge shutdown failed") == 1
    assert "private detail" not in caplog.text


def test_pending_and_invalid_proof_are_distinct(tmp_path: Path) -> None:
    """Only a missing publication can become valid through polling."""
    from py_pglite.ownership import PendingReadinessError
    from py_pglite.ownership import read_identity

    marker = tmp_path / "ready"
    with pytest.raises(PendingReadinessError):
        read_identity(marker, 7, "generation", False)
    marker.write_text("broken")
    with pytest.raises(InvalidReadinessError):
        read_identity(marker, 7, "generation", False)
