"""Regressions for Unix socket ownership during startup and shutdown."""

import socket

from pathlib import Path
from unittest.mock import Mock
from unittest.mock import patch

import pytest

from py_pglite.config import PGliteConfig
from py_pglite.manager import PGliteManager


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
        manager._record_socket(path)
        original_inode = path.stat().st_ino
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
