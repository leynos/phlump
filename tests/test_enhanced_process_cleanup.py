"""Tests for enhanced process cleanup functionality."""

import asyncio
import os
import subprocess
import tempfile

from collections.abc import Callable
from pathlib import Path
from unittest.mock import Mock
from unittest.mock import call
from unittest.mock import patch

import pytest

from py_pglite.config import PGliteConfig
from py_pglite.manager import PGliteManager
from py_pglite.sqlalchemy.manager import SQLAlchemyPGliteManager


class TestEnhancedProcessCleanup:
    """Test process group handling without affecting peer servers."""

    @patch("os.setsid")
    def test_start_with_process_group(self, mock_setsid):
        """Test that process starts with process group on Unix systems."""
        manager = PGliteManager()

        mock_process = Mock()
        mock_process.poll.return_value = None  # Process is running

        with (
            patch.object(manager, "_kill_existing_processes"),
            patch.object(manager, "_assert_socket_available"),
            patch.object(manager, "_cleanup_socket"),
            patch.object(manager, "_setup_work_dir", return_value=Path("/tmp/test")),
            patch("os.getcwd", return_value="/original/dir"),
            patch("os.chdir"),
            patch.object(manager, "_install_dependencies"),
            patch(
                "py_pglite.utils.find_pglite_modules", return_value="/tmp/node_modules"
            ),
            patch("subprocess.Popen", return_value=mock_process) as mock_popen,
            patch("pathlib.Path.exists", return_value=True),
            patch.object(manager, "_probe_listener"),
            patch("time.sleep"),
            patch("os.setsid", mock_setsid),
        ):
            manager.start()

            # Check that subprocess.Popen was called with preexec_fn
            mock_popen.assert_called_once()
            call_kwargs = mock_popen.call_args[1]
            assert "preexec_fn" in call_kwargs
            assert call_kwargs["preexec_fn"] is not None

    def test_start_without_setsid(self):
        """Test that process starts without process group when setsid not available."""
        manager = PGliteManager()

        mock_process = Mock()
        mock_process.poll.return_value = None  # Process is running

        with (
            patch.object(manager, "_kill_existing_processes"),
            patch.object(manager, "_assert_socket_available"),
            patch.object(manager, "_cleanup_socket"),
            patch.object(manager, "_setup_work_dir", return_value=Path("/tmp/test")),
            patch("os.getcwd", return_value="/original/dir"),
            patch("os.chdir"),
            patch.object(manager, "_install_dependencies"),
            patch(
                "py_pglite.utils.find_pglite_modules", return_value="/tmp/node_modules"
            ),
            patch("subprocess.Popen", return_value=mock_process) as mock_popen,
            patch("pathlib.Path.exists", return_value=True),
            patch.object(manager, "_probe_listener"),
            patch("time.sleep"),
            patch("os.setsid", None),  # Simulate setsid not available
        ):
            manager.start()

            # Check that subprocess.Popen was called with preexec_fn=None
            mock_popen.assert_called_once()
            call_kwargs = mock_popen.call_args[1]
            assert call_kwargs.get("preexec_fn") is None


class TestEnhancedStopMethod:
    """Test enhanced stop method with process group handling."""

    def test_stop_does_not_signal_a_reaped_child(
        self, owned_child: tuple[PGliteManager, Mock]
    ) -> None:
        """A recycled PID must never receive this manager's stop signal."""
        manager, child = owned_child
        child.poll.return_value = 17
        with (
            patch("os.getpgid") as getpgid,
            patch("os.killpg") as killpg,
            patch.object(manager, "_cleanup_socket") as cleanup_socket,
        ):
            manager.stop()

        getpgid.assert_not_called()
        killpg.assert_not_called()
        child.terminate.assert_not_called()
        child.kill.assert_not_called()
        child.wait.assert_not_called()
        cleanup_socket.assert_not_called()
        assert manager.process is None

    def test_restart_reaps_an_unexpected_exit(
        self, owned_child: tuple[PGliteManager, Mock]
    ) -> None:
        """Restart must clear an exited child before the next start."""
        manager, child = owned_child
        child.poll.return_value = 17
        with (
            patch.object(manager, "stop", wraps=manager.stop) as stop,
            patch.object(manager, "start") as start,
            patch("os.getpgid") as getpgid,
            patch("os.killpg") as killpg,
        ):
            manager.restart()

        stop.assert_called_once()
        start.assert_called_once()
        getpgid.assert_not_called()
        killpg.assert_not_called()
        assert manager.process is None

    @patch("os.killpg")
    @patch("os.getpgid")
    def test_stop_with_process_group_graceful(
        self,
        mock_getpgid: Mock,
        mock_killpg: Mock,
        owned_child: tuple[PGliteManager, Mock],
    ) -> None:
        """Test graceful stop with process group termination."""
        manager, mock_process = owned_child
        mock_getpgid.return_value = mock_process.pid
        with patch("psutil.process_iter") as process_iter:
            manager.stop()

            # Should use process group termination
            mock_getpgid.assert_called_once_with(1234)
            mock_killpg.assert_called_once_with(1234, 15)  # SIGTERM
            mock_process.wait.assert_called_once_with(timeout=5)
            # Peer processes must remain untouched
            process_iter.assert_not_called()

    @patch("os.killpg")
    @patch("os.getpgid")
    def test_stop_with_process_group_force_kill(
        self,
        mock_getpgid: Mock,
        mock_killpg: Mock,
        owned_child: tuple[PGliteManager, Mock],
    ) -> None:
        """Test force kill with process group termination."""
        manager, mock_process = owned_child
        mock_getpgid.return_value = mock_process.pid
        mock_process.wait.side_effect = [subprocess.TimeoutExpired("cmd", 5), None]
        with patch("psutil.process_iter") as process_iter:
            manager.stop()

            # Should use process group termination for both SIGTERM and SIGKILL
            mock_getpgid.assert_has_calls([call(1234), call(1234)])
            mock_killpg.assert_has_calls(
                [call(1234, 15), call(1234, 9)]
            )  # SIGTERM, then SIGKILL
            # Peer processes must remain untouched
            process_iter.assert_not_called()

    @patch("os.killpg")
    @patch("os.getpgid")
    def test_stop_fallback_to_single_process(self, mock_getpgid, mock_killpg):
        """Test fallback to single process termination when process group fails."""
        manager = PGliteManager()

        mock_process = Mock()
        mock_process.poll.return_value = None
        mock_process.pid = 1234
        mock_process.wait.return_value = None
        manager.process = mock_process

        # Simulate process group operations failing
        mock_getpgid.side_effect = OSError("No such process")

        with patch("psutil.process_iter") as process_iter:
            manager.stop()

            # Should fall back to single process termination
            mock_process.terminate.assert_called_once()
            mock_process.wait.assert_called_once_with(timeout=5)
            # Peer processes must remain untouched
            process_iter.assert_not_called()

    def test_stop_without_killpg(self):
        """Test stop behavior when killpg is not available."""
        manager = PGliteManager()

        mock_process = Mock()
        mock_process.poll.return_value = None
        mock_process.pid = 1234
        mock_process.wait.return_value = None
        manager.process = mock_process

        # Temporarily remove killpg from os module to simulate it not being available
        original_killpg = getattr(os, "killpg", None)
        if hasattr(os, "killpg"):
            delattr(os, "killpg")

        try:
            with patch("psutil.process_iter") as process_iter:
                manager.stop()

                # Should use single process termination
                mock_process.terminate.assert_called_once()
                mock_process.wait.assert_called_once_with(timeout=5)
                # Peer processes must remain untouched
                process_iter.assert_not_called()
        finally:
            # Restore killpg if it existed
            if original_killpg is not None:
                os.killpg = original_killpg

    def test_stop_does_not_kill_peers_on_termination_failure(self):
        """A failed owner shutdown must never scan unrelated PGlite servers."""
        manager = PGliteManager()

        mock_process = Mock()
        mock_process.poll.return_value = None
        mock_process.pid = 1234
        # Simulate both graceful and force termination failing
        mock_process.wait.side_effect = [
            subprocess.TimeoutExpired("cmd", 5),  # First wait (graceful) fails
            subprocess.TimeoutExpired("cmd", 2),  # Second wait (force) fails
        ]
        manager.process = mock_process

        # A fixture PID can coincide with a real process group leader.
        with (
            patch("os.getpgid", return_value=1233),
            patch("os.killpg") as signal_group,
            patch("psutil.process_iter") as process_iter,
        ):
            manager.stop()

            assert manager.process is mock_process
            mock_process.poll.return_value = 1
            manager.stop()
            assert manager.process is None
            signal_group.assert_not_called()
            mock_process.terminate.assert_called_once()
            mock_process.kill.assert_called_once()
            process_iter.assert_not_called()

    def test_sqlalchemy_stop_does_not_kill_peers(self) -> None:
        """SQLAlchemy's normal shutdown must not scan other managers' processes."""
        manager = SQLAlchemyPGliteManager()
        mock_process = Mock()
        mock_process.poll.return_value = None
        mock_process.pid = 1234
        mock_process.wait.return_value = None
        manager.process = mock_process

        with (
            patch("os.getpgid", return_value=1234),
            patch("os.killpg"),
            patch("psutil.process_iter") as process_iter,
            patch.object(manager, "_cleanup_socket"),
        ):
            manager.stop()

        process_iter.assert_not_called()


def test_sqlalchemy_shutdown_preserves_peer_server(
    tmp_path: Path, unused_tcp_port_factory: Callable[[], int]
) -> None:
    """Stopping one real manager leaves another manager's TCP server usable."""
    asyncpg = pytest.importorskip("asyncpg")
    first_port = unused_tcp_port_factory()
    second_port = unused_tcp_port_factory()
    first = SQLAlchemyPGliteManager(
        PGliteConfig(
            use_tcp=True,
            tcp_host="127.0.0.1",
            tcp_port=first_port,
            work_dir=tmp_path / "first",
        )
    )
    peer = PGliteManager(
        PGliteConfig(
            use_tcp=True,
            tcp_host="127.0.0.1",
            tcp_port=second_port,
            work_dir=tmp_path / "peer",
        )
    )

    async def query_peer() -> int:
        connection = await asyncpg.connect(
            host="127.0.0.1",
            port=second_port,
            database="postgres",
            user="postgres",
            password="postgres",
            ssl=False,
            timeout=5,
        )
        try:
            return await connection.fetchval("SELECT 1")
        finally:
            connection.terminate()

    try:
        first.start()
        peer.start()
        assert asyncio.run(query_peer()) == 1, "peer unavailable before owner stop"
        child = first.process
        assert child is not None
        first.stop()
        assert child.poll() is not None
        assert first.process is None
        assert asyncio.run(query_peer()) == 1, "peer unavailable after owner stop"
    finally:
        first.stop()
        peer.stop()
