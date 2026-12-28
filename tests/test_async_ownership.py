"""Check ownership at the boundary between sync spawn and async disposal."""

from unittest.mock import AsyncMock
from unittest.mock import Mock

import pytest

from py_pglite import PGliteConfig
from py_pglite.sqlalchemy.manager_async import SQLAlchemyAsyncPGliteManager


def test_failed_sync_start_reaps_child(tmp_path, monkeypatch):
    manager = SQLAlchemyAsyncPGliteManager(
        PGliteConfig(socket_path=str(tmp_path / "db.sock"))
    )
    child = Mock(pid=123)
    child.poll.return_value = None
    monkeypatch.setattr(manager, "_setup_work_dir", lambda: tmp_path)
    monkeypatch.setattr(manager, "_install_dependencies", lambda path: None)
    monkeypatch.setattr("subprocess.Popen", Mock(return_value=child))
    monkeypatch.setattr("os.getpgid", Mock(side_effect=ProcessLookupError))
    monkeypatch.setattr(
        "py_pglite.manager.wait_for_listener", Mock(side_effect=RuntimeError("probe"))
    )
    with pytest.raises(RuntimeError, match="probe"):
        manager.start()
    child.wait.assert_called_once()
    assert manager.process is None


async def test_async_disposal_precedes_owned_stop(monkeypatch):
    manager = SQLAlchemyAsyncPGliteManager()
    engine = AsyncMock()
    manager._shared_engine = engine
    child = Mock(pid=123)
    child.poll.return_value = None
    manager.process = child
    monkeypatch.setattr("os.getpgid", Mock(side_effect=ProcessLookupError))
    order = []
    child.terminate.side_effect = lambda: order.append("stop")
    engine.dispose.side_effect = lambda: order.append("dispose")
    await manager.stop()
    assert order == ["dispose", "stop"]
    assert manager.process is None


async def test_failed_shutdown_prevents_async_restart(monkeypatch):
    """A retained child must block a new generation even after disposal."""
    manager = SQLAlchemyAsyncPGliteManager()
    child = Mock()
    child.poll.return_value = None
    manager.process = child
    monkeypatch.setattr(manager, "_signal_child", Mock(side_effect=PermissionError))
    start = Mock()
    monkeypatch.setattr(manager, "start", start)
    with pytest.raises(RuntimeError, match="shutdown"):
        await manager.restart()
    start.assert_not_called()
    assert manager.process is child
