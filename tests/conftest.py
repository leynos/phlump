"""Supply an isolated child handle for shutdown policy tests."""

from unittest.mock import Mock

import pytest

from py_pglite.manager import PGliteManager


@pytest.fixture
def owned_child() -> tuple[PGliteManager, Mock]:
    """Give each test a fresh manager with its own simulated child."""
    manager = PGliteManager()
    child = Mock(pid=1234)
    child.poll.return_value = None
    manager.process = child
    return manager, child
