"""Exercise listener readiness across the full retry window."""

from unittest.mock import Mock
from unittest.mock import patch

import pytest

from py_pglite.config import PGliteConfig
from py_pglite.manager import PGliteManager


@pytest.mark.parametrize("mode", ["unix", "tcp"])
@pytest.mark.parametrize(
    ("outcome", "refusals"),
    [
        ("success", 0),
        ("success", 1),
        ("success", 2),
        ("success", 3),
        ("deadline", 4),
        ("child-exit", 0),
        ("child-exit", 1),
        ("child-exit", 2),
        ("child-exit", 3),
    ],
)
def test_readiness_attempt_boundaries(tmp_path, mode, outcome, refusals):
    """Cover every attempt under a two-second deadline and early child exit.

    The fake clock advances 0.5 seconds per refusal, so attempts at 0,
    0.5, 1, and 1.5 seconds are eligible; the next is not. Distinct
    sockets expose leaks and probes beyond either terminal condition.
    """
    manager = PGliteManager(
        PGliteConfig(
            socket_path=str(tmp_path / ".s.PGSQL.5432"),
            use_tcp=mode == "tcp",
            tcp_port=5432,
            timeout=2,
        )
    )
    mock_process = Mock()
    if outcome == "child-exit":
        mock_process.poll.side_effect = [None] * refusals + [1]
        mock_process.communicate.return_value = ("child exited", "")
    else:
        mock_process.poll.return_value = None

    attempt_count = refusals + (outcome == "success")
    sockets = [Mock() for _ in range(attempt_count)]
    for failed_socket in sockets[:refusals]:
        failed_socket.connect.side_effect = OSError("listener not ready")
    elapsed = [0.0]

    def advance_clock(delay):
        elapsed[0] += delay

    with (
        patch.object(manager, "_kill_existing_processes"),
        patch.object(manager, "_cleanup_socket"),
        patch.object(manager, "_setup_work_dir", return_value=tmp_path),
        patch.object(manager, "_install_dependencies"),
        patch("os.getcwd", return_value="/original/dir"),
        patch("os.chdir"),
        patch("subprocess.Popen", return_value=mock_process),
        patch("pathlib.Path.exists", return_value=True),
        patch("socket.socket", side_effect=sockets) as socket_class,
        patch("time.time", side_effect=lambda: elapsed[0]),
        patch("time.sleep", side_effect=advance_clock) as sleep,
    ):
        if outcome == "success":
            manager.start()
        elif outcome == "deadline":
            with pytest.raises(RuntimeError, match="failed to start within"):
                manager.start()
        else:
            with pytest.raises(RuntimeError, match="died during startup"):
                manager.start()

    assert socket_class.call_count == attempt_count
    for attempt_socket in sockets:
        attempt_socket.connect.assert_called_once()
        attempt_socket.close.assert_called_once()
    assert sleep.call_count == refusals
    assert elapsed[0] == 0.5 * refusals
    if outcome == "deadline":
        mock_process.terminate.assert_called_once()
    else:
        mock_process.terminate.assert_not_called()
