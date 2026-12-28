"""Exercise listener deadlines without spawning a server or sleeping.

The explicit two-second matrix covers the Ghillie contract. Generated
schedules vary the timeout, listener availability and child lifetime.
"""

from pathlib import Path
from unittest.mock import Mock

import pytest

from hypothesis import given
from hypothesis import settings
from hypothesis import strategies as st

from py_pglite.config import PGliteConfig
from py_pglite.readiness import ProbeSchedule
from py_pglite.readiness import connect_listener
from py_pglite.readiness import wait_for_listener


def _exercise(transport: str, timeout: int, refusals: int, exit_at: int) -> None:
    """Check ownership and terminal action against an independent discrete model."""
    config = PGliteConfig(
        socket_path=str(Path.cwd()),
        use_tcp=transport == "tcp",
        tcp_port=5432,
        timeout=timeout,
    )
    attempts = min(timeout * 2, refusals + 1, exit_at)
    label = f"{transport=} {timeout=} {refusals=} {exit_at=}"
    child = Mock()
    child.poll.side_effect = lambda: int(len(sockets) >= exit_at) or None
    child.communicate.return_value = ("exited", "")
    sockets: list[Mock] = []
    now = 0.0

    def sleep(delay: float) -> None:
        nonlocal now
        now += delay

    def factory(*_args: object) -> Mock:
        sock = Mock()
        if len(sockets) < refusals:
            sock.connect.side_effect = ConnectionRefusedError
        sockets.append(sock)
        return sock

    schedule = ProbeSchedule(
        now=lambda: now, sleep=sleep, probe=lambda cfg: connect_listener(cfg, factory)
    )
    if refusals < min(exit_at, timeout * 2):
        wait_for_listener(child, config, schedule)
    elif exit_at < timeout * 2:
        with pytest.raises(RuntimeError, match="died during startup"):
            wait_for_listener(child, config, schedule)
    else:
        with pytest.raises(RuntimeError, match="failed to start within"):
            wait_for_listener(child, config, schedule)
    assert len(sockets) == attempts, label
    assert all(s.connect.call_count == s.close.call_count == 1 for s in sockets), label
    assert now == min(attempts, refusals) * 0.5, label
    assert child.terminate.call_count == int(
        timeout * 2 <= refusals and timeout * 2 < exit_at
    ), label


@pytest.mark.parametrize("mode", ["unix", "tcp"])
@pytest.mark.parametrize(
    ("outcome", "refusals"),
    [(outcome, n) for outcome in ("success", "child-exit") for n in range(4)]
    + [("deadline", 4)],
)
def test_readiness_attempt_boundaries(mode: str, outcome: str, refusals: int) -> None:
    """Cover success and early exit at every eligible half-second."""
    _exercise(mode, 2, refusals, refusals if outcome == "child-exit" else 5)


@settings(derandomize=True, deadline=None)
@given(
    st.sampled_from(["unix", "tcp"]),
    st.integers(1, 8),
    st.integers(0, 17),
    st.integers(0, 17),
)
def test_probe_schedule(mode: str, timeout: int, refusals: int, exit_at: int) -> None:
    """Stop at the earliest of success, expiry and early child exit."""
    _exercise(mode, timeout, refusals, exit_at)


@pytest.mark.parametrize("outcome", ["success", "timeout", "exit"])
def test_probe_diagnostics(caplog: pytest.LogCaptureFixture, outcome: str) -> None:
    """Log the endpoint and terminal event without exposing credentials."""
    caplog.set_level("DEBUG", logger="py_pglite.readiness")
    child = Mock(returncode=42)
    child.poll.return_value = 42 if outcome == "exit" else None
    child.communicate.return_value = ("exit", "")
    config = PGliteConfig(use_tcp=True, tcp_host="127.0.0.1", tcp_port=5432, timeout=1)
    ticks = iter([0.0, 0.0, 0.0, 0.1, 1.0, 1.0])
    probe = Mock(side_effect=ConnectionRefusedError if outcome == "timeout" else None)
    schedule = ProbeSchedule(now=ticks.__next__, sleep=Mock(), probe=probe)
    if outcome == "success":
        wait_for_listener(child, config, schedule)
        assert "Listener ready" in caplog.text and "attempts=1" in caplog.text, (
            caplog.text
        )
    elif outcome == "exit":
        with pytest.raises(RuntimeError, match="died during startup"):
            wait_for_listener(child, config, schedule)
        assert "Listener exited" in caplog.text and "status=42" in caplog.text, (
            caplog.text
        )
    else:
        with pytest.raises(RuntimeError, match="127.0.0.1:5432"):
            wait_for_listener(child, config, schedule)
        assert "Listener deadline expired" in caplog.text, caplog.text
        assert "error=ConnectionRefusedError" in caplog.text, caplog.text
    assert "endpoint=tcp://127.0.0.1:5432" in caplog.text, caplog.text
