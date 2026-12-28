"""Exercise listener deadlines with deterministic schedules and real scripts.

The explicit two-second matrix covers the Ghillie contract. Generated
schedules vary the timeout, listener availability and child lifetime. The
integration cases exercise the generated JavaScript listener with Node.
"""

import logging
import socket
import subprocess

from pathlib import Path
from unittest.mock import Mock
from unittest.mock import call

import pytest

from hypothesis import given
from hypothesis import settings
from hypothesis import strategies as st

from py_pglite.config import PGliteConfig
from py_pglite.manager import PGliteManager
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
    attempts = 0
    outcome = "deadline"
    for _ in range(timeout * 2):
        if attempts >= exit_at:
            outcome = "child-exit"
            break
        attempts += 1
        if attempts <= refusals:
            continue
        outcome = "child-exit" if attempts >= exit_at else "success"
        break
    label = f"{transport=} {timeout=} {refusals=} {exit_at=}"
    child = Mock()
    child.poll.side_effect = lambda: int(len(sockets) >= exit_at) or None
    child.communicate.return_value = ("exited", "")
    sockets: list[Mock] = []
    now = 0.0

    def sleep(delay: float) -> None:
        nonlocal now
        now += delay

    def factory(family: int, kind: int) -> Mock:
        assert family == (socket.AF_INET if transport == "tcp" else socket.AF_UNIX)
        assert kind == socket.SOCK_STREAM
        sock = Mock()
        if len(sockets) < refusals:
            sock.connect.side_effect = ConnectionRefusedError
        sockets.append(sock)
        return sock

    schedule = ProbeSchedule(
        now=lambda: now,
        sleep=sleep,
        probe=lambda cfg, remaining: connect_listener(cfg, remaining, factory),
    )
    if outcome == "success":
        wait_for_listener(child, config, schedule)
    elif outcome == "child-exit":
        with pytest.raises(RuntimeError, match="died during startup"):
            wait_for_listener(child, config, schedule)
    else:
        with pytest.raises(RuntimeError, match="failed to start within"):
            wait_for_listener(child, config, schedule)
    assert len(sockets) == attempts, label
    assert all(s.connect.call_count == s.close.call_count == 1 for s in sockets), label
    address = (config.tcp_host, 5432) if transport == "tcp" else str(Path.cwd())
    for sock in sockets:
        sock.connect.assert_called_once_with(address)
    assert now == min(attempts, refusals) * 0.5, label
    assert child.terminate.call_count == int(
        outcome == "deadline" and attempts < exit_at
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


def test_probe_timeout_uses_remaining_startup_budget() -> None:
    """A connect must not consume a full second near the deadline."""
    listener = Mock()
    config = PGliteConfig(use_tcp=True)
    connect_listener(config, factory=lambda *_args: listener, timeout=0.2)
    listener.settimeout.assert_called_once_with(0.2)
    listener.close.assert_called_once()


def test_slow_success_after_deadline_is_not_ready() -> None:
    """The deadline still applies when a connect eventually succeeds."""
    now = 0.0

    def slow_probe(*_args: object) -> None:
        nonlocal now
        now = 1.1

    child = Mock()
    child.poll.return_value = None
    config = PGliteConfig(use_tcp=True, timeout=1)
    schedule = ProbeSchedule(now=lambda: now, sleep=Mock(), probe=slow_probe)
    with pytest.raises(RuntimeError, match="failed to start within"):
        wait_for_listener(child, config, schedule)
    child.terminate.assert_called_once()


def test_child_exit_during_successful_probe_is_not_ready() -> None:
    """A listener cannot outlive the child that was supposed to own it."""
    status = None

    def probe(*_args: object) -> None:
        nonlocal status
        status = 17

    child = Mock(returncode=17)
    child.poll.side_effect = lambda: status
    child.communicate.return_value = ("exited", "")
    config = PGliteConfig(use_tcp=True, timeout=1)
    schedule = ProbeSchedule(now=lambda: 0.0, sleep=Mock(), probe=probe)
    with pytest.raises(RuntimeError, match="died during startup"):
        wait_for_listener(child, config, schedule)
    child.terminate.assert_not_called()


def test_manager_propagates_startup_diagnostics() -> None:
    """A configured application handler receives the manager's probe records."""
    application = logging.getLogger("py_pglite.manager")
    previous = application.level
    handler = Mock(level=logging.INFO)
    application.addHandler(handler)
    try:
        manager = PGliteManager(PGliteConfig(log_level="INFO"))
        child = Mock()
        child.poll.return_value = None
        schedule = ProbeSchedule(probe=Mock(), logger=manager.logger)
        wait_for_listener(child, manager.config, schedule)
        assert "Listener ready" in handler.handle.call_args.args[0].getMessage()
        assert application.level == previous
    finally:
        application.removeHandler(handler)


def test_manager_configures_readiness_logging() -> None:
    """One manager must not reconfigure another or an application handler."""
    shared = logging.getLogger("py_pglite.readiness")
    before = list(shared.handlers), shared.level
    info = PGliteManager(PGliteConfig(log_level="INFO"))
    debug = PGliteManager(PGliteConfig(log_level="DEBUG"))
    assert not info.logger.isEnabledFor(logging.DEBUG)
    assert debug.logger.isEnabledFor(logging.DEBUG)
    assert (shared.handlers, shared.level) == before


@pytest.mark.parametrize("signal_error", [True, False])
def test_cleanup_cannot_displace_the_deadline(
    caplog: pytest.LogCaptureFixture, signal_error: bool
) -> None:
    """A stalled child must never force an unbounded wait."""
    child = Mock()
    child.poll.return_value = None
    if signal_error:
        child.terminate.side_effect = PermissionError("signal rejected")
    child.wait.side_effect = subprocess.TimeoutExpired("node", 5)
    now = 0.0

    def advance(seconds: float) -> None:
        nonlocal now
        now += seconds

    schedule = ProbeSchedule(
        now=lambda: now,
        sleep=advance,
        probe=Mock(
            side_effect=ConnectionRefusedError("Child socket changed after bind")
        ),
    )
    with pytest.raises(RuntimeError, match="failed to start within"):
        wait_for_listener(child, PGliteConfig(timeout=1), schedule)
    assert "Child socket changed after bind" in caplog.text
    assert "shutdown" in caplog.text
    if signal_error:
        child.wait.assert_not_called()
    else:
        child.kill.assert_called_once_with()
        assert child.wait.call_args_list == [call(timeout=5), call(timeout=2)]


@pytest.fixture(scope="module")
def runtime_modules(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """Install the pinned bridge once for real generated-script checks."""
    root = tmp_path_factory.mktemp("readiness-runtime")
    bootstrap = PGliteManager(PGliteConfig(work_dir=root))
    bootstrap._setup_work_dir()
    bootstrap._install_dependencies(root)
    return root / "node_modules"


@pytest.mark.parametrize("transport", ["tcp", "unix"])
def test_foreign_listener_is_not_child_ready(
    transport: str,
    runtime_modules: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Only the generated child's listening event can authorize readiness."""
    monkeypatch.setenv("NODE_PATH", str(runtime_modules))
    family = socket.AF_INET if transport == "tcp" else socket.AF_UNIX
    address = (
        ("127.0.0.1", 0) if transport == "tcp" else str(tmp_path / ".s.PGSQL.5432")
    )
    with socket.socket(family, socket.SOCK_STREAM) as peer:
        peer.bind(address)
        peer.listen()
        port = peer.getsockname()[1] if transport == "tcp" else 5432
        config = PGliteConfig(
            work_dir=tmp_path / "server",
            socket_path=str(address)
            if transport == "unix"
            else str(tmp_path / ".s.PGSQL.5432"),
            use_tcp=transport == "tcp",
            tcp_port=port,
            auto_install_deps=False,
            timeout=15,
        )
        manager = PGliteManager(config)
        try:
            with pytest.raises(
                RuntimeError,
                match="died during startup|failed to start|socket already exists",
            ):
                manager.start()
        finally:
            manager.stop()
        with socket.socket(family, socket.SOCK_STREAM) as client:
            client.connect(peer.getsockname())


def test_private_unix_listener_starts_from_generated_script(
    runtime_modules: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The generated bridge emits readiness after its private Unix bind."""
    monkeypatch.setenv("NODE_PATH", str(runtime_modules))
    config = PGliteConfig(
        work_dir=tmp_path / "server",
        socket_path=str(tmp_path / ".s.PGSQL.5432"),
        auto_install_deps=False,
        timeout=15,
    )
    with PGliteManager(config) as manager:
        assert manager.is_running()
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as client:
            client.connect(config.socket_path)


def test_existing_incompatible_script_is_rejected(tmp_path: Path) -> None:
    """A stale bridge cannot silently omit the readiness event."""
    manager = PGliteManager(PGliteConfig(work_dir=tmp_path))
    (tmp_path / "pglite_manager.js").write_text("// stale bridge")
    with pytest.raises(RuntimeError, match="Incompatible PGlite manager script"):
        manager._setup_work_dir()


@pytest.mark.parametrize("use_tcp", [False, True])
def test_listener_capacity(use_tcp: bool) -> None:
    """Keep both transports at the capacity exercised by the client matrix."""
    manager = PGliteManager(PGliteConfig(use_tcp=use_tcp, tcp_port=5423))
    assert "maxConnections: 32," in manager._listener_script()
