"""Decide whether the manager's child has bound its TCP or Unix listener.

``connect_listener`` bounds each socket attempt by the remaining deadline;
``ProbeSchedule`` injects its clock, sleep and probe for deterministic tests.
``wait_for_listener`` checks the child before and after a successful probe.
On expiry it terminates the child, waits five seconds, then kills a child
that still has not exited. ``PGliteManager`` supplies the child-specific
listening signal before allowing a transport probe.
"""

import logging
import socket
import subprocess  # nosec B404 - observe the owned child only
import time

from collections.abc import Callable
from contextlib import closing
from dataclasses import dataclass
from enum import Enum
from enum import auto
from pathlib import Path

from py_pglite.config import PGliteConfig
from py_pglite.ownership import PendingReadinessError


_LOG = logging.getLogger(__name__)


def connect_listener(
    config: PGliteConfig,
    timeout: float,
    factory: Callable[..., socket.socket] | None = None,
) -> None:
    """Attempt one bounded connection and close even refused probe sockets."""
    if config.use_tcp:
        family = socket.AF_INET
        address: str | tuple[str, int] = (config.tcp_host, config.tcp_port)
    else:
        if not Path(config.socket_path).exists():
            raise FileNotFoundError(config.socket_path)
        family = socket.AF_UNIX
        address = config.socket_path
    create = factory or socket.socket
    with closing(create(family, socket.SOCK_STREAM)) as probe:
        probe.settimeout(min(1.0, timeout))
        probe.connect(address)


@dataclass(frozen=True)
class ProbeSchedule:
    """Supply the independent clock, delay and transport for startup."""

    now: Callable[[], float] = time.monotonic
    sleep: Callable[[float], None] = time.sleep
    probe: Callable[[PGliteConfig, float], tuple[int, int] | None] = connect_listener
    logger: logging.Logger = _LOG


class _Outcome(Enum):
    READY = auto()
    EXITED = auto()
    EXPIRED = auto()


def _poll(
    process: subprocess.Popen, config: PGliteConfig, schedule: ProbeSchedule
) -> tuple[_Outcome, int, tuple[int, int] | None]:
    """Stop at the first terminal event without changing the child."""
    deadline = schedule.now() + config.timeout
    attempts = 0
    last_error = "no refusal"
    while (remaining := deadline - schedule.now()) > 0:
        if process.poll() is not None:
            return _Outcome.EXITED, attempts, None
        attempts += 1
        try:
            identity = schedule.probe(config, remaining)
        except (
            PendingReadinessError,
            ConnectionRefusedError,
            FileNotFoundError,
            TimeoutError,
        ) as exc:
            last_error = f"{type(exc).__name__}: {exc}"
            schedule.logger.debug(
                "Listener probe refused attempt=%d remaining=%.3f error=%s",
                attempts,
                remaining,
                type(exc).__name__,
            )
            schedule.sleep(min(0.5, max(0.0, deadline - schedule.now())))
        else:
            if process.poll() is not None:
                return _Outcome.EXITED, attempts, None
            if schedule.now() >= deadline:
                return _Outcome.EXPIRED, attempts, None
            return _Outcome.READY, attempts, identity
    schedule.logger.warning("Last listener probe result: %s", last_error)
    return _Outcome.EXPIRED, attempts, None


def wait_for_listener(
    process: subprocess.Popen,
    config: PGliteConfig,
    schedule: ProbeSchedule | None = None,
) -> tuple[int, int] | None:
    """Wait for the private listener and reap a child that misses its deadline."""
    active = schedule or ProbeSchedule()
    endpoint = (
        f"tcp://{config.tcp_host}:{config.tcp_port}"
        if config.use_tcp
        else f"unix:{config.socket_path}"
    )
    start = active.now()
    active.logger.info(
        "Waiting for listener endpoint=%s timeout=%s", endpoint, config.timeout
    )
    outcome, count, identity = _poll(process, config, active)
    elapsed = active.now() - start
    if outcome is _Outcome.READY:
        active.logger.info(
            "Listener ready endpoint=%s attempts=%d elapsed=%.3f",
            endpoint,
            count,
            elapsed,
        )
        return identity
    if outcome is _Outcome.EXITED:
        active.logger.error(
            "Listener exited endpoint=%s status=%s attempts=%d",
            endpoint,
            process.returncode,
            count,
        )
        raise RuntimeError(
            f"PGlite process died during startup. Output: {_startup_output(process)}"
        )
    active.logger.warning(
        "Listener deadline expired endpoint=%s attempts=%d elapsed=%.3f",
        endpoint,
        count,
        elapsed,
    )
    try:
        _stop_stalled_child(process, active.logger)
    except (OSError, subprocess.TimeoutExpired) as error:
        active.logger.error("Listener shutdown unconfirmed: %s", error)
    raise RuntimeError(
        f"PGlite server failed to start within {config.timeout} seconds at {endpoint}"
    )


def _startup_output(process: subprocess.Popen) -> str:
    """Bound diagnostics even when a descendant holds the output pipe open."""
    try:
        stdout, _ = process.communicate(timeout=2)
    except subprocess.TimeoutExpired:
        return "Process output timeout"
    return stdout[:1000] if stdout else "No output"


def _stop_stalled_child(process: subprocess.Popen, logger: logging.Logger) -> None:
    """Escalate only if the child ignores termination."""
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            logger.warning("Listener ignored termination, escalating to kill")
            process.kill()
            process.wait(timeout=2)
