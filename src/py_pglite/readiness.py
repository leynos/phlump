"""Bound TCP and Unix readiness checks for PGliteManager.start.

The polling policy accepts a clock and transport probe. The manager delegates
startup diagnostics and stalled-child termination here so failed probes never
outlive the startup window or publish a server that has already exited.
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


_LOG = logging.getLogger(__name__)


def connect_listener(
    config: PGliteConfig, factory: Callable[..., socket.socket] | None = None
) -> None:
    """Attempt a single connection and close even refused probe sockets."""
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
        probe.settimeout(1)
        probe.connect(address)


@dataclass(frozen=True)
class ProbeSchedule:
    """Supply the independent clock, delay and transport for startup."""

    now: Callable[[], float] = time.monotonic
    sleep: Callable[[float], None] = time.sleep
    probe: Callable[[PGliteConfig], None] = connect_listener


class _Outcome(Enum):
    READY = auto()
    EXITED = auto()
    EXPIRED = auto()


def _poll(
    process: subprocess.Popen, config: PGliteConfig, schedule: ProbeSchedule
) -> tuple[_Outcome, int]:
    """Stop at the first terminal event without changing the child."""
    start = schedule.now()
    attempts = 0
    while (elapsed := schedule.now() - start) < config.timeout:
        if process.poll() is not None:
            return _Outcome.EXITED, attempts
        attempts += 1
        try:
            schedule.probe(config)
        except OSError as exc:
            _LOG.debug(
                "Listener probe refused attempt=%d elapsed=%.3f error=%s",
                attempts,
                elapsed,
                type(exc).__name__,
            )
            schedule.sleep(
                min(0.5, max(0.0, config.timeout - (schedule.now() - start)))
            )
        else:
            return _Outcome.READY, attempts
    return _Outcome.EXPIRED, attempts


def wait_for_listener(
    process: subprocess.Popen,
    config: PGliteConfig,
    schedule: ProbeSchedule | None = None,
) -> None:
    """Wait for the private listener and reap a child that misses its deadline."""
    active = schedule or ProbeSchedule()
    endpoint = (
        f"tcp://{config.tcp_host}:{config.tcp_port}"
        if config.use_tcp
        else f"unix:{config.socket_path}"
    )
    start = active.now()
    _LOG.info("Waiting for listener endpoint=%s timeout=%s", endpoint, config.timeout)
    outcome, count = _poll(process, config, active)
    elapsed = active.now() - start
    if outcome is _Outcome.READY:
        _LOG.info(
            "Listener ready endpoint=%s attempts=%d elapsed=%.3f",
            endpoint,
            count,
            elapsed,
        )
        return
    if outcome is _Outcome.EXITED:
        _LOG.error(
            "Listener exited endpoint=%s status=%s attempts=%d",
            endpoint,
            process.returncode,
            count,
        )
        raise RuntimeError(
            f"PGlite process died during startup. Output: {_startup_output(process)}"
        )
    _LOG.warning(
        "Listener deadline expired endpoint=%s attempts=%d elapsed=%.3f",
        endpoint,
        count,
        elapsed,
    )
    _stop_stalled_child(process)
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


def _stop_stalled_child(process: subprocess.Popen) -> None:
    """Escalate only if the child ignores termination."""
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            _LOG.warning("Listener ignored termination, escalating to kill")
            process.kill()
            process.wait()
