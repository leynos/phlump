"""Bound listener probes by the child lifetime and the startup deadline."""

import socket
import subprocess  # nosec B404 - observe the owned child only
import time

from contextlib import closing
from pathlib import Path

from py_pglite.config import PGliteConfig


def _can_connect(config: PGliteConfig) -> bool:
    """Close each probe, including a refused connection to a stale path."""
    if config.use_tcp:
        family = socket.AF_INET
        address: str | tuple[str, int] = (config.tcp_host, config.tcp_port)
    else:
        if not Path(config.socket_path).exists():
            return False
        family = socket.AF_UNIX
        address = config.socket_path
    try:
        with closing(socket.socket(family, socket.SOCK_STREAM)) as probe:
            probe.settimeout(1)
            probe.connect(address)
    except OSError:
        return False
    return True


def _startup_output(process: subprocess.Popen) -> str:
    """Bound diagnostics even when a descendant holds the output pipe open."""
    try:
        stdout, _ = process.communicate(timeout=2)
    except subprocess.TimeoutExpired:
        return "Process output timeout"
    return stdout[:1000] if stdout else "No output"


def wait_for_listener(process: subprocess.Popen, config: PGliteConfig) -> None:
    """Wait for a successful connection, terminating a stalled child on timeout."""
    started = time.time()
    while time.time() - started < config.timeout:
        if process.poll() is not None:
            raise RuntimeError(
                f"PGlite process died during startup. Output: {_startup_output(process)}"
            )
        if _can_connect(config):
            return
        time.sleep(0.5)
    _stop_stalled_child(process)
    raise RuntimeError(f"PGlite server failed to start within {config.timeout} seconds")


def _stop_stalled_child(process: subprocess.Popen) -> None:
    """Escalate only if the child ignores termination."""
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()
