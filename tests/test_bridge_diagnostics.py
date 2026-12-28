"""Check bridge diagnostics without forwarding statement data."""

import io
import logging
import subprocess

from importlib.resources import files

import pytest

from py_pglite.diagnostics import forward_events
from py_pglite.manager import PGliteManager


def test_protocol_diagnostics(caplog: pytest.LogCaptureFixture) -> None:
    """Drive disconnect cleanup and upstream failure with the shipped scheduler."""
    source = files("py_pglite").joinpath("cycles.cjs").read_text()
    scenario = """
    const server = {queryQueue: {
      async enqueue(id) { if (id === 3) throw new Error("private parameter"); },
      async clearTransactionIfNeeded() {},
      getQueueLength: () => 0,
    }};
    protectQueryCycles(server, {isInTransaction: () => true});
    const queue = server.queryQueue;
    (async () => {
      await queue.enqueue(1, Buffer.from("B"));
      const pending = queue.enqueue(2, Buffer.from("Q")).catch(() => {});
      queue.clearQueueForHandler(2);
      await pending;
      await queue.clearTransactionIfNeeded(1);
      await queue.enqueue(3, Buffer.from("Q")).catch(() => {});
    })().catch(() => {process.exitCode = 1;});
    """
    result = subprocess.run(
        ["node", "-e", source + scenario],
        text=True,
        capture_output=True,
        timeout=10,
        check=True,
    )

    logger = logging.getLogger("test.bridge")
    caplog.set_level(logging.DEBUG, logger=logger.name)
    forward_events(io.StringIO(result.stderr + "private parameter\n"), logger)
    assert "private parameter" not in caplog.text
    assert [(record.levelname, record.message) for record in caplog.records] == [
        ("WARNING", "Bridge rejected queued frames count=1"),
        ("DEBUG", "Bridge draining abandoned cycle"),
        ("DEBUG", "Bridge disconnect transaction=true"),
        ("WARNING", "Bridge execution failed"),
    ]


def test_foreign_identity_is_reported(caplog: pytest.LogCaptureFixture) -> None:
    """An ownership conflict must leave the original proof intact."""
    manager = PGliteManager()
    manager._record_socket((1, 2))
    manager._record_socket((1, 3))
    assert manager._owned_socket_identity == (1, 2)
    assert "identity mismatch" in caplog.text


def test_pipe_reader_filters_untrusted_messages() -> None:
    """Drain the pipe asynchronously without disclosing unknown messages."""
    from threading import Event
    from unittest.mock import Mock

    from py_pglite.diagnostics import drain_output

    done = Event()
    logger = Mock()
    logger.log.side_effect = lambda *_args: done.set()
    stream = io.StringIO("PHLUMP user data\nPHLUMP release-failed\n")
    drain_output(stream, logger)
    assert done.wait(2)
    logger.log.assert_called_once_with(
        logging.WARNING, "Bridge disconnect cleanup failed"
    )
