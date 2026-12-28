"""Drain the ready child's pipe and forward only fixed protocol diagnostics.

Startup retains exclusive use of the pipe until the listener succeeds.
Afterwards the child owns the writer and its exit ends the reader. Never
forward arbitrary console text, SQL, bound parameters or error messages.
"""

import logging
import re

from collections.abc import Iterable
from io import TextIOBase
from threading import Thread
from typing import TextIO


_EVENTS = {
    "stopped": (logging.INFO, "Server stopped and database closed"),
    "shutdown-failed": (logging.ERROR, "Bridge shutdown failed"),
    "drain": (logging.DEBUG, "Bridge draining abandoned cycle"),
    "transaction=true": (logging.DEBUG, "Bridge disconnect transaction=true"),
    "transaction=false": (logging.DEBUG, "Bridge disconnect transaction=false"),
    "execute-failed": (logging.WARNING, "Bridge execution failed"),
    "release-failed": (logging.WARNING, "Bridge disconnect cleanup failed"),
}


def forward_events(lines: Iterable[str], logger: logging.Logger) -> None:
    """Decode an allowlist and ignore all other child output."""
    for line in lines:
        if not line.startswith("PHLUMP "):
            continue
        event = line[7:].strip()
        if event in _EVENTS:
            logger.log(*_EVENTS[event])
        elif match := re.fullmatch(r"rejected=([0-9]{1,10})", event):
            logger.warning("Bridge rejected queued frames count=%s", match[1])


def drain_output(stream: TextIO | None, logger: logging.Logger) -> Thread | None:
    """Start one reader per live pipe, independent of subsequent restarts."""
    if isinstance(stream, TextIOBase):
        reader = Thread(target=forward_events, args=(stream, logger), daemon=True)
        reader.start()
        return reader
    return None
