"""Decode one atomic publication without mutating manager or socket state."""

import json

from pathlib import Path


class InvalidReadinessError(RuntimeError):
    """The published proof cannot identify this generation's endpoint."""


class PendingReadinessError(OSError):
    """The listener has not published a marker yet."""


def _read_marker_payload(marker: Path) -> dict[str, object]:
    """Reject an absent, partial or malformed child marker."""
    try:
        payload = json.loads(marker.read_text())
    except (UnicodeDecodeError, ValueError, RecursionError) as exc:
        raise InvalidReadinessError("Malformed readiness marker") from exc
    except FileNotFoundError as exc:
        raise PendingReadinessError("Child has not published readiness") from exc
    if not isinstance(payload, dict):
        raise InvalidReadinessError("Invalid readiness marker")
    return payload


def _decimal_identity(value: object) -> int:
    """Decode a child-published BigInt without accepting coercible values."""
    if not isinstance(value, str) or not value.isdecimal():
        raise InvalidReadinessError("Invalid socket identity")
    # A device or inode fits in 64 bits. Reject oversized input before
    # conversion so a malformed marker cannot mask a startup exception.
    if len(value) > 20:
        raise InvalidReadinessError("Invalid socket identity")
    return int(value)


def _parse_socket_identity(use_tcp: bool, socket: object) -> tuple[int, int] | None:
    """Require the marker's socket payload to match this transport."""
    if use_tcp:
        if socket is not None:
            raise InvalidReadinessError("TCP readiness contained a Unix socket")
        return None
    if not isinstance(socket, dict):
        raise InvalidReadinessError("Unix readiness lacks socket identity")
    device = _decimal_identity(socket.get("dev"))
    inode = _decimal_identity(socket.get("ino"))
    return device, inode


def read_identity(
    marker: Path, pid: int, token: str, use_tcp: bool
) -> tuple[int, int] | None:
    """Read only a complete marker from this child and startup generation."""
    payload = _read_marker_payload(marker)
    if payload.get("pid") != pid:
        raise InvalidReadinessError("Readiness signal belongs to another child")
    if payload.get("token") != token:
        raise InvalidReadinessError("Readiness signal belongs to another child")
    return _parse_socket_identity(use_tcp, payload.get("socket"))
