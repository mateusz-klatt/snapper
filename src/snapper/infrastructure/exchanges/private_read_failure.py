"""Tell a venue that is away from one that refuses a private read.

A venue that is away answers again by itself, so the start of an executor can wait for
it. A refused key stays refused until somebody changes it. The rule is narrow on
purpose: whatever isn't named here counts as a refusal.
"""

import re
import socket
import ssl
from typing import Final

import requests.exceptions
import urllib3.exceptions
from requests import Response
from urllib3.exceptions import NewConnectionError

from snapper.infrastructure.exchanges.errors import UNEXPLAINED_READ_FAILURE
from snapper.infrastructure.exchanges.errors import PrivateReadError
from snapper.infrastructure.exchanges.errors import PrivateReadFailure
from snapper.infrastructure.exchanges.execution_wire_receipts import (
    decode_private_execution_receipt,
)
from snapper.infrastructure.exchanges.kraken_rest_egress import _is_executor_vpn_presend_error
from snapper.infrastructure.exchanges.kraken_rest_egress import is_provable_presend_connect_error

TIMEOUT_OUTAGE: Final = "timeout"
_CONNECTION_OUTAGE: Final = "connection"
_TOO_MANY_REQUESTS: Final = 429
_FIRST_SERVER_ERROR: Final = 500
_BUSY_ANSWERS: Final = frozenset({"apiLimitExceeded", "Unavailable", "unavailable"})
"""Errors that Kraken Futures sends with HTTP 200 while it is busy or away."""

_RETRY_AFTER_SECONDS: Final = re.compile(r"[0-9]{1,9}")
_TIMEOUTS: Final = (
    TimeoutError,
    requests.exceptions.Timeout,
    urllib3.exceptions.TimeoutError,
)
_BROKEN_CONNECTIONS: Final = (
    ConnectionError,
    requests.exceptions.ChunkedEncodingError,
    socket.gaierror,
    ssl.SSLEOFError,
    ssl.SSLZeroReturnError,
    NewConnectionError,
    urllib3.exceptions.ProtocolError,
)
_UNCLEAR_CONNECTION_ERRORS: Final = (
    requests.exceptions.ProxyError,
    requests.exceptions.SSLError,
)
"""Connection errors of ``requests`` that can also mean a refusal, for example by a wrong
certificate or a proxy that asks for a password. Only their cause decides."""


def describe_read_error(error: BaseException) -> PrivateReadFailure:
    """Reduce an error of a private read to facts without private material.

    Args:
        error: Error of the HTTP library, still with its chain of causes.

    Returns:
        The safe facts. Without a known outage the failure counts as unexplained, but the
        route selection still learns whether the request has left.
    """
    return PrivateReadFailure(
        outage=_connection_outage(error),
        vpn_setup_failed=_is_executor_vpn_presend_error(error),
        never_sent=is_provable_presend_connect_error(error),
    )


def describe_refused_response(response: Response) -> PrivateReadFailure:
    """Describe an answer with a status other than 200.

    Args:
        response: The original answer. Its body isn't read.

    Returns:
        An outage for 429 and every 5xx, with the wait that the venue names.
    """
    status = response.status_code
    if status != _TOO_MANY_REQUESTS and status < _FIRST_SERVER_ERROR:
        return UNEXPLAINED_READ_FAILURE
    named = response.headers.get("Retry-After") or ""
    return PrivateReadFailure(
        outage=f"HTTP {status}",
        retry_after_s=float(named) if _RETRY_AFTER_SECONDS.fullmatch(named) else None,
    )


def describe_refused_body(entity: bytes) -> PrivateReadFailure:
    """Describe an answer with status 200 that isn't the expected one.

    Args:
        entity: Original body. Nothing of it is kept but a known error name.

    Returns:
        An outage only for an exact error name that means busy or away.
    """
    try:
        document = decode_private_execution_receipt(entity)
    except (ValueError, UnicodeError, RecursionError):
        return UNEXPLAINED_READ_FAILURE
    error = document.get("error")
    if document.get("result") == "error" and isinstance(error, str) and error in _BUSY_ANSWERS:
        return PrivateReadFailure(outage=error)
    return UNEXPLAINED_READ_FAILURE


def read_failure_of(error: BaseException) -> PrivateReadFailure:
    """Return the facts that a guarded read attached to its error.

    An error from elsewhere, for example from the database, says nothing about the venue.

    Args:
        error: Error that ended the whole preparation.

    Returns:
        The attached facts, or an unexplained failure.
    """
    return error.failure if isinstance(error, PrivateReadError) else UNEXPLAINED_READ_FAILURE


def _connection_outage(error: BaseException) -> str:
    """Look for a timeout or a broken connection in the chain of causes.

    urllib3 counts a refused connection among its timeouts. Here it has its own name.
    """
    outage = ""
    seen: set[int] = set()
    current: BaseException | None = error
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        if isinstance(current, _TIMEOUTS) and not isinstance(current, NewConnectionError):
            return TIMEOUT_OUTAGE
        if isinstance(current, _BROKEN_CONNECTIONS) or (
            isinstance(current, requests.exceptions.ConnectionError)
            and not isinstance(current, _UNCLEAR_CONNECTION_ERRORS)
        ):
            outage = _CONNECTION_OUTAGE
        current = current.__cause__ or current.__context__
    return outage
