"""A failed private read says whether the venue is away, and nothing private."""

import socket
import ssl

import pytest
import requests.exceptions
import urllib3.exceptions
from requests import Response
from urllib3.connection import HTTPSConnection

from snapper.infrastructure.exchanges.errors import UNEXPLAINED_READ_FAILURE
from snapper.infrastructure.exchanges.errors import PrivateReadError
from snapper.infrastructure.exchanges.errors import PrivateReadFailure
from snapper.infrastructure.exchanges.private_read_failure import describe_read_error
from snapper.infrastructure.exchanges.private_read_failure import describe_refused_body
from snapper.infrastructure.exchanges.private_read_failure import describe_refused_response
from snapper.infrastructure.exchanges.private_read_failure import read_failure_of

_UNREACHED = urllib3.exceptions.NewConnectionError(HTTPSConnection("venue.invalid"), "refused")


def _caused(error: Exception, cause: Exception) -> Exception:
    """Return an error that wraps another one, as the HTTP library does."""
    error.__cause__ = cause
    return error


@pytest.mark.parametrize(
    ("error", "outage"),
    [
        (requests.exceptions.ConnectTimeout(), "timeout"),
        (requests.exceptions.ReadTimeout(), "timeout"),
        (TimeoutError(), "timeout"),
        (_caused(requests.exceptions.ConnectionError(), TimeoutError()), "timeout"),
        (requests.exceptions.ConnectionError(), "connection"),
        (requests.exceptions.ChunkedEncodingError(), "connection"),
        (ConnectionResetError(), "connection"),
        (socket.gaierror(), "connection"),
        (_caused(requests.exceptions.ProxyError(), _UNREACHED), "connection"),
        (_caused(requests.exceptions.SSLError(), ssl.SSLEOFError()), "connection"),
        (_caused(requests.exceptions.SSLError(), ssl.SSLCertVerificationError()), ""),
        (_caused(requests.exceptions.ProxyError(), OSError("407 password required")), ""),
        (requests.exceptions.InvalidHeader(), ""),
        (ValueError("signing failed"), ""),
    ],
)
def test_only_timeouts_and_broken_connections_are_outages(error: Exception, outage: str) -> None:
    """Wait for a venue that can't be reached, but not for one that refuses.

    Given: An error of the HTTP library with its cause.
    When: The read reduces it to safe facts.
    Then: A timeout and a broken connection are named. A wrong certificate, a proxy that
        wants a password, and any other error aren't outages.
    """
    assert describe_read_error(error).outage == outage


def test_a_chain_of_causes_that_bites_its_tail_has_an_end() -> None:
    """Look at every error of the chain once.

    Given: Two errors that are each other's cause.
    When: The read looks for an outage.
    Then: It ends, and finds none.
    """
    first = ValueError("first")
    first.__cause__ = _caused(ValueError("second"), first)
    assert describe_read_error(first) == UNEXPLAINED_READ_FAILURE


def test_the_route_selection_still_learns_whether_the_request_left() -> None:
    """Keep what decides about a second route.

    Given: A connection that didn't come about, and an answer that didn't come.
    When: The read reduces both errors.
    Then: Only the first one allows another route, because nothing was sent.
    """
    assert describe_read_error(requests.exceptions.ConnectTimeout()) == PrivateReadFailure(
        outage="timeout", vpn_setup_failed=True, never_sent=True
    )
    assert describe_read_error(requests.exceptions.ReadTimeout()) == PrivateReadFailure(
        outage="timeout"
    )


@pytest.mark.parametrize(
    ("status", "retry_after", "expected"),
    [
        (429, "7", PrivateReadFailure(outage="HTTP 429", retry_after_s=7.0)),
        (429, None, PrivateReadFailure(outage="HTTP 429")),
        (500, None, PrivateReadFailure(outage="HTTP 500")),
        (503, "Fri, 01 Jan 2027 20:00:00 GMT", PrivateReadFailure(outage="HTTP 503")),
        (520, "-1", PrivateReadFailure(outage="HTTP 520")),
        (302, "7", UNEXPLAINED_READ_FAILURE),
        (401, "7", UNEXPLAINED_READ_FAILURE),
        (403, None, UNEXPLAINED_READ_FAILURE),
        (404, None, UNEXPLAINED_READ_FAILURE),
    ],
)
def test_only_a_busy_or_broken_venue_is_away(
    status: int, retry_after: str | None, expected: PrivateReadFailure
) -> None:
    """Take the HTTP status as it is meant, and the wait that it names.

    Given: An answer with a status other than 200, with or without a wait in seconds.
    When: The read describes it.
    Then: 429 and every 5xx are outages. A refused key, a wrong path and a redirect aren't.
    """
    response = Response()
    response.status_code = status
    if retry_after is not None:
        response.headers["Retry-After"] = retry_after
    assert describe_refused_response(response) == expected


@pytest.mark.parametrize(
    ("body", "outage"),
    [
        (b'{"result":"error","error":"apiLimitExceeded"}', "apiLimitExceeded"),
        (b'{"result":"error","error":"Unavailable"}', "Unavailable"),
        (b'{"result":"error","error":"unavailable","serverTime":"now"}', "unavailable"),
        (b'{"result":"error","error":"authenticationError"}', ""),
        (b'{"result":"error","error":"Unavailable key"}', ""),
        (b'{"result":"error","error":["Unavailable"]}', ""),
        (b'{"result":"success","error":"Unavailable"}', ""),
        (b'{"error":"Unavailable"}', ""),
        (b'["Unavailable"]', ""),
        (b"<html>Unavailable</html>", ""),
        (b"\xff", ""),
        (b"", ""),
    ],
)
def test_only_exact_error_names_mean_busy(body: bytes, outage: str) -> None:
    """Read an error that comes with status 200, and trust only the known names.

    Given: An answer with status 200 that isn't the expected one.
    When: The read describes it.
    Then: Only an exact name of a busy or absent venue is an outage.
    """
    assert describe_refused_body(body) == PrivateReadFailure(outage=outage)


def test_an_error_from_elsewhere_says_nothing_about_the_venue() -> None:
    """Don't wait for the venue when the database is the problem.

    Given: A guarded read that failed in an outage, and a broken connection to the database.
    When: The preparation asks for the facts.
    Then: Only the read has some.
    """
    away = PrivateReadFailure(outage="timeout")
    assert read_failure_of(PrivateReadError("read failed", away)) is away
    assert read_failure_of(ConnectionRefusedError()) is UNEXPLAINED_READ_FAILURE
