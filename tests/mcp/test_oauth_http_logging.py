"""OAuth log hygiene with sentinel credentials through the real recording paths.

The control table is written by the real ``ClientProvenanceMiddleware`` around
the real OAuth-enabled ``create_app()``. The access log is exercised with the
same record shape and target helper uvicorn itself uses.
"""

import base64
import logging
from collections.abc import AsyncGenerator
from pathlib import Path
from urllib.parse import parse_qs
from urllib.parse import unquote
from urllib.parse import urlsplit
from uuid import uuid7

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import select
from uvicorn.protocols.utils import get_path_with_query_string

from snapper.data.models import Control
from snapper.data.repository import get_repository
from snapper.messaging.infrastructure.publisher import SequenceTracker
from snapper.server.access_log import ACCESS_LOGGER
from snapper.server.access_log import OAuthQueryRedactionFilter
from snapper.server.access_log import redact_request_target
from snapper.server.provenance_middleware import ClientProvenanceMiddleware
from tests.mcp.test_oauth_http import HttpCase
from tests.mcp.test_oauth_http import _authorize_params
from tests.mcp.test_oauth_http import _build_case
from tests.mcp.test_oauth_http import _envelope
from tests.mcp.test_oauth_service import _CLIENT_ID
from tests.mcp.test_oauth_service import _CLIENT_SECRET
from tests.mcp.test_oauth_service import _OPERATOR_A
from tests.mcp.test_oauth_service import _VERIFIER
from tests.mcp.test_oauth_service import _build_harness
from tests.mcp.test_oauth_service import _principal
from tests.mcp.test_oauth_service import _seed_user_with_membership

_SENTINEL_STATE = "state-SENTINEL-7d1f"


@pytest.fixture
async def recorded(tmp_path: Path) -> AsyncGenerator[tuple[HttpCase, TestClient, str]]:
    """Wrap the enabled app in a real provenance recorder with its own control table."""
    harness = await _build_harness(tmp_path)
    owner_id = str(uuid7())
    membership = await _seed_user_with_membership(harness.repository, user_public_id=owner_id)
    case = _build_case(harness, _principal(owner_id, membership_public_id=membership), enabled=True)
    control_url = f"sqlite+aiosqlite:///{tmp_path / 'control.db'}"
    control = get_repository(control_url)
    await control.create_all()
    recorder = ClientProvenanceMiddleware(case.app, db_url=control_url, tracker=SequenceTracker())
    try:
        yield case, TestClient(recorder, follow_redirects=False), control_url
    finally:
        await control.engine.dispose()
        await harness.repository.engine.dispose()


async def _control_rows(control_url: str) -> list[Control]:
    """Return every persisted control row."""
    async with get_repository(control_url).session() as session:
        return list((await session.execute(select(Control))).scalars().all())


async def test_control_records_never_persist_oauth_credentials(
    recorded: tuple[HttpCase, TestClient, str],
) -> None:
    """Consent capabilities, codes, client secrets and tokens stay out of the control table.

    Given the real provenance recorder around the OAuth-enabled app.
    When a full authorize, consent approval, code exchange and revocation run.
    Then no credential value appears in any control row, credential payloads are
        suppressed as ``None``, and the operations remain recorded.
    """
    _case, client, control_url = recorded
    response = client.get("/api/mcp/authorize", params=_authorize_params(state=_SENTINEL_STATE))
    request_id = parse_qs(urlsplit(response.headers["location"]).fragment)["request"][0]
    approved = client.post(
        "/api/mcp-oauth/consent/approve",
        json=_envelope(
            "mcp_oauth_consent_approve_request",
            {
                "oauth_request": request_id,
                "operator_public_id": _OPERATOR_A,
                "replace_existing_grant": False,
            },
        ),
    )
    callback = parse_qs(urlsplit(approved.json()["payload"]["redirect_to"]).query)
    basic = base64.b64encode(f"{_CLIENT_ID}:{_CLIENT_SECRET}".encode()).decode()
    headers = {
        "content-type": "application/x-www-form-urlencoded",
        "authorization": f"Basic {basic}",
    }
    tokens = client.post(
        "/api/mcp/token",
        headers=headers,
        data={
            "grant_type": "authorization_code",
            "code": callback["code"][0],
            "code_verifier": _VERIFIER,
            "redirect_uri": _authorize_params()["redirect_uri"],
            "resource": _authorize_params()["resource"],
        },
    )
    assert tokens.status_code == 200
    issued = tokens.json()
    client.post("/api/mcp/revoke", headers=headers, data={"token": "revoke-SENTINEL-9a2c"})
    rows = await _control_rows(control_url)
    persisted = "\n".join(f"{row.message_type} {row.payload} {row.detail}" for row in rows)
    assert "POST /api/mcp-oauth/consent/approve" in persisted
    assert "POST /api/mcp/token" in persisted
    assert "POST /api/mcp/revoke" in persisted
    assert all(row.payload is None for row in rows)
    for secret in [
        request_id,
        callback["code"][0],
        _CLIENT_SECRET,
        _VERIFIER,
        basic,
        "revoke-SENTINEL-9a2c",
        _SENTINEL_STATE,
        issued["access_token"],
        issued["refresh_token"],
    ]:
        assert secret not in persisted


class _CapturingHandler(logging.Handler):
    """Collect formatted records from exactly one logger."""

    def __init__(self) -> None:
        """Start with no captured lines."""
        super().__init__(logging.INFO)
        self.lines: list[str] = []

    def emit(self, record: logging.LogRecord) -> None:
        """Keep the fully formatted message."""
        self.lines.append(record.getMessage())


def _filtered_access_line(raw_path: str, query: str) -> str:
    """Log one uvicorn access line for a realistic raw-path scope and return it.

    ``raw_path`` stays percent-encoded, matching ``scope["raw_path"]`` in
    uvicorn 0.55. ``path`` is that value after one :func:`urllib.parse.unquote`,
    matching the path Starlette routes. The query is ``scope["query_string"]``.
    The access logger's level, disabled flag, and propagate flag are restored.

    Args:
        raw_path: Undecoded request path, ASCII percent-encoding included.
        query: Query string without a leading ``?``. Empty when the request has
            no literal query separator.

    Returns:
        The formatted access line after ``OAuthQueryRedactionFilter`` runs.
    """
    access = logging.getLogger(ACCESS_LOGGER)
    saved = (access.disabled, access.propagate, access.level)
    redaction = OAuthQueryRedactionFilter()
    handler = _CapturingHandler()
    scope = {
        "path": unquote(raw_path),
        "raw_path": raw_path.encode("ascii"),
        "query_string": query.encode("ascii"),
    }
    try:
        access.disabled = False
        access.setLevel(logging.INFO)
        access.addFilter(redaction)
        access.addHandler(handler)
        access.info(
            '%s - "%s %s HTTP/%s" %d',
            "127.0.0.1:5000",
            "GET",
            get_path_with_query_string(scope),
            "1.1",
            302,
        )
    finally:
        access.removeHandler(handler)
        access.removeFilter(redaction)
        access.disabled, access.propagate = saved[0], saved[1]
        access.setLevel(saved[2])
    return handler.lines[0]


@pytest.mark.parametrize("prior_state", ["default", "disabled", "non_propagating"])
def test_access_log_redacts_the_authorize_query(prior_state: str) -> None:
    """Uvicorn's own request-line format keeps method, path and status but no query.

    The test owns the access logger's state for its duration, because the app's
    logging setup, or a dictConfig with disable_existing_loggers, can leave
    ``uvicorn.access`` disabled or non-propagating in the same test process.
    Every attribute it changes is restored afterwards.

    Given the redaction filter, a uvicorn HTTP scope whose ``raw_path`` is the
    authorize path, and a handler attached directly to uvicorn's access logger,
    after the logger was left default, disabled or non-propagating.
    When an authorize request line with a sentinel state is logged.
    Then the line keeps method, path and status, and neither state nor challenge appears.
    """
    access = logging.getLogger(ACCESS_LOGGER)
    saved = (access.disabled, access.propagate, access.level)
    access.disabled = prior_state == "disabled"
    access.propagate = prior_state != "non_propagating"
    redaction = OAuthQueryRedactionFilter()
    handler = _CapturingHandler()
    scope = {
        "path": "/api/mcp/authorize",
        "raw_path": b"/api/mcp/authorize",
        "query_string": f"client_id=x&state={_SENTINEL_STATE}&code_challenge=c".encode(),
    }
    try:
        access.disabled = False
        access.setLevel(logging.INFO)
        access.addFilter(redaction)
        access.addHandler(handler)
        access.info(
            '%s - "%s %s HTTP/%s" %d',
            "127.0.0.1:5000",
            "GET",
            get_path_with_query_string(scope),
            "1.1",
            302,
        )
    finally:
        access.removeHandler(handler)
        access.removeFilter(redaction)
        access.disabled, access.propagate = saved[0], saved[1]
        access.setLevel(saved[2])
    assert handler.lines == ['127.0.0.1:5000 - "GET /api/mcp/authorize?[REDACTED] HTTP/1.1" 302']
    assert _SENTINEL_STATE not in handler.lines[0]
    assert (access.disabled, access.propagate, access.level) == saved


@pytest.mark.parametrize(
    ("raw_path", "query", "expected_target"),
    [
        (
            "/api/mcp/%61uthorize",
            "state=S&code_challenge=C",
            "/api/mcp/%61uthorize?[REDACTED]",
        ),
        (
            "/api/mcp%2Fauthorize",
            "state=S&code_challenge=C",
            "/api/mcp%2Fauthorize?[REDACTED]",
        ),
        (
            "/api/mcp%2fauthorize/",
            "state=S&code_challenge=C",
            "/api/mcp%2fauthorize/?[REDACTED]",
        ),
        (
            "/api/%6dcp/%61uthorize",
            "state=S&code_challenge=C",
            "/api/%6dcp/%61uthorize?[REDACTED]",
        ),
        (
            "/api/%6Dcp/%61uthorize",
            "state=S&code_challenge=C",
            "/api/%6Dcp/%61uthorize?[REDACTED]",
        ),
        (
            "/api/%4Dcp/authorize",
            "state=S&code_challenge=C",
            "/api/%4Dcp/authorize?state=S&code_challenge=C",
        ),
        (
            "/api/%256dcp/orders",
            "state=S&code_challenge=C",
            "/api/%256dcp/orders?state=S&code_challenge=C",
        ),
        (
            "/%2Ewell-known/oauth-authorization-server",
            "state=S&code_challenge=C",
            "/%2Ewell-known/oauth-authorization-server?[REDACTED]",
        ),
        (
            "/%2ewell-known/openid-configuration/",
            "state=S&code_challenge=C",
            "/%2ewell-known/openid-configuration/?[REDACTED]",
        ),
        (
            "/api/%6frders",
            "state=S&code_challenge=C",
            "/api/%6frders?state=S&code_challenge=C",
        ),
        (
            "/api/mcpx%2Fauthorize",
            "state=S&code_challenge=C",
            "/api/mcpx%2Fauthorize?state=S&code_challenge=C",
        ),
        (
            "/api/mcp//authorize",
            "state=S&code_challenge=C",
            "/api/mcp//authorize?[REDACTED]",
        ),
        (
            "/api//mcp/authorize",
            "state=S&code_challenge=C",
            "/api//mcp/authorize?state=S&code_challenge=C",
        ),
        (
            "/api/mcp%2F%2Fauthorize",
            "state=S&code_challenge=C",
            "/api/mcp%2F%2Fauthorize?[REDACTED]",
        ),
        (
            "/api/mcp/%2e%2e/orders",
            "state=S&code_challenge=C",
            "/api/mcp/%2e%2e/orders?[REDACTED]",
        ),
        (
            "/api/mcp/%2E%2E/orders",
            "state=S&code_challenge=C",
            "/api/mcp/%2E%2E/orders?[REDACTED]",
        ),
        (
            "/api/orders/%2e%2e/mcp/authorize",
            "state=S&code_challenge=C",
            "/api/orders/%2e%2e/mcp/authorize?state=S&code_challenge=C",
        ),
        (
            "/api/mcp/authorize%3Fstate=S&code_challenge=C",
            "",
            "/api/mcp/authorize%3F[REDACTED]",
        ),
        (
            "/api/mcp/authorize%3fstate=S&code_challenge=C",
            "",
            "/api/mcp/authorize%3f[REDACTED]",
        ),
        (
            "/api/mcp/authorize%3Fstate=S",
            "code_challenge=C",
            "/api/mcp/authorize%3F[REDACTED]",
        ),
        (
            "/api/orders%3Fstate=S&code_challenge=C",
            "",
            "/api/orders%3Fstate=S&code_challenge=C",
        ),
        (
            "/api/health%0A",
            "state=S&code_challenge=C",
            "/api/health%0A?[REDACTED]",
        ),
        (
            "/api/mcp/%61uthorize",
            "",
            "/api/mcp/%61uthorize",
        ),
        (
            "/api/mcp%2Fauthorize%3Fstate=S&code_challenge=C",
            "",
            "/api/mcp%2Fauthorize%3F[REDACTED]",
        ),
        (
            "/api/mcp/authorize%%3Fstate=S&code_challenge=C",
            "",
            "/api/mcp/authorize%%3F[REDACTED]",
        ),
        (
            "/api/mcp/authorize%",
            "state=S&code_challenge=C",
            "/api/mcp/authorize%?[REDACTED]",
        ),
    ],
    ids=[
        "encoded-a",
        "encoded-slash-upper",
        "encoded-slash-lower-trailing",
        "mixed-case-hex-lower",
        "mixed-case-hex-upper",
        "encoded-upper-letter-not-prefix",
        "double-encoded-prefix-not-oauth",
        "encoded-dot-well-known",
        "encoded-dot-openid-trailing",
        "encoded-non-oauth",
        "encoded-sibling-boundary",
        "double-slash-under-prefix",
        "double-slash-breaks-prefix",
        "encoded-double-slash",
        "encoded-dotdot-under-prefix",
        "encoded-dotdot-upper",
        "dotdot-only-after-normalization",
        "encoded-question",
        "encoded-question-lower",
        "encoded-question-and-real-query",
        "encoded-question-non-oauth",
        "encoded-control-character",
        "encoded-queryless",
        "encoded-slash-then-question",
        "literal-percent-then-question",
        "dangling-percent",
    ],
)
def test_raw_path_encoding_does_not_bypass_query_redaction(
    raw_path: str,
    query: str,
    expected_target: str,
) -> None:
    """A percent-encoded OAuth path is redacted from the raw access-log target.

    uvicorn 0.55 logs ``raw_path`` and Starlette routes the decoded path.
    Repeated slashes and ``..`` stay unresolved: a path is redacted when the
    decoded text is an OAuth surface prefix, including ``/api/mcp/../orders``,
    and left intact when only slash-collapsing or ``..`` resolution would make
    it one, such as ``/api//mcp/authorize`` or ``/api/orders/../mcp/authorize``.
    An encoded ``?`` hides the query inside the path, so that tail is replaced
    while the path spelling up through ``%3F`` stays.

    Given a uvicorn scope whose ``raw_path`` is still percent-encoded and whose
        ``path`` is that value decoded once, plus the redaction filter.
    When ``get_path_with_query_string`` builds the access-log target and the
        filter formats the line.
    Then OAuth queries, including encoded prefixes, mixed-case escapes, a
        trailing slash, and an encoded question mark, become ``[REDACTED]``
        without rewriting the path, and non-OAuth targets stay intact.

    Args:
        raw_path: Undecoded request path placed in ``scope["raw_path"]``.
        query: Literal query string placed in ``scope["query_string"]``.
        expected_target: Request target expected in the formatted access line.
    """
    line = _filtered_access_line(raw_path, query)
    assert line == f'127.0.0.1:5000 - "GET {expected_target} HTTP/1.1" 302'
    if "[REDACTED]" in expected_target:
        assert "state=S" not in line
        assert "code_challenge=C" not in line
        return
    if query or "%3f" in raw_path.lower():
        assert "state=S" in line
        assert "code_challenge=C" in line


@pytest.mark.parametrize(
    ("raw_path", "query", "expected_target"),
    [
        (
            "/api/mcp/%2561uthorize",
            "state=S&code_challenge=C",
            "/api/mcp/%2561uthorize?[REDACTED]",
        ),
        (
            "/api/mcp/authorize%23frag",
            "state=S&code_challenge=C",
            "/api/mcp/authorize%23frag?[REDACTED]",
        ),
        (
            "/api/mcp/authorize%23state=S&code_challenge=C",
            "",
            "/api/mcp/authorize%23state=S&code_challenge=C",
        ),
        (
            "/api/mcp/authorize;param=1",
            "state=S&code_challenge=C",
            "/api/mcp/authorize;param=1?[REDACTED]",
        ),
        (
            "/api/mcp/authorize;state=S&code_challenge=C",
            "",
            "/api/mcp/authorize;state=S&code_challenge=C",
        ),
        (
            "/api/mcp/authorize",
            "state=S;code_challenge=C",
            "/api/mcp/authorize?[REDACTED]",
        ),
        (
            "//host/api/mcp/authorize",
            "state=S&code_challenge=C",
            "//host/api/mcp/authorize?state=S&code_challenge=C",
        ),
        (
            "//api/mcp/authorize",
            "state=S&code_challenge=C",
            "//api/mcp/authorize?state=S&code_challenge=C",
        ),
        (
            "/api/mcp/authorize",
            "#state=S&code_challenge=C",
            "/api/mcp/authorize?[REDACTED]",
        ),
        (
            "/api/mcp/authorize#frag",
            "state=S&code_challenge=C",
            "/api/mcp/authorize#frag?[REDACTED]",
        ),
        (
            "/api/mcp/authorize#x%3Fstate=S&code_challenge=C",
            "",
            "/api/mcp/authorize#x%3F[REDACTED]",
        ),
        (
            "/api/orders",
            "#state=S&code_challenge=C",
            "/api/orders?#state=S&code_challenge=C",
        ),
    ],
    ids=[
        "double-encoded-a-still-under-prefix",
        "encoded-hash",
        "encoded-hash-is-not-a-separator",
        "semicolon-path-param",
        "semicolon-is-not-a-separator",
        "semicolon-inside-query",
        "leading-double-slash-with-host",
        "leading-double-slash-path",
        "hash-led-query",
        "hash-then-literal-query",
        "hash-then-encoded-question",
        "hash-led-query-non-oauth",
    ],
)
def test_request_target_splits_on_the_first_literal_question_mark(
    raw_path: str,
    query: str,
    expected_target: str,
) -> None:
    """Split the logged target on the first literal question mark.

    One decode of ``%2561uthorize`` is ``%61uthorize``. That misses the exact
    authorize route, and the ``/api/mcp/`` prefix still redacts a literal query.
    ``%23`` and a semicolon stay in the path unless a literal ``?`` or ``%3F``
    marks the query. A leading ``//`` is part of the path h11 recorded, and a
    ``#`` after ``?`` is still that query.

    Given a uvicorn scope whose raw path and query keep those bytes.
    When ``get_path_with_query_string`` builds the access-log target and the
        filter formats the line.
    Then an OAuth query is replaced from the first literal ``?`` or ``%3F``, the
        logged spelling stays, and a leading ``//`` is left unchanged.

    Args:
        raw_path: Undecoded request path placed in ``scope["raw_path"]``.
        query: Literal query string placed in ``scope["query_string"]``.
        expected_target: Request target expected in the formatted access line.
    """
    line = _filtered_access_line(raw_path, query)
    assert line == f'127.0.0.1:5000 - "GET {expected_target} HTTP/1.1" 302'
    if "[REDACTED]" in expected_target:
        assert "state=S" not in line
        assert "code_challenge=C" not in line
        return
    assert "state=S" in line
    assert "code_challenge=C" in line


def test_double_encoded_question_mark_redacts_only_the_literal_query() -> None:
    """A second encoding of ``?`` stays in the path and only the real query is replaced.

    uvicorn and Starlette decode once. ``%253F`` is a literal ``%3F`` after that
    pass, not a query separator, so the path text is kept. The literal query is
    still removed when the decoded path is an OAuth prefix.

    Given a raw path that double-encodes the question mark and a literal query.
    When the access line is built from ``raw_path`` and passed through the filter.
    Then the path spelling, including ``state``, stays, and the literal query does not.
    """
    raw_path = "/api/mcp/authorize%253Fstate=S"
    line = _filtered_access_line(raw_path, "code_challenge=C")
    assert line == ('127.0.0.1:5000 - "GET /api/mcp/authorize%253Fstate=S?[REDACTED] HTTP/1.1" 302')
    assert "code_challenge=C" not in line
    assert "%253Fstate=S" in line


@pytest.mark.parametrize(
    ("target", "expected"),
    [
        ("/api/mcp/authorize", "/api/mcp/authorize"),
        ("/api/mcp/token", "/api/mcp/token"),
        ("/api/mcp-oauth/consent", "/api/mcp-oauth/consent"),
        ("/api/mcp/authorize?state=s", "/api/mcp/authorize?[REDACTED]"),
        ("/api/mcp/authorize/?state=s", "/api/mcp/authorize/?[REDACTED]"),
        ("/api/mcp/token?code=SENTINEL", "/api/mcp/token?[REDACTED]"),
        ("/api/mcp-oauth/consent?oauth_request=SENTINEL", "/api/mcp-oauth/consent?[REDACTED]"),
        ("/api/mcp?foo=bar", "/api/mcp?[REDACTED]"),
        ("/api/mcp/?foo=bar", "/api/mcp/?[REDACTED]"),
        (
            "/.well-known/oauth-authorization-server/api/mcp?foo=bar",
            "/.well-known/oauth-authorization-server/api/mcp?[REDACTED]",
        ),
        (
            "/.well-known/oauth-protected-resource/api/mcp?foo=bar",
            "/.well-known/oauth-protected-resource/api/mcp?[REDACTED]",
        ),
        (
            "/.well-known/openid-configuration?foo=bar",
            "/.well-known/openid-configuration?[REDACTED]",
        ),
        ("/api/orders?limit=5", "/api/orders?limit=5"),
        ("/api/mcp/authorizex?state=s", "/api/mcp/authorizex?[REDACTED]"),
        ("/api/mcpx?state=s", "/api/mcpx?state=s"),
        ("/api/mcp-oauthx?x=1", "/api/mcp-oauthx?x=1"),
        ("/api/ai-reviews/agent-usage?usage=60", "/api/ai-reviews/agent-usage?[REDACTED]"),
        (
            "/api/ai-reviews/%61gent-usage/answers/review/id?usage=60",
            "/api/ai-reviews/%61gent-usage/answers/review/id?[REDACTED]",
        ),
        ("/api/ai-reviews/agent-usage-test?x=1", "/api/ai-reviews/agent-usage-test?x=1"),
    ],
)
def test_private_surface_queries_are_redacted(target: str, expected: str) -> None:
    """Replace queries on private HTTP surfaces and preserve other targets.

    Given a request target.
    When it is prepared for the access log.
    Then private surface targets replace their query with ``[REDACTED]``, while
        queryless paths and siblings stay unchanged.

    Args:
        target: Raw request target passed to the redactor.
        expected: Expected target string written to the log.
    """
    assert redact_request_target(target) == expected


@pytest.mark.parametrize(
    ("method", "target", "status_code", "expected_target", "sentinel"),
    [
        (
            "GET",
            "/api/mcp-oauth/consent?oauth_request=SENTINEL",
            200,
            "/api/mcp-oauth/consent?[REDACTED]",
            "SENTINEL",
        ),
        (
            "POST",
            "/api/mcp/token?code=SENTINEL",
            400,
            "/api/mcp/token?[REDACTED]",
            "SENTINEL",
        ),
        (
            "GET",
            "/api/mcp-oauthx?x=1",
            404,
            "/api/mcp-oauthx?x=1",
            None,
        ),
        (
            "GET",
            "/api/orders?limit=5",
            200,
            "/api/orders?limit=5",
            None,
        ),
    ],
    ids=["consent-query", "token-query", "oauthx-boundary", "non-oauth"],
)
def test_access_filter_with_real_uvicorn_log_records(
    method: str,
    target: str,
    status_code: int,
    expected_target: str,
    sentinel: str | None,
) -> None:
    """Filter rewrites real ``logging.LogRecord`` targets without altering method, protocol, or status.

    Given a real uvicorn-shaped ``logging.LogRecord`` and ``OAuthQueryRedactionFilter``.
    When the filter processes the record.
    Then OAuth surface queries become ``[REDACTED]``, non-OAuth and boundary paths
        stay untouched, and method, protocol, and status remain intact.

    Args:
        method: HTTP method in the access log tuple.
        target: Request target path with query string.
        status_code: HTTP status code in the access log tuple.
        expected_target: Expected formatted target after filtering.
        sentinel: Optional secret value that must not appear in the formatted message.
    """
    redaction = OAuthQueryRedactionFilter()
    record = logging.LogRecord(
        ACCESS_LOGGER,
        logging.INFO,
        __file__,
        1,
        '%s - "%s %s HTTP/%s" %d',
        ("127.0.0.1:5000", method, target, "1.1", status_code),
        None,
    )
    assert redaction.filter(record) is True
    assert record.args == ("127.0.0.1:5000", method, expected_target, "1.1", status_code)
    formatted = record.getMessage()
    assert formatted == f'127.0.0.1:5000 - "{method} {expected_target} HTTP/1.1" {status_code}'
    if sentinel is not None:
        assert sentinel not in formatted


def test_access_filter_passes_unexpected_record_shapes_unchanged() -> None:
    """Records that are not uvicorn request lines are never altered or dropped.

    Given a plain message record and a record with a non-string target.
    When the filter runs.
    Then each record is kept with its arguments intact.
    """
    redaction = OAuthQueryRedactionFilter()
    plain = logging.LogRecord(ACCESS_LOGGER, logging.INFO, __file__, 1, "ready", None, None)
    shaped = logging.LogRecord(
        ACCESS_LOGGER, logging.INFO, __file__, 1, "%s %s %s", ("a", "b", 3), None
    )
    assert redaction.filter(plain) and plain.args is None
    assert redaction.filter(shaped) and shaped.args == ("a", "b", 3)
