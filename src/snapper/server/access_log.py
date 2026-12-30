"""Access-log redaction for OAuth, MCP, and agent telemetry request lines.

OAuth and MCP routes can carry ``state``, PKCE challenges, codes, or pending
request identifiers in query strings or unexpected client requests. uvicorn's
access log records the full request line. From uvicorn 0.55 that line is built
from the undecoded ``raw_path``. The query of every protected path, judged
after one percent-decode, is replaced with ``[REDACTED]`` while the original
path spelling, method, protocol, and status stay readable for operations.
"""

import logging
import re
from urllib.parse import unquote

from snapper.server.oauth_paths import AI_AGENT_USAGE_PREFIX
from snapper.server.oauth_paths import OAUTH_SURFACE_PREFIXES
from snapper.server.oauth_paths import is_ai_agent_usage_path
from snapper.server.oauth_paths import is_oauth_surface_path

ACCESS_LOGGER = "uvicorn.access"
"""The logger uvicorn writes request lines to."""

REDACTED_QUERY_PATHS = frozenset((*OAUTH_SURFACE_PREFIXES, AI_AGENT_USAGE_PREFIX))
"""Private surface prefixes whose query strings never reach the access log."""

_PATH_ARG = 2
_REDACTED = "[REDACTED]"
_ENCODED_QUESTION_MARK = re.compile(r"%3[Ff]")


def _encoded_question_mark(path: str) -> int | None:
    """Return the index of the first percent-encoded question mark in ``path``.

    uvicorn decodes ``raw_path`` once before Starlette routes it. A ``%3F`` or
    ``%3f`` escape becomes ``?`` on that pass, which is the separator
    :func:`snapper.server.oauth_paths.is_oauth_surface_path` splits on. The
    index points at the ``%`` so the logged path can keep its original spelling.

    Args:
        path: Request path as logged, still percent-encoded.

    Returns:
        Index of the ``%`` in the first encoded question mark, or ``None`` when
        the path has none. A ``%25`` that only spells a literal percent is not
        a separator.
    """
    match = _ENCODED_QUESTION_MARK.search(path)
    if match is None:
        return None
    return match.start()


def redact_request_target(target: str) -> str:
    """Replace the query of any private surface path, with or without a trailing slash.

    uvicorn 0.55 logs ``scope["raw_path"]`` without decoding it, while Starlette
    routes the once-decoded ``scope["path"]``. The h11 server splits the raw
    target on the first literal ``?`` and keeps the rest as the query, so the
    filter splits the same way. Matching then uses one
    :func:`urllib.parse.unquote`, and the path written back keeps the logged
    spelling.

    A leading ``//`` stays in that path. h11 and Starlette keep those slashes,
    and folding them into an authority would redact a different request from
    the one that was logged. A ``#`` is not a fragment here: when it follows
    the first ``?``, those bytes are the query and are redacted with it.

    An encoded question mark is treated as the query separator. Repeated
    slashes and ``..`` segments are not normalized: a decoded path is redacted
    only when it matches one of the protected surface prefixes. Starlette also
    keeps those segments, so resolving them could redact the wrong routes.

    Args:
        target: The request target uvicorn logs, path plus optional query.

    Returns:
        The target with its query replaced when the decoded path matches
        :data:`REDACTED_QUERY_PATHS` via
        one of the private path predicates and a query is present, otherwise
        the unchanged target. An encoded question mark
        counts as that query. Bytes after the first literal ``?``, including a
        leading ``#``, are that query.
    """
    path, _, query = target.partition("?")
    decoded_path = unquote(path)
    if not (is_oauth_surface_path(decoded_path) or is_ai_agent_usage_path(decoded_path)):
        return target
    embedded = _encoded_question_mark(path)
    if embedded is not None:
        return f"{path[: embedded + 3]}{_REDACTED}"
    if not query:
        return target
    return f"{path}?{_REDACTED}"


class OAuthQueryRedactionFilter(logging.Filter):
    """Rewrite uvicorn access records before any handler formats them."""

    def filter(self, record: logging.LogRecord) -> bool:
        """Redact the logged request target in place; never drop the record.

        Args:
            record: One access record, ``(client, method, target, version, status)``.

        Returns:
            Always True, so the redacted line is still logged.
        """
        args = record.args
        if isinstance(args, tuple) and len(args) > _PATH_ARG:
            target = args[_PATH_ARG]
            if isinstance(target, str):
                record.args = (*args[:_PATH_ARG], redact_request_target(target), *args[3:])
        return True


def install_access_log_redaction() -> None:
    """Attach the redaction filter to uvicorn's access logger exactly once."""
    access = logging.getLogger(ACCESS_LOGGER)
    if not any(isinstance(existing, OAuthQueryRedactionFilter) for existing in access.filters):
        access.addFilter(OAuthQueryRedactionFilter())
