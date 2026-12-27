"""FastAPI route-introspection helpers for tests.

FastAPI keeps included routers as nodes of the route table and builds their
effective routes only when a request needs them. ``iter_route_contexts`` is its
public way to list them, so these helpers don't depend on how the nodes look
inside. A release that changed them once made the helpers find no route at all.
"""

from collections.abc import Iterator
from typing import Protocol
from typing import cast

from fastapi import FastAPI
from fastapi.dependencies.models import Dependant
from fastapi.routing import APIRoute
from fastapi.routing import iter_route_contexts


class FastAPIRouteView(Protocol):
    """Route-like view carrying the fields used by test introspection."""

    path: str
    methods: set[str] | None
    dependant: Dependant | None


def iter_fastapi_routes(app: FastAPI) -> Iterator[FastAPIRouteView]:
    """Yield all effective FastAPI HTTP routes registered on ``app``.

    Args:
        app: FastAPI application whose routes should be inspected.

    Yields:
        Route-like objects with effective prefixed paths, methods, and
        dependency graphs. Mounted sub-apps and static routes are skipped.
    """
    for context in iter_route_contexts(app.routes):
        if isinstance(context.original_route, APIRoute):
            yield cast(FastAPIRouteView, context)


def iter_fastapi_route_paths(app: FastAPI) -> set[str]:
    """Return effective FastAPI HTTP route paths registered on ``app``.

    Args:
        app: FastAPI application whose routes should be inspected.

    Returns:
        Effective route paths, including prefixes from ``include_router``.
    """
    return {route.path for route in iter_fastapi_routes(app)}
