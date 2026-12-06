"""Recognise errors that only mean the WebSocket client has already gone.

Starlette 1.x raises two different exceptions when the peer is gone:
``WebSocketDisconnect`` from a receive, and ``WebSocketDisconnected`` (a
``RuntimeError``) from a send or close after the close handshake. Both are an
ordinary client disconnect, not a server fault, so call sites catch
:data:`CLIENT_GONE_ERRORS` before their generic handler, log at INFO, and skip
any reply to the closed socket. Every other exception keeps its ERROR path.
"""

from fastapi import WebSocketDisconnect
from starlette.websockets import WebSocketDisconnected

CLIENT_GONE_ERRORS: tuple[type[Exception], ...] = (WebSocketDisconnect, WebSocketDisconnected)
