"""Response presentation for verified legacy iOS decoders.

Client identification selects a response contract only. Authentication,
signed claims, permission ceilings, and persisted accounts remain canonical.
The installed build 30 signature was observed on authentication and WebSocket
requests. Its released decoder rejects auditor while accepting unknown fields.
"""

import re

from fastapi import Request
from fastapi import Response

from snapper.auth.domain.roles import UserRole
from snapper.auth.schemas.user import UserProfile
from snapper.messaging.schemas.data import PortfolioAccountState

_LEGACY_IOS_USER_AGENT = re.compile(
    r"Snapper/30 CFNetwork/[0-9]+(?:\.[0-9]+)* Darwin/[0-9]+(?:\.[0-9]+)*",
    flags=re.ASCII,
)
_LEGACY_ANDROID_USER_AGENT = re.compile(
    r"okhttp/[0-9]+(?:\.[0-9]+)*(?:\s.*)?",
    flags=re.ASCII,
)
_LEGACY_POSITION_OPERAND_ERROR = "open_position_operand_unavailable_for_legacy_client"


def is_legacy_ios_client(user_agent: str) -> bool:
    """Match the complete User-Agent signature of the released iOS build 30.

    Args:
        user_agent: Complete client hint used for response presentation.

    Returns:
        Whether to present response values supported by iOS build 30.
    """
    return _LEGACY_IOS_USER_AGENT.fullmatch(user_agent) is not None


def is_legacy_position_account_client(user_agent: str) -> bool:
    """Match installed iOS build 30 or legacy OkHttp Android clients needing numeric marks.

    Args:
        user_agent: Complete HTTP ``User-Agent`` header sent by the client.

    Returns:
        Whether nullable ``mark_price`` or ``unrealized_funding`` would break decoding.
    """
    return (
        is_legacy_ios_client(user_agent)
        or _LEGACY_ANDROID_USER_AGENT.fullmatch(user_agent) is not None
    )


def adapt_account_state_for_legacy_client(
    state: PortfolioAccountState,
    user_agent: str,
) -> PortfolioAccountState:
    """Keep legacy phone decoders alive on missing position marks without inventing numbers.

    Args:
        state: Canonical account state assembled for modern clients.
        user_agent: Complete client hint identifying legacy mobile decoders.

    Returns:
        Canonical state when compatible, otherwise a non-authoritative position error copy.
    """
    if (
        not state.open_positions
        or not is_legacy_position_account_client(user_agent)
        or all(
            position.mark_price is not None and position.unrealized_funding is not None
            for position in state.open_positions
        )
    ):
        return state
    return state.model_copy(
        update={
            "open_positions": None,
            "position_status": "error",
            "effective_status": (
                state.effective_status if state.effective_status == "clock_error" else "error"
            ),
            "is_authoritative": False,
            "error": state.error or _LEGACY_POSITION_OPERAND_ERROR,
        }
    )


def client_response_role(user_agent: str, role: UserRole) -> UserRole:
    """Adapt the auditor display name for the confirmed legacy iOS build.

    Args:
        user_agent: Complete client hint used only for response presentation.
        role: Canonical role already used for authentication and authorization.

    Returns:
        Viewer for a build 30 auditor, otherwise the unchanged canonical role.
    """
    if role is UserRole.AUDITOR and is_legacy_ios_client(user_agent):
        return UserRole.VIEWER
    return role


def set_client_contract_response_headers(response: Response) -> None:
    """Prevent caching when the response presentation varies by User-Agent.

    Args:
        response: Outgoing HTTP response whose presentation depends on the client.
    """
    response.headers["Cache-Control"] = "no-store"
    response.headers.append("Vary", "User-Agent")


def set_session_response_headers(response: Response, canonical_role: UserRole) -> None:
    """Retain canonical session identity and prevent caching across client contracts.

    Args:
        response: Outgoing HTTP response.
        canonical_role: Authenticated role before any presentation adaptation.
    """
    response.headers["X-Snapper-Canonical-Role"] = canonical_role.value
    set_client_contract_response_headers(response)


def session_response_profile(
    request: Request, response: Response, user: UserProfile
) -> UserProfile:
    """Present a supported role name without changing session authority.

    Complete product/build matching excludes browser version hints, malformed
    signatures, and future builds while allowing numeric OS version changes.
    A matching auditor is presented as viewer because released Swift enums
    reject the newer role. Its complete effective permission grant survives.
    The canonical role remains explicit in the response header; old clients
    may consequently show a viewer badge and hide administrative screens.

    Args:
        request: Client request used solely to select response presentation.
        response: Outgoing headers retaining canonical identity and cache policy.
        user: Canonical profile after authenticated capabilities were resolved.

    Returns:
        Original canonical profile or an independent legacy presentation copy.
    """
    set_session_response_headers(response, user.role)
    role = client_response_role(request.headers.get("user-agent", ""), user.role)
    if role is not user.role:
        return user.model_copy(update={"role": role})
    return user
