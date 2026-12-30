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
from snapper.messaging.schemas.data import AccountPositionEntry
from snapper.messaging.schemas.data import PortfolioAccountState

_LEGACY_IOS_USER_AGENT = re.compile(
    r"Snapper/30 CFNetwork/[0-9]+(?:\.[0-9]+)* Darwin/[0-9]+(?:\.[0-9]+)*",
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


def _legacy_position_entry(position: AccountPositionEntry) -> AccountPositionEntry:
    """Clone one position entry marked to omit new mark metadata on legacy wire responses."""
    legacy = position.model_copy()
    legacy._omit_mark_metadata = True
    return legacy


def adapt_account_state_for_client_contract(
    state: PortfolioAccountState,
    *,
    include_optional_position_marks: bool,
) -> PortfolioAccountState:
    """Preserve the legacy accounts wire shape unless the caller explicitly opts in.

    Without ``include_optional_position_marks=True``, older browsers, installed
    iOS builds, and installed Android builds receive the released wire shape:
    ``mark_source`` and ``mark_as_of`` are omitted from each position entry, and
    any account needing nullable marks/funding or relying on the indicative
    ``futures_ticker`` fallback degrades honestly to unavailable positions.

    Args:
        state: Canonical account state assembled for modern clients.
        include_optional_position_marks: Explicit client opt-in query flag.

    Returns:
        Canonical state when opted in, otherwise an exact legacy wire copy.
    """
    if include_optional_position_marks or not state.open_positions:
        return state
    if any(
        position.mark_price is None
        or position.unrealized_funding is None
        or position.mark_source == "futures_ticker"
        for position in state.open_positions
    ):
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
    return state.model_copy(
        update={
            "open_positions": [
                _legacy_position_entry(position) for position in state.open_positions
            ]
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
