"""Live settings for per-owner AI principal limits."""

import re
from dataclasses import dataclass

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import Setting


@dataclass(frozen=True, slots=True)
class AiPrincipalLimit:
    """Database setting identity and fallback for one principal kind."""

    key: str
    default: int


DELEGATE_LIMIT = AiPrincipalLimit("max_ai_delegates_per_owner", 10)
RESEARCHER_LIMIT = AiPrincipalLimit("max_ai_researchers_per_owner", 5)
AI_PRINCIPAL_LIMIT_KEYS = frozenset({DELEGATE_LIMIT.key, RESEARCHER_LIMIT.key})


def parse_ai_principal_limit(value: str) -> int | None:
    """Decode a decimal integer from 1 through 50.

    Args:
        value: Setting value as written in the Settings API.

    Returns:
        Parsed limit, or None for a value outside the integer range.
    """
    if re.fullmatch(r"[1-9]|[1-4][0-9]|50", value):
        return int(value)
    return None


async def load_ai_principal_limit(session: AsyncSession, setting: AiPrincipalLimit) -> int:
    """Read the current setting in the caller's transaction.

    Args:
        session: Open transaction at the point where the limit is used.
        setting: Key and default of the limit to read.

    Returns:
        The validated live limit, or the default for an absent or invalid row.
    """
    value = await session.scalar(
        select(Setting.value).where(Setting.key == setting.key, Setting.known_to == KNOWN_TO_MAX)
    )
    if value is None:
        return setting.default
    return parse_ai_principal_limit(value) or setting.default
