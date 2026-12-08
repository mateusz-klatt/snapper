"""Wire projections for read-only MCP wake recovery."""

from typing import cast

from snapper.core.json_types import JsonObject
from snapper.data.repository_types import AiResearchRoundRow
from snapper.data.repository_types import AiReviewRow
from snapper.messaging.schemas.data import AiReviewRequestFrameData


def serialize_pending_ai_review(row: AiReviewRow) -> JsonObject:
    """Use the WebSocket consult serializer while exposing only actionable fields.

    Args:
        row: Review eligible for the authenticated delegate's decision.

    Returns:
        JSON-ready consult without dispatch or delegate identity fields.
    """
    frame = AiReviewRequestFrameData(
        public_id=row["public_id"],
        timestamp=row["created_at"],
        session_id=row["session_id"],
        sequence_id=row["sequence_id"],
        review_public_id=row["public_id"],
        user_public_id=row["user_public_id"],
        strategy_public_id=row["strategy_public_id"],
        wallet_public_id=row["wallet_public_id"],
        instrument_public_id=row["instrument_public_id"],
        selected_delegate_public_id=row["selected_delegate_public_id"],
        deadline=row["deadline"],
        signal_envelope=row["signal_envelope"],
        instrument_metadata=row["instrument_metadata"],
        dispatch_version=row["dispatch_version"],
    )
    fields = cast(
        JsonObject,
        frame.model_dump(
            mode="json",
            by_alias=True,
            include={
                "review_public_id",
                "strategy_public_id",
                "wallet_public_id",
                "instrument_public_id",
                "deadline",
                "signal_envelope",
                "instrument_metadata",
            },
        ),
    )
    signal = frame.signal_envelope
    return {
        **fields,
        "side": signal.get("proposed_side", signal.get("side")),
        "strength": signal.get("proposed_strength", signal.get("strength")),
        "created_at": row["created_at"].isoformat(),
    }


def serialize_pending_research_round(row: AiResearchRoundRow) -> JsonObject:
    """Expose a submittable round in the latest-wins research lifecycle.

    Args:
        row: Pending round eligible for a market view.

    Returns:
        JSON-ready round with its server-managed lifecycle metadata.
    """
    return {
        "round_public_id": row["public_id"],
        "trigger": row["trigger"],
        "created_at": row["created_at"].isoformat(),
        "expires_at": None,
        "superseded": False,
    }
