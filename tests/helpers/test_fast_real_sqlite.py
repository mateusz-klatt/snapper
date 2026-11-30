"""Prove the real SQLite read cache cannot hide another session's event row."""

from pathlib import Path

import pytest
from sqlalchemy import inspect
from sqlalchemy import select

from snapper.data.models import ContractAccountingEvent
from snapper.data.native_financial_event_family import bind_native_financial_event_family
from snapper.data.native_financial_source_binding_v2 import NativeFinancialBindingError
from tests.helpers.fast_real_sqlite import _CACHE
from tests.helpers.fast_real_sqlite import fast_real_sqlite_scope
from tests.helpers.native_position_recording_v3 import native_position_recording_scenario_v3
from tests.helpers.native_position_recording_v3 import record_native_position_scenario_v3

pytestmark = pytest.mark.asyncio


async def test_foreign_session_event_row_is_not_served_from_cache(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Refuse a cached event bind when the row belongs to another still-open session.

    Given: Session A has bound a committed native event and retained that frozen result.
    When: The same cutoff is requested on A with the row loaded by still-open session B.
    Then: The production row-in-session refusal fires and the cached material is not returned.
    """
    with fast_real_sqlite_scope(monkeypatch):
        async with native_position_recording_scenario_v3(tmp_path, monkeypatch) as scenario:
            recorded = await record_native_position_scenario_v3(scenario)
            repository = scenario.source.repository
            async with repository.session() as owner:
                row = (
                    await owner.scalars(
                        select(ContractAccountingEvent).where(
                            ContractAccountingEvent.public_id == recorded.position.public_id
                        )
                    )
                ).one()
                known_at = row.timestamp
                await bind_native_financial_event_family(owner, row, known_at)
                cached = owner.sync_session.info[_CACHE]
                assert ("event", (recorded.position.public_id, known_at)) in cached
                async with repository.session() as foreign:
                    other = (
                        await foreign.scalars(
                            select(ContractAccountingEvent).where(
                                ContractAccountingEvent.public_id == recorded.position.public_id
                            )
                        )
                    ).one()
                    assert inspect(other).session is foreign.sync_session
                    assert inspect(other).session is not owner.sync_session
                    with pytest.raises(
                        NativeFinancialBindingError,
                        match="native_admitted_event_projection_or_retained_clock_mismatch",
                    ):
                        await bind_native_financial_event_family(owner, other, known_at)
