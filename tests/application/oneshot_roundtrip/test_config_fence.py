"""Exercise label and UUID pins through the one-shot workflow."""

import json
from datetime import timedelta
from uuid import uuid7

from sqlalchemy import select

from snapper.application.oneshot_roundtrip.workflow import advance_oneshot
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import Instrument
from snapper.data.models import Operator
from snapper.data.models import Setting
from snapper.data.models import Wallet
from snapper.data.models import WalletOperatorScopeGrant
from snapper.data.repository import SQLAlchemyRepository
from tests.application.oneshot_roundtrip.support import NAME
from tests.application.oneshot_roundtrip.support import NOW
from tests.application.oneshot_roundtrip.support import OPERATOR
from tests.application.oneshot_roundtrip.support import WALLET
from tests.application.oneshot_roundtrip.support import Poll
from tests.application.oneshot_roundtrip.support import journal
from tests.application.oneshot_roundtrip.support import persist
from tests.application.oneshot_roundtrip.support import request
from tests.application.oneshot_roundtrip.test_review_fixes import _prove

_OPERATOR_LABEL = "Cash test operator"
_WALLET_LABEL = "Cash test wallet"


async def _use_labels(repository: SQLAlchemyRepository, wallet_label: str) -> None:
    """Store the process configuration with label references."""
    async with repository.session() as session:
        setting = await session.scalar(
            select(Setting).where(
                Setting.key == f"process_{NAME}", Setting.known_to == KNOWN_TO_MAX
            )
        )
        assert setting is not None
        config = json.loads(setting.value)
        config["parameters"]["wallet_public_id"] = f"label:{wallet_label}"
        config["parameters"]["operator_public_id"] = f"label:{_OPERATOR_LABEL}"
        setting.value = json.dumps(config)
        await session.commit()


async def _add_catalog_scope(repository: SQLAlchemyRepository) -> None:
    """Add the active operator, live wallet, and trade grant used by launch."""
    async with repository.session() as session:
        instrument = await session.scalar(select(Instrument.public_id))
    assert instrument is not None
    provenance = {"session_id": str(uuid7()), "sequence_id": 1, "timestamp": NOW}
    await persist(
        repository,
        Operator(public_id=OPERATOR, label=_OPERATOR_LABEL, **provenance),
        Wallet(public_id=WALLET, label=_WALLET_LABEL, **provenance),
        WalletOperatorScopeGrant(
            operator_public_id=OPERATOR,
            wallet_public_id=WALLET,
            granted_by_user_public_id=str(uuid7()),
            scope_kind="instrument",
            instrument_public_id=instrument,
            **provenance,
        ),
    )


async def test_resolved_label_scope_owns_buy_and_sell(repo: SQLAlchemyRepository) -> None:
    """A consistently resolved wallet and operator can claim both legs.

    Given: The enabled config supplies valid wallet and operator labels.
    When: The workflow admits and proves a buy, then claims the sell.
    Then: The sell envelope still names the wallet and operator UUIDs.
    """
    await _add_catalog_scope(repo)
    await _use_labels(repo, _WALLET_LABEL)
    await _prove(repo)
    claimed = await advance_oneshot(repo, request(Poll(now=NOW + timedelta(seconds=6))))
    assert claimed.envelope is not None
    assert claimed.envelope.wallet_public_id == WALLET
    assert claimed.envelope.operator_public_id == OPERATOR


async def test_unresolved_label_stops_the_exit(repo: SQLAlchemyRepository) -> None:
    """An unresolved wallet label cannot own the funded leg.

    Given: A funded round trip pinned to a resolved wallet and operator.
    When: The config points to a missing wallet label before the sell claim.
    Then: The workflow records a halt and produces no sell envelope.
    """
    await _add_catalog_scope(repo)
    await _use_labels(repo, _WALLET_LABEL)
    await _prove(repo)
    await _use_labels(repo, "Missing wallet")
    stopped = await advance_oneshot(repo, request(Poll(now=NOW + timedelta(seconds=6))))
    assert stopped.envelope is None
    row = await journal(repo)
    assert row is not None and row.incident_reason == "halt"
