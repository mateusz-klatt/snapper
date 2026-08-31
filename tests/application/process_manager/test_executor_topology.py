"""Direct tests for the shared executor-topology resolver's two failure modes.

:func:`resolve_executor_topology` serves two callers with opposite risk
profiles, and the whole point of the ``strict`` flag is that they must diverge
on FAILURE while staying identical on POLICY.

The spawner (``strict=False``) fails OPEN: a repository read that raises
resolves to an unrestricted topology so every credential keeps its order
executor, because silently dropping a trading executor is worse than
temporarily running one for a mint identity.

The P&L snapshotter (``strict=True``) fails CLOSED: a repository read that
raises must propagate. A fail-open read on the valuation path would let the
snapshotter WRITE AND PERMANENTLY SEAL a pass computed under a topology nobody
decided — and a later database recovery emits no evidence-journal event, so the
re-arm that would recompute the scope never fires and the fabricated seal is
final.

Deliberate policy outcomes are not failures: an empty pin, a pin whose label is
blank, a label matching zero or several live wallets, and a declared wallet
carrying trading evidence all resolve unrestricted in BOTH modes. These tests
pin that split at the resolver itself; the spawner-level tests in
``test_process_launcher.py`` cover the same policy through
``spawn_per_wallet_executors``.
"""

from collections.abc import Sequence
from datetime import UTC
from datetime import datetime
from typing import cast

import pytest
from loguru import logger

from snapper.application.process_manager.executor_topology import ExecutorCredentialDisposition
from snapper.application.process_manager.executor_topology import resolve_executor_topology
from snapper.core.json_types import JsonValue
from snapper.data.repository import Repository
from snapper.data.repository_types import ScopeGrantRow
from snapper.data.repository_types import WalletCredentialRow
from snapper.data.repository_types import WalletRow

_AS_OF = datetime(2026, 8, 26, 12, 0, tzinfo=UTC)
_MINT_WALLET = "00000000-0000-7000-8000-0000000000c1"
_OTHER_WALLET = "00000000-0000-7000-8000-0000000000c2"
_PAPER_WALLET = "00000000-0000-7000-8000-0000000000c3"


def _clock() -> datetime:
    """Return the frozen bus time every resolver read is taken at."""
    return _AS_OF


def _credential(public_id: str, wallet_public_id: str, exchange: str) -> WalletCredentialRow:
    """Build one minimal active wallet-credential row for the resolver.

    Args:
        public_id: Credential public id.
        wallet_public_id: Owning wallet public id.
        exchange: Exchange slug the credential authenticates against.

    Returns:
        Row dict matching ``WalletCredentialRow``.
    """
    return {
        "public_id": public_id,
        "wallet_public_id": wallet_public_id,
        "exchange": exchange,
        "credential_type": "api_key_secret",
        "encrypted_payload": "enc",
        "label": None,
        "timestamp": _AS_OF,
        "session_id": "sess",
        "sequence_id": 1,
    }


def _wallet(public_id: str, label: str, *, is_paper: bool = False) -> WalletRow:
    """Build one active wallet catalogue row.

    Args:
        public_id: Wallet public id.
        label: Wallet label a ``label:`` pin resolves against.
        is_paper: Whether the wallet is a paper wallet.

    Returns:
        Row dict matching ``WalletRow``.
    """
    return {
        "public_id": public_id,
        "label": label,
        "description": None,
        "is_paper": is_paper,
        "timestamp": _AS_OF,
        "session_id": "sess",
        "sequence_id": 1,
    }


def _scope_grant(wallet_public_id: str) -> ScopeGrantRow:
    """Build one active scope grant proving the wallet is authorized to trade.

    Args:
        wallet_public_id: Wallet the grant is attached to.

    Returns:
        Row dict matching ``ScopeGrantRow``.
    """
    return {
        "public_id": "grant-1",
        "operator_public_id": "00000000-0000-7000-8000-0000000000f1",
        "wallet_public_id": wallet_public_id,
        "granted_by_user_public_id": "00000000-0000-7000-8000-0000000000f2",
        "scope_kind": "underlying",
        "underlying_public_id": "00000000-0000-7000-8000-0000000000f3",
        "instrument_public_id": None,
        "note": None,
        "timestamp": _AS_OF,
        "known_to": datetime(9999, 12, 31, tzinfo=UTC),
        "session_id": "sess",
        "sequence_id": 1,
    }


class _TopologyRepo:
    """Repository stub exposing exactly the three reads the resolver performs.

    Each read can be armed to raise independently so a genuine FAILURE of one
    read is provable in isolation, and so a test can distinguish the
    order-count probe from the scope-grant probe even though the resolver
    guards both with a single ``try``.
    """

    def __init__(self, wallets: Sequence[WalletRow] = ()) -> None:
        """Start with a wallet catalogue, no trading evidence, and no faults.

        Args:
            wallets: Active wallet catalogue returned by the label lookup.
        """
        self.wallets: list[WalletRow] = list(wallets)
        self.order_count: int = 0
        self.grants: list[ScopeGrantRow] = []
        self.wallets_error: Exception | None = None
        self.orders_error: Exception | None = None
        self.grants_error: Exception | None = None
        self.order_count_calls: list[list[str] | None] = []
        self.grant_calls: list[str] = []

    async def list_active_wallets(self, as_of: datetime) -> list[WalletRow]:
        """Return the active wallet catalogue, or raise the armed fault.

        Args:
            as_of: Bus time for the temporal read.

        Returns:
            The configured active wallet rows.
        """
        if self.wallets_error is not None:
            raise self.wallets_error
        return list(self.wallets)

    async def get_orders_total_count(
        self,
        as_of: datetime,
        symbol: str | None = None,
        exchange: str | None = None,
        status: str | None = None,
        wallet_public_ids: list[str] | None = None,
    ) -> int:
        """Return the wallet's order count, or raise the armed fault.

        Args:
            as_of: Bus time for the temporal read.
            symbol: Unused symbol filter of the mirrored repository signature.
            exchange: Unused exchange filter of the mirrored signature.
            status: Unused status filter of the mirrored signature.
            wallet_public_ids: Wallet filter the resolver narrows the probe to.

        Returns:
            The configured order count.
        """
        self.order_count_calls.append(wallet_public_ids)
        if self.orders_error is not None:
            raise self.orders_error
        return self.order_count

    async def list_active_scope_grants_for_wallet(
        self, wallet_public_id: str, as_of: datetime
    ) -> list[ScopeGrantRow]:
        """Return the wallet's active scope grants, or raise the armed fault.

        Args:
            wallet_public_id: Wallet whose grants are probed.
            as_of: Bus time for the temporal read.

        Returns:
            The configured active scope grant rows.
        """
        self.grant_calls.append(wallet_public_id)
        if self.grants_error is not None:
            raise self.grants_error
        return list(self.grants)


def _catalogue() -> _TopologyRepo:
    """Build the shared catalogue: two live ``market-data`` wallets and a paper one."""
    return _TopologyRepo(
        wallets=[
            _wallet(_MINT_WALLET, "market-data"),
            _wallet(_OTHER_WALLET, "market-data"),
            _wallet(_PAPER_WALLET, "paper-desk", is_paper=True),
        ]
    )


def _credentials() -> list[WalletCredentialRow]:
    """Return one kraken credential for the mint candidate and one for another wallet."""
    return [
        _credential("cred-mint", _MINT_WALLET, "kraken"),
        _credential("cred-other", _OTHER_WALLET, "kraken"),
    ]


async def _resolve(
    repo: _TopologyRepo,
    raw_pin: JsonValue,
    *,
    strict: bool,
    credentials: Sequence[WalletCredentialRow] | None = None,
) -> tuple[str, frozenset[str]]:
    """Resolve a topology against the stub and project it for assertions.

    Args:
        repo: The armed repository stub.
        raw_pin: Parsed mint-wallet setting payload.
        strict: Whether resolution failures raise instead of failing open.
        credentials: Credential catalogue; the shared two-wallet set by default.

    Returns:
        The resolved mint wallet id and the exchanges other wallets hold.
    """
    topology = await resolve_executor_topology(
        cast(Repository, repo),
        _credentials() if credentials is None else credentials,
        raw_pin,
        _clock,
        strict=strict,
    )
    return topology.mint_wallet_public_id, topology.exchanges_with_other_wallets


class TestStrictResolverFailsClosed:
    """The snapshotter variant raises on every read failure.

    Each of the resolver's three repository reads is armed to raise in
    isolation, because a strict caller that swallowed even one of them could
    seal a pass computed under an undecided topology.
    """

    @pytest.mark.asyncio
    async def test_strict_raises_when_wallet_catalogue_read_fails(self) -> None:
        """A failed wallet-catalogue read propagates instead of resolving open.

        Given: A ``label:`` pin and a wallet catalogue read that raises,
        When: The topology is resolved with ``strict=True``,
        Then: The original exception escapes, so the snapshotter's per-wallet
            isolation writes nothing for the tick rather than sealing a pass
            whose mint identity was never actually looked up.
        """
        repo = _catalogue()
        repo.wallets_error = RuntimeError("catalogue down")
        with pytest.raises(RuntimeError, match="catalogue down"):
            await _resolve(repo, "label:market-data", strict=True)

    @pytest.mark.asyncio
    async def test_strict_raises_when_order_count_read_fails(self) -> None:
        """A failed order-count probe propagates instead of resolving open.

        Given: A verbatim public-id pin and an order-count probe that raises,
        When: The topology is resolved with ``strict=True``,
        Then: The original exception escapes — an unverifiable trading-evidence
            probe must not be read as "no evidence".
        """
        repo = _catalogue()
        repo.orders_error = RuntimeError("orders down")
        with pytest.raises(RuntimeError, match="orders down"):
            await _resolve(repo, _MINT_WALLET, strict=True)
        assert repo.order_count_calls == [[_MINT_WALLET]]

    @pytest.mark.asyncio
    async def test_strict_raises_when_scope_grant_read_fails(self) -> None:
        """A failed scope-grant probe propagates even when the order probe answered.

        Given: A verbatim public-id pin, a clean order count, and a scope-grant
            read that raises,
        When: The topology is resolved with ``strict=True``,
        Then: The original exception escapes. The two probes share one ``try``,
            so this pins that the SECOND one failing is caught as well and is
            not masked by the first having succeeded.
        """
        repo = _catalogue()
        repo.grants_error = RuntimeError("grants down")
        with pytest.raises(RuntimeError, match="grants down"):
            await _resolve(repo, _MINT_WALLET, strict=True)
        assert repo.grant_calls == [_MINT_WALLET]

    @pytest.mark.asyncio
    async def test_strict_label_pin_reaches_the_evidence_probes(self) -> None:
        """A label pin resolved strictly still fails closed on the evidence probe.

        Given: A ``label:`` pin matching exactly one live wallet and a
            scope-grant read that raises,
        When: The topology is resolved with ``strict=True``,
        Then: The exception escapes, proving the strict flag is carried through
            the label branch into the trading-evidence probe rather than being
            consumed by the catalogue read alone.
        """
        repo = _TopologyRepo(wallets=[_wallet(_MINT_WALLET, "market-data")])
        repo.grants_error = RuntimeError("grants down")
        with pytest.raises(RuntimeError, match="grants down"):
            await _resolve(repo, "label:market-data", strict=True)


class TestSpawnerStillFailsOpen:
    """Regression belt: the spawner's fail-open behavior is unchanged.

    The strict flag was added for the valuation path only. Losing an order
    executor is more dangerous than temporarily running one for a mint
    identity, so the default caller must still resolve unrestricted — and say
    so — on exactly the failures the strict caller raises on.
    """

    @staticmethod
    def _warnings() -> tuple[list[str], int]:
        """Attach a warning-level sink and return its buffer and sink id."""
        messages: list[str] = []
        sink_id = logger.add(lambda msg: messages.append(str(msg)), level="WARNING")
        return messages, sink_id

    @pytest.mark.asyncio
    async def test_wallet_catalogue_failure_resolves_unrestricted(self) -> None:
        """A failed catalogue read leaves every credential executor-backed.

        Given: A ``label:`` pin and a wallet catalogue read that raises,
        When: The topology is resolved with the default (spawner) mode,
        Then: No wallet is excluded, every exchange stays covered, and the
            fail-open decision is announced in a warning.
        """
        repo = _catalogue()
        repo.wallets_error = RuntimeError("catalogue down")
        messages, sink_id = self._warnings()
        try:
            mint, exchanges = await _resolve(repo, "label:market-data", strict=False)
        finally:
            logger.remove(sink_id)
        assert mint == ""
        assert exchanges == frozenset({"kraken"})
        assert any("wallet catalogue lookup for mint-pin label failed" in m for m in messages)

    @pytest.mark.asyncio
    async def test_order_count_failure_resolves_unrestricted(self) -> None:
        """A failed order-count probe leaves every credential executor-backed.

        Given: A verbatim public-id pin and an order-count probe that raises,
        When: The topology is resolved with the default (spawner) mode,
        Then: The pinned wallet is NOT excluded and the fail-open decision is
            announced in a warning.
        """
        repo = _catalogue()
        repo.orders_error = RuntimeError("orders down")
        messages, sink_id = self._warnings()
        try:
            mint, exchanges = await _resolve(repo, _MINT_WALLET, strict=False)
        finally:
            logger.remove(sink_id)
        assert mint == ""
        assert exchanges == frozenset({"kraken"})
        assert any("trading-evidence probe for mint-pin wallet failed" in m for m in messages)

    @pytest.mark.asyncio
    async def test_scope_grant_failure_resolves_unrestricted(self) -> None:
        """A failed scope-grant probe leaves every credential executor-backed.

        Given: A verbatim public-id pin, a clean order count, and a scope-grant
            read that raises,
        When: The topology is resolved with the default (spawner) mode,
        Then: The pinned wallet is NOT excluded and the fail-open decision is
            announced in a warning.
        """
        repo = _catalogue()
        repo.grants_error = RuntimeError("grants down")
        messages, sink_id = self._warnings()
        try:
            mint, exchanges = await _resolve(repo, _MINT_WALLET, strict=False)
        finally:
            logger.remove(sink_id)
        assert mint == ""
        assert exchanges == frozenset({"kraken"})
        assert any("trading-evidence probe for mint-pin wallet failed" in m for m in messages)

    @pytest.mark.parametrize(
        ("raw_pin", "fault"),
        [
            ("label:market-data", "wallets_error"),
            (_MINT_WALLET, "orders_error"),
            (_MINT_WALLET, "grants_error"),
        ],
    )
    @pytest.mark.asyncio
    async def test_omitted_strict_argument_is_fail_open(self, raw_pin: str, fault: str) -> None:
        """The DEFAULT resolution mode is the spawner's fail-open one.

        Given: Each of the three repository reads armed to raise in turn,
        When: The topology is resolved WITHOUT passing ``strict`` at all,
        Then: It resolves unrestricted. Every other test in this class states
            ``strict=False`` explicitly, so this is the only one that would
            notice the default flipping to ``True`` — a one-character change
            that would take the whole executor fleet down on any transient
            database blip at boot.
        """
        repo = _catalogue()
        setattr(repo, fault, RuntimeError("read down"))
        topology = await resolve_executor_topology(
            cast(Repository, repo), _credentials(), raw_pin, _clock
        )
        assert topology.mint_wallet_public_id == ""
        assert topology.exchanges_with_other_wallets == frozenset({"kraken"})

    @pytest.mark.asyncio
    async def test_unrestricted_topology_runs_every_credential(self) -> None:
        """An unrestricted topology classifies every credential as ``RUN``.

        Given: A catalogue failure resolving the topology open,
        When: Each credential is classified,
        Then: Both run — the operational meaning of "fail open", stated at the
            disposition rather than only at the resolved id.
        """
        repo = _catalogue()
        repo.wallets_error = RuntimeError("catalogue down")
        topology = await resolve_executor_topology(
            cast(Repository, repo), _credentials(), "label:market-data", _clock, strict=False
        )
        assert [topology.disposition_for(row) for row in _credentials()] == [
            ExecutorCredentialDisposition.RUN,
            ExecutorCredentialDisposition.RUN,
        ]


class TestPolicyOutcomesAreModeIndependent:
    """Deliberate policy decisions resolve identically in both modes.

    Only genuine read FAILURES split the two callers. A policy branch that
    started raising under ``strict=True`` would take the snapshotter down on a
    perfectly healthy database whose operator simply had not pinned a mint
    wallet — which is the normal configuration.
    """

    @pytest.mark.parametrize("strict", [True, False])
    @pytest.mark.parametrize(
        "raw_pin",
        [
            "",
            "   ",
            True,
            None,
            42,
            "label:",
            "label:   ",
            "label:ghost",
            "label:market-data",
            "label:paper-desk",
        ],
    )
    @pytest.mark.asyncio
    async def test_pin_shape_policy_resolves_unrestricted(
        self, raw_pin: JsonValue, strict: bool
    ) -> None:
        """Every pin-shape policy branch resolves unrestricted in both modes.

        Given: A healthy catalogue holding two live ``market-data`` wallets and
            one paper wallet, and a pin that is empty, non-string, blank after
            the ``label:`` prefix, or matched by zero, several, or only paper
            wallets,
        When: The topology is resolved with ``strict`` both ways,
        Then: No wallet is excluded in either mode — these are decisions the
            resolver MADE, not reads it failed to make.
        """
        mint, exchanges = await _resolve(_catalogue(), raw_pin, strict=strict)
        assert mint == ""
        assert exchanges == frozenset({"kraken"})

    @pytest.mark.parametrize("strict", [True, False])
    @pytest.mark.asyncio
    async def test_order_evidence_refuses_exclusion_in_both_modes(self, strict: bool) -> None:
        """A pinned wallet holding orders keeps its executor in both modes.

        Given: A verbatim pin whose wallet has one order (a read-only mint key
            cannot produce an order row, so the declaration is wrong),
        When: The topology is resolved with ``strict`` both ways,
        Then: The exclusion is refused identically — the probe SUCCEEDED and
            answered "this is a trading wallet".
        """
        repo = _catalogue()
        repo.order_count = 1
        mint, _ = await _resolve(repo, _MINT_WALLET, strict=strict)
        assert mint == ""

    @pytest.mark.parametrize("strict", [True, False])
    @pytest.mark.asyncio
    async def test_scope_grant_evidence_refuses_exclusion_in_both_modes(self, strict: bool) -> None:
        """A pinned wallet holding scope grants keeps its executor in both modes.

        Given: A verbatim pin whose wallet has zero orders but an active scope
            grant (the fresh-wallet bootstrap hole: a mis-pinned trading wallet
            that has not traded yet),
        When: The topology is resolved with ``strict`` both ways,
        Then: The exclusion is refused identically in both modes.
        """
        repo = _catalogue()
        repo.grants = [_scope_grant(_MINT_WALLET)]
        mint, _ = await _resolve(repo, _MINT_WALLET, strict=strict)
        assert mint == ""

    @pytest.mark.parametrize("strict", [True, False])
    @pytest.mark.asyncio
    async def test_clean_verbatim_pin_resolves_the_mint_in_both_modes(self, strict: bool) -> None:
        """A clean verbatim pin excludes the mint wallet identically in both modes.

        Positive control for the whole split: ``strict`` must change only what
        happens when a read FAILS, never what a successful resolution decides.
        Without this, making ``strict=True`` resolve unrestricted unconditionally
        would still pass every refusal test above.
        """
        mint, exchanges = await _resolve(_catalogue(), _MINT_WALLET, strict=strict)
        assert mint == _MINT_WALLET
        assert exchanges == frozenset({"kraken"})

    @pytest.mark.parametrize("strict", [True, False])
    @pytest.mark.asyncio
    async def test_clean_label_pin_resolves_the_mint_in_both_modes(self, strict: bool) -> None:
        """A label pin matching exactly one live wallet resolves it in both modes.

        Given: A catalogue holding a single live ``market-data`` wallet and no
            trading evidence,
        When: The topology is resolved with ``strict`` both ways,
        Then: That wallet is the mint identity and the other wallet's exchange
            coverage is what the sole-holder belt will consult.
        """
        repo = _TopologyRepo(
            wallets=[_wallet(_MINT_WALLET, "market-data"), _wallet(_OTHER_WALLET, "trading")]
        )
        mint, exchanges = await _resolve(repo, "label:market-data", strict=strict)
        assert mint == _MINT_WALLET
        assert exchanges == frozenset({"kraken"})

    @pytest.mark.parametrize("strict", [True, False])
    @pytest.mark.asyncio
    async def test_sole_exchange_holder_still_runs_in_both_modes(self, strict: bool) -> None:
        """The sole-holder belt keeps the mint's executor when nobody else covers it.

        Given: A resolved mint wallet holding the ONLY kraken credential,
        When: The credential is classified in either mode,
        Then: It is the sole exchange holder rather than excluded — the belt is
            derived from the credential catalogue and is mode-independent.
        """
        credentials = [_credential("cred-mint", _MINT_WALLET, "kraken")]
        topology = await resolve_executor_topology(
            cast(Repository, _catalogue()), credentials, _MINT_WALLET, _clock, strict=strict
        )
        assert topology.mint_wallet_public_id == _MINT_WALLET
        assert topology.exchanges_with_other_wallets == frozenset()
        assert (
            topology.disposition_for(credentials[0])
            == ExecutorCredentialDisposition.MINT_WALLET_ONLY_EXCHANGE_HOLDER
        )
