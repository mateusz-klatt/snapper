"""Read an operator's fee comparison using the selected wallet's credential."""

from datetime import UTC
from datetime import datetime
from decimal import Decimal

from cryptography.fernet import InvalidToken

from snapper.application.futures_keeper.requests import KeeperRequestError
from snapper.application.services.settings import SettingsService
from snapper.config.credentials import CredentialNotFoundError
from snapper.config.credentials import CredentialResolver
from snapper.core.futures_target_keeper import KEEPER_CONTRACTS
from snapper.core.futures_target_keeper import TAKER_FEE
from snapper.core.futures_target_keeper import KeeperOrder
from snapper.core.futures_target_keeper import KeeperRound
from snapper.core.json_types import JsonObject
from snapper.data.futures_target_keeper_store import load_keeper_fee_round
from snapper.data.repository import Repository
from snapper.infrastructure.exchanges.kraken_futures_keeper_history import HistoryAccessDeniedError
from snapper.infrastructure.exchanges.kraken_futures_keeper_history import KrakenHistoryCredential
from snapper.infrastructure.exchanges.kraken_futures_keeper_history import KrakenHistoryEnvironment
from snapper.infrastructure.exchanges.kraken_futures_keeper_history import read_round_funding
from snapper.infrastructure.network.egress_context import executor_egress_scope
from snapper.infrastructure.network.egress_pool import initialize_executor_egress

_EXCHANGE = "kraken_futures"
_CREDENTIAL_ERRORS = (CredentialNotFoundError, InvalidToken, ValueError)


async def _wallet_fee(
    repository: Repository, settings: SettingsService, round_: KeeperRound, account_digest: str
) -> tuple[Decimal | None, str]:
    """Read what the account log booked, with the executor's wallet key and egress preference.

    The status names the condition that failed if the log doesn't confirm every execution.
    """
    try:
        values = await CredentialResolver(repository).get_credentials(
            exchange=_EXCHANGE, wallet_public_id=round_.first.scope.wallet_public_id
        )
        environment = KrakenHistoryEnvironment(values.get("environment", "production"))
    except _CREDENTIAL_ERRORS:
        return None, "wallet_credential_unavailable"

    key, secret = values.get("api_key"), values.get("api_secret")
    if not key or not secret:
        return None, "wallet_credential_unavailable"
    credential = KrakenHistoryCredential(environment, key, secret)
    try:
        await settings.initialize()
        prefer_vpn = await initialize_executor_egress(settings)
        with executor_egress_scope(
            exchange=_EXCHANGE, operation="keeper_fee_history", prefer_vpn=prefer_vpn
        ):
            reading = await read_round_funding(
                round_, account_digest, credential, datetime.now(UTC)
            )
    except HistoryAccessDeniedError:
        return None, "history_access_denied"
    finally:
        await settings.shutdown()
    if reading is None:
        return None, "history_unreadable"
    if reading.verdict.executions is None:
        return None, reading.verdict.reason
    fees = (execution.fee_usd for execution in reading.verdict.executions)
    return sum(fees, Decimal(0)), "verified"


async def describe_round_fee(
    repository: Repository, settings: SettingsService, opening: KeeperOrder
) -> JsonObject:
    """Compare a finished journal round with its Kraken history evidence.

    Args:
        repository: Keeper journal and wallet credential repository.
        settings: Process-local executor egress settings service.
        opening: Opening identity of the selected round.

    Returns:
        Estimated and verified USD fees and the status of the verification.

    Raises:
        KeeperRequestError: The contract is unsupported or the round is absent or unfinished.
    """
    if opening.scope.instrument not in KEEPER_CONTRACTS:
        raise KeeperRequestError("refused: choose BTC-USD-PERP or ETH-USD-PERP")
    async with repository.session() as session:
        round_, account_digest = await load_keeper_fee_round(session, opening)
    if round_ is None or round_.finished_at is None:
        raise KeeperRequestError("No finished live keeper round matches that selection")
    value = sum((state.value_usd for state in (*round_.openings, *round_.closings)), Decimal(0))
    real, status = None, "missing_account_binding"
    if round_.has_unknown_result:
        status = "unknown"
    elif account_digest is not None:
        real, status = await _wallet_fee(repository, settings, round_, account_digest)
    return {
        "estimated_fee_usd": format(value * TAKER_FEE, "f"),
        "real_fee_usd": None if real is None else format(real, "f"),
        "real_fee_status": status,
    }
