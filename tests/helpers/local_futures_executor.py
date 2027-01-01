"""A Futures executor whose real start meets a local venue and an isolated database."""

from snapper.config.credentials import CredentialVersion
from snapper.core.json_types import JsonObject
from snapper.core.types import OrderExchange
from snapper.infrastructure.exchanges.implementations.kraken_futures import (
    KrakenFuturesExchangeClient,
)
from snapper.messaging.executors.base import ExchangeExecutorService
from tests.helpers.native_account_authority import NativeAuthorityScenario


def no_public_markets() -> JsonObject:
    """Connect the client without its public market list, which these starts never use.

    Returns:
        An empty list of markets.
    """
    return {}


class LocalFuturesExecutor(ExchangeExecutorService[KrakenFuturesExchangeClient]):
    """Keep the whole start, and replace only the database, the venue and the sockets."""

    def __init__(self, scenario: NativeAuthorityScenario) -> None:
        """Belong to the wallet of the scenario.

        Args:
            scenario: The isolated database with the local venue and its client.
        """
        super().__init__(scenario.selection.wallet_public_id)
        self.scenario = scenario

    def _create_exchange_client(self) -> KrakenFuturesExchangeClient:
        """Return the real client, whose signed requests stay in this process.

        Returns:
            The client of the scenario.
        """
        return self.scenario.client

    def _get_exchange_name(self) -> OrderExchange:
        """Return the venue.

        Returns:
            Kraken Futures.
        """
        return "kraken_futures"

    async def _initialize_settings(self) -> None:
        """Take the isolated database, and no settings of a server."""
        self.repository = self.scenario.repository

    async def _resolve_credentials(self, exchange_name: OrderExchange) -> None:
        """Take the public part of the scenario's credential, and decrypt nothing."""
        selected = self.scenario.selection
        assert exchange_name == selected.exchange
        assert selected.credential_public_id is not None
        assert selected.credential_timestamp is not None
        self._credential_version = CredentialVersion(
            public_id=selected.credential_public_id,
            wallet_public_id=selected.wallet_public_id,
            exchange=selected.exchange,
            credential_type="api_key_secret",
            timestamp=selected.credential_timestamp,
        )

    def _setup_zmq_sockets(self, exchange_name: OrderExchange) -> None:
        """Open no socket."""
        assert exchange_name == "kraken_futures"
