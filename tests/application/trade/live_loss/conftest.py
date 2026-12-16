"""Reuse the actual file-backed halt and wallet fixtures for the combined gate."""

from tests.application.trade.test_live_halt import halt_repo
from tests.application.trade.test_live_wallet_admission import wallet_case

__all__ = ["halt_repo", "wallet_case"]
