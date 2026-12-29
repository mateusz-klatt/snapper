"""Immutable Kraken margin cash evidence shared by write and read paths."""

from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from typing import Literal


@dataclass(frozen=True, slots=True)
class MarginCashCredentialRevision:
    """Public, immutable lineage copied from the credential used by the client."""

    public_id: str
    wallet_public_id: str
    exchange: str
    credential_type: str
    timestamp: datetime


@dataclass(frozen=True, slots=True)
class MarginCashTerminalReceipt:
    """Immutable receipt scope and window loaded from the terminal ledger row."""

    observation_id: str
    wallet_public_id: str
    exchange: str
    mode: str
    window_start: int
    window_end: int
    evidence_status: str | None


@dataclass(frozen=True, slots=True)
class MarginCashCutLineage:
    """One proven cash cut and the exact native, account and local sources behind it."""

    public_id: str
    wallet_public_id: str
    account_scope: str
    opening_generation_public_id: str
    method_config_revision_id: int
    credential: MarginCashCredentialRevision
    venue_account_state_public_id: str
    venue_account_observation_id: int
    terminal_receipt_id: str
    terminal_receipt: MarginCashTerminalReceipt
    cutoff: Decimal
    source_watermark: int
    source_chain_tip: str


@dataclass(frozen=True, slots=True)
class MarginCashOpeningPromotion:
    """The exact matched certificate that activated an existing closing cut as an opening."""

    opening_cut_public_id: str
    previous_opening_cut_public_id: str
    source_certificate_public_id: str


@dataclass(frozen=True, slots=True)
class MarginCashCertificateLineage:
    """Identity and authority of one cash comparison between certified cuts."""

    public_id: str
    method_config_public_id: str
    opening: MarginCashCutLineage
    closing: MarginCashCutLineage
    native_manifest_ref: str
    evaluation_status: Literal["matched", "mismatched"]
    authoritative_until: datetime
    opening_promotion: MarginCashOpeningPromotion | None = None


@dataclass(frozen=True, slots=True)
class SettledMarginCashCapture:
    """The exact native receipt boundary for one still-fresh account capture."""

    terminal_receipt_id: str
    cutoff_text: str
    source_watermark: int
    authoritative_until: datetime


@dataclass(frozen=True, slots=True)
class MarginCashReadAuthority:
    """The current observation's certificate and its live authority checks."""

    lineage: MarginCashCertificateLineage | None
    active_config_public_id: str | None
    active_config_revision_id: int | None
    opening_is_current: bool
    credential_is_current: bool
    source_is_current: bool
