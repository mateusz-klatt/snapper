"""ORM model for durable manual futures target keeper requests.

Kept in its own module so migration and store development can evolve cleanly
without contending on the shared ``models.py`` monolith. Importing this module
registers ``futures_keeper_requests`` on :attr:`snapper.data.models.Base.metadata`.
"""

from datetime import date
from datetime import datetime

from sqlalchemy import Date
from sqlalchemy import ForeignKey
from sqlalchemy import Integer
from sqlalchemy import String
from sqlalchemy.orm import Mapped
from sqlalchemy.orm import mapped_column

from snapper.core.futures_keeper_requests import MAX_REFUSAL_CODE_LENGTH
from snapper.core.futures_keeper_requests import MAX_REQUEST_KEY_LENGTH
from snapper.data.futures_keeper_request_schema import FUTURES_KEEPER_REQUESTS_TABLE
from snapper.data.futures_keeper_request_schema import futures_keeper_request_checks
from snapper.data.futures_keeper_request_schema import futures_keeper_request_indexes
from snapper.data.models import Base
from snapper.data.models import TZDateTime
from snapper.data.models import UUIDColumn


class FuturesKeeperRequest(Base):
    """One durable manual open or child close request for the futures target keeper.

    The bound account, credential, identity proof, actor, contract, and order
    terms are immutable once stored; only the lifecycle columns and open-round
    binding progress forward under transactional account and wallet locks.
    """

    __tablename__ = FUTURES_KEEPER_REQUESTS_TABLE
    __table_args__ = (
        *futures_keeper_request_checks(),
        *futures_keeper_request_indexes(),
    )

    public_id: Mapped[str] = mapped_column(UUIDColumn(), primary_key=True)
    parent_open_public_id: Mapped[str | None] = mapped_column(
        UUIDColumn(),
        ForeignKey(
            f"{FUTURES_KEEPER_REQUESTS_TABLE}.public_id",
            name=f"fk_{FUTURES_KEEPER_REQUESTS_TABLE}_parent_open",
        ),
        nullable=True,
    )
    wallet_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    native_account_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    environment: Mapped[str] = mapped_column(String(16), nullable=False)
    credential_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    credential_timestamp: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False)
    identity_proof_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    identity_proof_digest: Mapped[str] = mapped_column(String(64), nullable=False)
    requested_by_user_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    mode: Mapped[str] = mapped_column(String(8), nullable=False)
    instrument: Mapped[str] = mapped_column(String(64), nullable=False)
    action: Mapped[str] = mapped_column(String(8), nullable=False)
    idempotency_key: Mapped[str] = mapped_column(String(MAX_REQUEST_KEY_LENGTH), nullable=False)
    side: Mapped[str | None] = mapped_column(String(4), nullable=True)
    size: Mapped[str | None] = mapped_column(String(80), nullable=True)
    reference_price: Mapped[str | None] = mapped_column(String(80), nullable=True)
    reference_price_at: Mapped[datetime | None] = mapped_column(TZDateTime(), nullable=True)
    trading_day: Mapped[date | None] = mapped_column(Date, nullable=True)
    round_number: Mapped[int | None] = mapped_column(Integer, nullable=True)
    first_sent_client_order_id: Mapped[str | None] = mapped_column(UUIDColumn(), nullable=True)
    status: Mapped[str] = mapped_column(String(24), nullable=False)
    refusal_code: Mapped[str | None] = mapped_column(String(MAX_REFUSAL_CODE_LENGTH), nullable=True)
    created_at: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False)
    expires_at: Mapped[datetime | None] = mapped_column(TZDateTime(), nullable=True)
    claimed_at: Mapped[datetime | None] = mapped_column(TZDateTime(), nullable=True)
    resolved_at: Mapped[datetime | None] = mapped_column(TZDateTime(), nullable=True)
