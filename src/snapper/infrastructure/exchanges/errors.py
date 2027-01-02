"""Cross-venue exchange error types shared by executor and venue clients.

Order submission is the only non-idempotent venue mutation in the system. Its transport
failures split into two safety classes that demand opposite handling.
A failure that provably happened BEFORE the request left the process
(credentials missing, circuit breaker open, symbol mapping error) may
be treated as a definitive rejection. A failure AFTER the send may mean
the venue accepted and even filled the order although the response was
lost — treating that as rejected fabricates wrong state: the engine
clears its in-flight intent, can re-emit a replacement order, and the
live "ghost" doubles real exposure.

Venue clients wrap only the genuinely ambiguous failures of their
``create_order`` call in :class:`AmbiguousOrderSubmitError`; everything
else keeps its native type. The executor maps the wrapper to the
non-terminal UNKNOWN order event and venue verification instead of the
REJECTED path.
"""

from dataclasses import dataclass
from typing import Final

from snapper.core.live_order_risk import LIVE_ORDER_NOTIONAL_CAP_EXCEEDED

PAPER_STOP_ORDER_UNSUPPORTED_MESSAGE: Final[str] = (
    "Paper trading does not support stop orders (no trigger simulation)"
)


class PaperStopOrderUnsupportedError(ValueError):
    """Paper trading refuses stop orders because it has no trigger simulation."""

    public_reason: Final[str] = PAPER_STOP_ORDER_UNSUPPORTED_MESSAGE

    def __init__(self) -> None:
        """Initialize with the fixed public refusal text."""
        super().__init__(self.public_reason)


class AmbiguousOrderCancelError(RuntimeError):
    """A cancel may have reached the venue and must be reconciled by order ID."""


class OrderNotFoundError(ValueError):
    """The venue answered, but it neither lists the order nor shows how it ended."""


class OrderLimitPriceUnconfirmedError(ValueError):
    """The adapter could not preserve the checked limit price before send."""


class KrakenOrderNotSentError(Exception):
    """Kraken order preparation failed before invoking an AddOrder transport."""


class KrakenOrderValidationError(ValueError, KrakenOrderNotSentError):
    """Invalid Kraken order material prevented any placement attempt."""


class KrakenOrderCredentialsError(RuntimeError, KrakenOrderNotSentError):
    """Missing Kraken credentials prevented any placement attempt."""


class OrderNotionalWireBoundError(ValueError):
    """Venue formatting could not keep the wire order within its checked notional."""

    refusal_reason = LIVE_ORDER_NOTIONAL_CAP_EXCEEDED

    def __init__(self, detail: str) -> None:
        """Retain the stable risk code alongside the venue-specific detail."""
        super().__init__(f"{self.refusal_reason}: {detail}")


class AmbiguousOrderSubmitError(RuntimeError):
    """Order submit failed in a way where the venue MAY have the order.

    Raised by venue client ``create_order`` implementations when the
    request may have reached the exchange but no usable response came
    back (request timeout, connection reset after send, 5xx from a
    gateway, unparseable body on an HTTP 200). The original transport
    error is chained as ``__cause__`` via ``raise ... from``.

    Attributes:
        client_order_id: Correlation id the submit was sent with,
            carried for log and alert context only. Every adapter in
            this repo passes ``request.client_order_id`` unmodified, and
            that equality is an ADAPTER INVARIANT — a convention this
            class does not and cannot enforce. Nothing checks it: the
            constructor accepts any string, and ``ExchangeOrderRequest``
            constrains only what an adapter is GIVEN, never what it
            chooses to raise with. Keep the invariant when adding a
            venue. NOTHING in ``src`` reads this attribute, and in
            particular the executor does NOT verify against it:
            ``_verify_ambiguous_submit`` queries the venue with
            ``order.client_order_id``, taken from the core order it is
            resolving. So a divergent value here would not merely be
            cosmetic-but-harmless — it would be an invisible lie in the
            logs and alerts an operator reaches for first, pointing at
            an id the recovery path never used. Do not treat this field
            as the thing that decides the order's fate; treating it that
            way is what made a fabricated venue id look survivable.
        instrument: Native instrument symbol of the submit, carried for
            log and alert context.
        venue_answered: Whether the venue returned a synchronous answer
            that simply could not be classified, as opposed to no usable
            answer arriving at all. This is a statement about the SHAPE
            of the failure, not a timing policy: the executor owns the
            timing and maps this flag to a verification schedule in
            ``_verify_ambiguous_submit``. False (the default, and what
            every transport failure raises) means the response was lost,
            so the venue may still be materializing an order the request
            created and an immediate lookup could read a listing that
            has not caught up. True means a healthy venue replied and
            refused in words this adapter could not decode: nothing is
            in flight, and any order under this client id has been
            resting since an earlier delivery, so the first lookup is
            already meaningful. Adapters must not set True for a failure
            whose response never arrived, for an error that a proxy or a
            gateway wrote instead of the venue, or for a success without
            a usable order id: that order probably exists.
    """

    def __init__(
        self,
        client_order_id: str,
        instrument: str,
        message: str,
        venue_answered: bool = False,
    ) -> None:
        """Initialize the ambiguous-submit error.

        Args:
            client_order_id: Client order id the submit was sent with.
            instrument: Native instrument symbol of the order.
            message: Human-readable description of the failure.
            venue_answered: True when the venue replied synchronously
                with an unclassifiable refusal; False when no usable
                response came back.
        """
        super().__init__(message)
        self.client_order_id = client_order_id
        self.instrument = instrument
        self.venue_answered = venue_answered


class RestPoolDispatchError(RuntimeError):
    """Scheduling onto the bounded REST pool failed after possible enqueue.

    Raised by ``ExchangeClientBase._dispatch_blocking`` when the
    synchronous scheduling step fails with anything OTHER than the
    pre-submit refusals (closed-pool lifecycle guard, executor-shutdown
    race): ``ThreadPoolExecutor.submit`` enqueues the work item BEFORE
    spawning a worker thread, so a failure like ``can't start new
    thread`` leaves the callable queued and it may still execute once a
    busy worker frees. Submit paths must therefore treat this as an
    ambiguous outcome (wrap in :class:`AmbiguousOrderSubmitError`), never
    as a definitive reject; read-only paths may treat it as an ordinary
    failure because a delayed duplicate read is harmless.
    """


class CircuitBreakerOpenError(RuntimeError):
    """Order submit refused locally because the venue circuit breaker is open.

    Raised BEFORE any request leaves the process, so it is an
    authoritative not-submitted signal — but NOT a venue rejection: the
    executor gives it a distinct disposition (durable
    ``order_breaker_open`` event + command FAILED) instead of the
    ``order_rejected`` path, because a rejected command may legally be
    re-published by the outbox while a breaker-open one must wait for
    the engine to decide anew after its intent is released.
    """


@dataclass(frozen=True, slots=True)
class PrivateReadFailure:
    """What a failed private read may tell about its failure.

    The original error can hold signed headers, so it never leaves the read. These are
    only fixed words, numbers and flags.

    Attributes:
        outage: Why the venue didn't answer, for example ``timeout`` or ``HTTP 503``.
            Empty if it refused the read, or if the cause isn't clear.
        retry_after_s: Seconds that the venue asked to wait, if it named a time.
        vpn_setup_failed: Whether no connection came about, by the rule that lets an
            executor change from its VPN route to the direct one.
        never_sent: The same by the narrower rule for the other private reads.
    """

    outage: str = ""
    retry_after_s: float | None = None
    vpn_setup_failed: bool = False
    never_sent: bool = False


UNEXPLAINED_READ_FAILURE: Final = PrivateReadFailure()
"""A refusal, or a failure of unclear cause. Nobody waits for it or changes the route."""


class PrivateReadError(ValueError):
    """A guarded private read failed.

    Attributes:
        failure: Facts that are safe to log and to show.
    """

    def __init__(
        self, message: str, failure: PrivateReadFailure = UNEXPLAINED_READ_FAILURE
    ) -> None:
        """Keep a fixed text and safe facts instead of the original error.

        Args:
            message: Stable name of the failure.
            failure: What the caller may know about it.
        """
        super().__init__(message)
        self.failure = failure


class VenueUnavailableError(Exception):
    """The venue is away or busy, so the same step can work again soon.

    The start of an executor waits for it. Every other error ends the start, because
    somebody may have to change something first.

    Attributes:
        outage: Short public reason, for example ``timeout`` or ``HTTP 503``.
        retry_after_s: Seconds that the venue asked to wait, if it named a time.
    """

    def __init__(self, message: str, outage: str, retry_after_s: float | None = None) -> None:
        """Name what couldn't be done, and why.

        Args:
            message: Stable name of the step that failed.
            outage: Short public reason.
            retry_after_s: Seconds that the venue asked to wait.
        """
        super().__init__(message)
        self.outage = outage
        self.retry_after_s = retry_after_s
