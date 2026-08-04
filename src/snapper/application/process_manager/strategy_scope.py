"""Shared strategy scope classification and wallet resolution."""

from collections.abc import Iterable
from collections.abc import Mapping
from dataclasses import dataclass
from dataclasses import field
from datetime import UTC
from datetime import datetime
from typing import NotRequired
from typing import Protocol
from typing import TypedDict
from typing import Unpack

from pydantic import ValidationError

from snapper.application.process_manager.process_parameters import StrategyProcessParameters
from snapper.application.process_manager.registry import get_registered_processes
from snapper.core.ids import is_uuid7
from snapper.core.types import ExchangeEnum
from snapper.core.types import ExecutionModeEnum
from snapper.core.types import ProcessRoleEnum
from snapper.core.wallet_resolution import WalletResolutionRepository
from snapper.core.wallet_resolution import resolve_wallet_or_default
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import OperatorRow
from snapper.data.repository_types import UserOperatorMembershipRow

_STRATEGY_PARAMETER_KEYS = frozenset(("inputs", "outputs"))
_REFERENCE_IDENTITY_KINDS = frozenset(("user", "operator", "wallet"))
_STRATEGY_OPERATOR_REQUIRED_DETAIL = (
    "operator_public_id required for live strategy wallet resolution"
)
_LABEL_REFERENCE_PREFIX = "label:"


class StrategyScopeError(ValueError):
    """Raised when a strategy launch cannot be classified or validated safely."""

    def __init__(self, detail: str) -> None:
        """Store a caller-facing diagnostic detail."""
        self.detail = detail
        super().__init__(detail)


class StrategyOperatorScopeError(StrategyScopeError):
    """Raised when a persisted strategy operator is outside caller scope."""


class StrategyGrantScopeError(StrategyScopeError):
    """Raised when the operator has no active wallet grant."""


class StrategyOutputCoverageError(StrategyScopeError):
    """Raised when strategy outputs are not fully grant-covered."""


class StrategyLabelInvalidError(StrategyScopeError):
    """Raised when a ``label:`` scope reference is blank after the prefix."""


class StrategyLabelUnresolvedError(StrategyScopeError):
    """Raised when a ``label:`` scope reference matches no active row."""


class StrategyLabelAmbiguousError(StrategyScopeError):
    """Raised when a ``label:`` scope reference matches multiple active rows."""


class StrategyIdentityScopeError(StrategyScopeError):
    """Raised when a declared identity is outside the strategy's desk scope."""


class StrategyScopeRepository(WalletResolutionRepository, Protocol):
    """Wallet-resolution repository extended with the identity catalogues.

    The strategy scope chokepoint resolves ``label:`` operator references
    against the active operator catalogue, and nested ``label:<username>``
    user references against the active user catalogue (scope-checked via
    operator membership), in addition to the wallet lookups already
    required for wallet autolookup.
    """

    async def list_active_operators(self, as_of: datetime) -> list[OperatorRow]:
        """Return active operator rows at ``as_of``.

        Args:
            as_of: Temporal anchor for the active-operator catalogue.

        Returns:
            Active operator rows in repository-defined deterministic order.
        """
        ...

    async def get_active_user_public_id_by_username(
        self, username: str, as_of: datetime
    ) -> str | None:
        """Return the active user's public id for a username, or None.

        Excludes soft-deactivated (``is_active`` False) users so a disabled
        account never resolves a live scope reference.

        Args:
            username: Exact active username to resolve.
            as_of: Temporal anchor for the active-user catalogue.

        Returns:
            The active, non-deactivated user's public id, or None when no
            such user matches the username.
        """
        ...

    async def get_active_user_public_id(self, public_id: str, as_of: datetime) -> str | None:
        """Return an active non-deactivated user's canonical public id.

        Args:
            public_id: Canonical user public ID to validate.
            as_of: Temporal anchor for the active-user catalogue.

        Returns:
            The matching active user public ID, or None when absent or
            deactivated at ``as_of``.
        """
        ...

    async def get_user_operator_memberships(
        self, user_public_id: str, as_of: datetime
    ) -> list[UserOperatorMembershipRow]:
        """Return active operator memberships for a user at ``as_of``.

        Args:
            user_public_id: User whose memberships to read.
            as_of: Temporal anchor for the active-membership query.

        Returns:
            Active membership rows for the user.
        """
        ...


class _ProcessRoleEvidenceArgs(TypedDict):
    """Keyword evidence accepted by the unified role classifier."""

    raw_role: object
    class_path: object
    raw_parameters: object
    process_name: NotRequired[str | None]
    template: NotRequired[object]
    registry_name: NotRequired[str | None]


@dataclass(frozen=True)
class StrategyProcessClassification:
    """Strategy classification result for persisted process parameters.

    ``reference_identity_params`` carries the strategy's declared nested
    identity references (param name -> kind) resolved by REGISTRY NAME at
    classification time, so the chokepoint can rewrite nested
    ``label:<x>`` references without a class_path lookup (class_path
    points at the shared wrapper, not the strategy class). Empty for
    non-scoped or unresolved processes.
    """

    treat_as_strategy: bool
    parameters: dict[str, object] | None
    row_role: ProcessRoleEnum | None
    registry_role: ProcessRoleEnum | None
    effective_role: ProcessRoleEnum | None = None
    setting_version_id: int | None = None
    reference_identity_params: Mapping[str, str] = field(default_factory=dict)


@dataclass(frozen=True)
class StrategyWalletScope:
    """Resolved strategy wallet scope ready for process launch."""

    treat_as_strategy: bool
    parameters: dict[str, object] | None
    operator_public_id: str
    wallet_public_id: str
    mode: ExecutionModeEnum | None


@dataclass(frozen=True)
class _IdentityReferenceContext:
    """Shared desk and temporal context for declared identity validation."""

    operator_public_id: str
    wallet_resolution_mode: ExecutionModeEnum
    principal_operator_public_ids: list[str] | None
    as_of: datetime


def parse_persisted_process_role(raw_role: object) -> ProcessRoleEnum | None:
    """Parse a persisted role value without accepting unknown roles.

    Args:
        raw_role: Persisted role value from a process configuration.

    Returns:
        Parsed role enum, or None when absent or unknown.
    """
    if isinstance(raw_role, ProcessRoleEnum):
        return raw_role
    if isinstance(raw_role, str) and raw_role:
        try:
            return ProcessRoleEnum(raw_role)
        except ValueError:
            return None
    return None


def resolve_process_role_evidence(
    raw_roles: Iterable[object],
    *,
    default_role: ProcessRoleEnum | None = None,
    invalid_detail: str = "invalid process role evidence",
    ambiguous_detail: str = "ambiguous process role evidence",
) -> ProcessRoleEnum | None:
    """Resolve independent role evidence with fail-closed conflict rules.

    Every populated value must parse as a known process role. A positive
    STRATEGY signal is authoritative over other valid role evidence so a
    stale shared-role cache cannot downgrade a desk-bound target. Conflicting
    non-strategy roles are ambiguous and fail closed.

    Args:
        raw_roles: Independent persisted, registry, run, or live role values.
        default_role: Result when no populated evidence exists.
        invalid_detail: Diagnostic used for malformed populated evidence.
        ambiguous_detail: Diagnostic used for conflicting shared roles.

    Returns:
        The resolved role, or ``default_role`` when all evidence is absent.

    Raises:
        StrategyScopeError: Any populated evidence is malformed or valid
            non-strategy evidence conflicts.
    """
    roles: set[ProcessRoleEnum] = set()
    for raw_role in raw_roles:
        if raw_role is None or raw_role == "":
            continue
        role = parse_persisted_process_role(raw_role)
        if role is None:
            raise StrategyScopeError(invalid_detail)
        roles.add(role)
    if ProcessRoleEnum.STRATEGY in roles:
        return ProcessRoleEnum.STRATEGY
    if len(roles) > 1:
        raise StrategyScopeError(ambiguous_detail)
    return next(iter(roles), default_role)


def has_strategy_parameter_shape(raw_parameters: object) -> bool:
    """Return whether persisted parameters carry strategy I/O fields.

    Args:
        raw_parameters: Persisted process constructor parameters.

    Returns:
        True when the parameters include the strategy I/O signature.
    """
    return isinstance(raw_parameters, dict) and _STRATEGY_PARAMETER_KEYS.issubset(raw_parameters)


def _role_from_registry_matches(
    roles: set[ProcessRoleEnum],
) -> ProcessRoleEnum | None:
    """Resolve registry evidence, preserving the strict strategy signal."""
    return resolve_process_role_evidence(
        roles,
        ambiguous_detail="ambiguous registered process role",
    )


def resolve_role_for_class_path(class_path: str) -> ProcessRoleEnum | None:
    """Look up every registered process entry sharing a class path.

    Args:
        class_path: Fully qualified class path from persisted config.

    Returns:
        Registered process role, or None when no registry entry matches.
    """
    roles = {
        entry.role
        for entry in get_registered_processes().values()
        if entry.class_path == class_path
    }
    return _role_from_registry_matches(roles)


def _validated_registry_name(raw_name: object, field_name: str) -> str | None:
    """Return one optional registry key or reject malformed metadata."""
    if raw_name is None or raw_name == "":
        return None
    if not isinstance(raw_name, str):
        raise StrategyScopeError(f"invalid persisted process {field_name}")
    return raw_name


def _registry_role_for_process(
    *,
    process_name: str | None,
    template: object,
    registry_name: str | None,
    class_path: object,
) -> ProcessRoleEnum | None:
    """Resolve trusted registry role evidence by name, template, and class."""
    registry = get_registered_processes()
    template_name = _validated_registry_name(template, "template")
    class_name = _validated_registry_name(class_path, "class")
    names = {name for name in (process_name, template_name, registry_name) if name}
    roles = {registry[name].role for name in names if name in registry}
    if class_name is not None:
        class_role = resolve_role_for_class_path(class_name)
        if class_role is not None:
            roles.add(class_role)
    return _role_from_registry_matches(roles)


def resolve_effective_process_role(
    **evidence: Unpack[_ProcessRoleEvidenceArgs],
) -> tuple[ProcessRoleEnum, ProcessRoleEnum | None, ProcessRoleEnum | None]:
    """Resolve one authoritative process role from persisted and registry evidence.

    Args:
        evidence: Raw persisted role, class, parameters, and optional registry
            identity fields consumed as one typed evidence bundle.

    Returns:
        Effective role plus the independently parsed row and registry roles.

    Raises:
        StrategyScopeError: Populated evidence is malformed or ambiguous.
    """
    raw_role = evidence["raw_role"]
    row_role = parse_persisted_process_role(raw_role)
    if raw_role is not None and raw_role != "" and row_role is None:
        raise StrategyScopeError("invalid persisted process role")
    registry_role = _registry_role_for_process(
        process_name=evidence.get("process_name"),
        template=evidence.get("template"),
        registry_name=evidence.get("registry_name"),
        class_path=evidence["class_path"],
    )
    effective_role = resolve_process_role_evidence(
        (row_role, registry_role),
        ambiguous_detail="ambiguous persisted process role",
    )
    if effective_role is not None:
        return effective_role, row_role, registry_role
    if has_strategy_parameter_shape(evidence["raw_parameters"]):
        raise StrategyScopeError("unable to classify persisted strategy process")
    return ProcessRoleEnum.CORE, row_role, registry_role


def reference_identity_params_for_registry_name(registry_name: str | None) -> Mapping[str, str]:
    """Return a process's declared nested reference-identity params.

    Resolved by REGISTRY NAME (the ``template or name`` a launch caller
    knows), NOT by class_path: registered strategies share a function-local
    wrapper class_path, so a class_path lookup is ambiguous. Returns an
    empty mapping for an unregistered name or one that declares no
    reference-identity params.

    Args:
        registry_name: Registered process name, or None.

    Returns:
        The declared ``{param_name: kind}`` mapping, or an empty mapping.
    """
    if not registry_name:
        return {}
    entry = get_registered_processes().get(registry_name)
    return dict(entry.reference_identity_params) if entry is not None else {}


def _copy_string_keyed_parameters(raw_parameters: object) -> dict[str, object] | None:
    """Return a string-keyed parameter copy when ``raw_parameters`` is a dict."""
    if not isinstance(raw_parameters, dict):
        return None
    copied: dict[str, object] = {}
    for key, value in raw_parameters.items():
        if not isinstance(key, str):
            raise StrategyScopeError("invalid persisted strategy parameters")
        copied[key] = value
    return copied


def classify_strategy_process(
    *,
    setting_version_id: int | None = None,
    **evidence: Unpack[_ProcessRoleEvidenceArgs],
) -> StrategyProcessClassification:
    """Classify persisted process parameters for strategy scope enforcement.

    A positive strategy signal from either the persisted row role or the
    trusted registry role requires strategy enforcement. A non-strategy
    row role is only a self-claim; strategy-shaped parameters with no
    trusted registry classification fail closed.

    Args:
        setting_version_id: Internal active Setting version used for CAS writes.
        evidence: Raw persisted role, class, parameters, and optional process,
            template, and registry identities. The registry identity attaches
            declared nested reference parameters when strategy-scoped.

    Returns:
        Strategy classification with copied parameters when enforcement applies.

    Raises:
        StrategyScopeError: The shape or role cannot be handled safely.
    """
    effective_role, row_role, registry_role = resolve_effective_process_role(**evidence)
    treat_as_strategy = effective_role is ProcessRoleEnum.STRATEGY
    parameters = _copy_string_keyed_parameters(evidence["raw_parameters"])
    if treat_as_strategy and parameters is None:
        raise StrategyScopeError("invalid persisted strategy parameters")
    return StrategyProcessClassification(
        treat_as_strategy=treat_as_strategy,
        parameters=parameters if treat_as_strategy else None,
        row_role=row_role,
        registry_role=registry_role,
        effective_role=effective_role,
        setting_version_id=setting_version_id,
        reference_identity_params=(
            reference_identity_params_for_registry_name(evidence.get("registry_name"))
            if treat_as_strategy
            else {}
        ),
    )


def strategy_wallet_resolution_mode(parameters: dict[str, object]) -> ExecutionModeEnum:
    """Derive wallet resolution mode from validated strategy parameters.

    Args:
        parameters: Strategy process parameters to validate.

    Returns:
        Paper mode for paper exchange, otherwise live mode.

    Raises:
        StrategyScopeError: Parameters do not validate as strategy params.
    """
    try:
        validated = StrategyProcessParameters.model_validate(parameters)
    except ValidationError as exc:
        raise StrategyScopeError("invalid strategy parameters for wallet resolution") from exc
    return (
        ExecutionModeEnum.PAPER
        if validated.exchange == ExchangeEnum.PAPER
        else ExecutionModeEnum.LIVE
    )


def _empty_strategy_wallet_scope() -> StrategyWalletScope:
    """Return the scope sentinel used for non-strategy processes."""
    return StrategyWalletScope(False, None, "", "", None)


def _string_parameter(parameters: dict[str, object], key: str) -> str:
    """Return a string parameter value or the empty string."""
    value = parameters.get(key, "")
    if isinstance(value, str):
        return value
    return ""


def _raise_missing_strategy_operator() -> None:
    """Raise the canonical missing-operator strategy error."""
    raise StrategyScopeError(_STRATEGY_OPERATOR_REQUIRED_DETAIL)


def _resolve_no_operator_strategy_scope(
    parameters: dict[str, object],
    wallet_public_id: str,
    wallet_resolution_mode: ExecutionModeEnum,
    *,
    allow_admin_lookup_without_operator: bool,
    allow_unscoped_paper: bool,
    require_operator_for_explicit_wallet: bool,
) -> StrategyWalletScope | None:
    """Resolve or reject a strategy scope that has no operator."""
    if wallet_resolution_mode != ExecutionModeEnum.PAPER:
        if wallet_public_id:
            raise StrategyScopeError("wallet_public_id supplied without operator_public_id")
        _raise_missing_strategy_operator()
    if wallet_public_id:
        if require_operator_for_explicit_wallet:
            raise StrategyScopeError("wallet_public_id supplied without operator_public_id")
        return None
    if allow_unscoped_paper:
        return StrategyWalletScope(True, parameters, "", "", wallet_resolution_mode)
    if not allow_admin_lookup_without_operator:
        _raise_missing_strategy_operator()
    return None


def _enforce_operator_membership(
    operator_public_id: str,
    principal_operator_public_ids: list[str] | None,
) -> None:
    """Verify the chosen operator belongs to the caller scope."""
    if principal_operator_public_ids is None:
        return
    if not operator_public_id:
        return
    if operator_public_id in principal_operator_public_ids:
        return
    raise StrategyOperatorScopeError(operator_public_id)


def _wallet_lookup_operator_ids(operator_public_id: str) -> list[str]:
    """Return operator IDs for wallet lookup."""
    if operator_public_id:
        return [operator_public_id]
    return []


async def _resolve_missing_strategy_wallet(
    repository: WalletResolutionRepository,
    parameters: dict[str, object],
    operator_public_id: str,
    wallet_resolution_mode: ExecutionModeEnum,
) -> str:
    """Resolve and store the default wallet for a strategy scope."""
    wallet_public_id = await resolve_wallet_or_default(
        repository,
        explicit_wallet_public_id=None,
        operator_public_ids=_wallet_lookup_operator_ids(operator_public_id),
        is_admin=not operator_public_id,
        mode=wallet_resolution_mode,
    )
    parameters["wallet_public_id"] = wallet_public_id
    return wallet_public_id


def _label_from_reference(value: str) -> str:
    """Return the trimmed label from a ``label:`` reference value.

    Args:
        value: Parameter value already known to carry the label prefix.

    Returns:
        The non-empty label following the prefix.

    Raises:
        StrategyLabelInvalidError: The reference is blank after the prefix.
    """
    label = value.removeprefix(_LABEL_REFERENCE_PREFIX).strip()
    if not label:
        raise StrategyLabelInvalidError(f"blank label reference: {value!r}")
    return label


def _single_label_match(matches: list[str], *, kind: str, label: str) -> str:
    """Return the sole match or fail closed on zero or many.

    Args:
        matches: Candidate public IDs sharing the resolved label.
        kind: Reference kind for diagnostics (``operator`` or ``wallet``).
        label: The label being resolved, for diagnostics.

    Returns:
        The single matching public ID.

    Raises:
        StrategyLabelUnresolvedError: No active row matched the label.
        StrategyLabelAmbiguousError: More than one active row matched.
    """
    if len(matches) == 1:
        return matches[0]
    if not matches:
        raise StrategyLabelUnresolvedError(f"no active {kind} matches label {label!r}")
    raise StrategyLabelAmbiguousError(f"label {label!r} matches {len(matches)} active {kind}s")


async def _resolve_operator_label(
    repository: StrategyScopeRepository,
    value: str,
    principal_operator_public_ids: list[str] | None,
    as_of: datetime,
) -> str:
    """Resolve a ``label:`` operator reference to a canonical public ID.

    The label must match exactly one active operator, scope-qualified to
    the caller's operator memberships when supplied so a reference can
    never resolve outside the caller's authority.

    Args:
        repository: Repository exposing the active operator catalogue.
        value: Parameter value carrying the label prefix.
        principal_operator_public_ids: Caller operator memberships, or
            None for the trusted boot or admin path.
        as_of: Shared temporal anchor for all scope catalogue reads.
        as_of: Temporal anchor for the active-operator catalogue.

    Returns:
        The resolved operator public ID.

    Raises:
        StrategyLabelInvalidError: The reference is blank after the prefix.
        StrategyLabelUnresolvedError: No in-scope operator matched.
        StrategyLabelAmbiguousError: More than one in-scope operator matched.
    """
    label = _label_from_reference(value)
    operators = await repository.list_active_operators(as_of)
    matches = [
        operator["public_id"]
        for operator in operators
        if operator["label"] == label
        and (
            principal_operator_public_ids is None
            or operator["public_id"] in principal_operator_public_ids
        )
    ]
    return _single_label_match(matches, kind="operator", label=label)


async def resolve_strategy_operator_public_id(
    repository: StrategyScopeRepository,
    parameters: Mapping[str, object],
    principal_operator_public_ids: list[str] | None,
    *,
    as_of: datetime | None = None,
) -> str:
    """Resolve and authorize only a strategy's owning desk identifier.

    Lifecycle operations that reduce authority, such as stop and disable,
    must prove ownership without requiring the strategy's wallet grant to
    remain active. This narrower resolver handles concrete and ``label:``
    operator references, enforces concrete caller desk memberships, and leaves
    a legacy unscoped-paper value empty so the calling surface can apply its
    explicit global-only repair policy.

    Args:
        repository: Repository exposing the active operator catalogue.
        parameters: Persisted strategy parameters.
        principal_operator_public_ids: Caller desk memberships, or ``None``
            for a globally scoped principal.
        as_of: Optional temporal anchor for label resolution. Current bus
            time is used when omitted.

    Returns:
        Concrete operator public ID, or the empty string for an unscoped
        legacy strategy.

    Raises:
        StrategyScopeError: The persisted operator field has an invalid type
            or its label cannot be resolved safely.
        StrategyOperatorScopeError: The resolved operator is outside the
            caller's authenticated desk set.
    """
    raw_operator = parameters.get("operator_public_id", "")
    if not isinstance(raw_operator, str):
        raise StrategyScopeError("invalid strategy operator_public_id")
    operator_public_id = raw_operator
    if operator_public_id.startswith(_LABEL_REFERENCE_PREFIX):
        operator_public_id = await _resolve_operator_label(
            repository,
            operator_public_id,
            principal_operator_public_ids,
            as_of if as_of is not None else datetime.now(UTC),
        )
    _enforce_operator_membership(operator_public_id, principal_operator_public_ids)
    return operator_public_id


async def _resolve_wallet_label(
    repository: StrategyScopeRepository,
    value: str,
    operator_public_id: str,
    wallet_resolution_mode: ExecutionModeEnum,
    as_of: datetime,
) -> str:
    """Resolve a ``label:`` wallet reference to a canonical public ID.

    The label must match exactly one active wallet of the resolution mode
    (paper vs live), scoped to the resolved operator's accessible set when
    an operator is pinned or the admin catalogue otherwise. The mode
    filter prevents a live strategy from binding a paper wallet, or the
    reverse, when a label collides across modes.

    Args:
        repository: Repository exposing the wallet catalogues.
        value: Parameter value carrying the label prefix.
        operator_public_id: Resolved operator scope, or empty for admin.
        wallet_resolution_mode: Paper or live wallet selection mode.
        as_of: Temporal anchor for the wallet catalogue.

    Returns:
        The resolved wallet public ID.

    Raises:
        StrategyLabelInvalidError: The reference is blank after the prefix.
        StrategyLabelUnresolvedError: No in-scope wallet of the mode matched.
        StrategyLabelAmbiguousError: More than one in-scope wallet matched.
    """
    label = _label_from_reference(value)
    if operator_public_id:
        wallets = await repository.list_accessible_wallets_for_operators(
            [operator_public_id], as_of
        )
    else:
        wallets = await repository.list_active_wallets(as_of)
    want_paper = wallet_resolution_mode == ExecutionModeEnum.PAPER
    matches = [
        wallet["public_id"]
        for wallet in wallets
        if wallet["label"] == label and wallet["is_paper"] == want_paper
    ]
    return _single_label_match(matches, kind="wallet", label=label)


async def _resolve_scope_reference_labels(
    repository: StrategyScopeRepository,
    parameters: dict[str, object],
    wallet_resolution_mode: ExecutionModeEnum,
    principal_operator_public_ids: list[str] | None,
    as_of: datetime,
) -> None:
    """Rewrite ``label:`` operator and wallet references in place.

    Only ``label:``-prefixed values are touched: empty strings and any
    other value (a canonical public ID or a legacy explicit ID) pass
    through unchanged, preserving the empty-wallet autolookup and
    explicit-ID paths. Resolution is fail-closed — zero or multiple active
    matches raise rather than silently mis-scoping the launch. The
    operator reference resolves first so a wallet reference can then match
    within the resolved operator's accessible set.

    Args:
        repository: Repository exposing operator and wallet catalogues.
        parameters: Mutable strategy parameters rewritten in place.
        wallet_resolution_mode: Paper or live wallet selection mode.
        principal_operator_public_ids: Caller operator memberships, or
            None for the trusted boot or admin path.
        as_of: Shared temporal anchor for all scope catalogue reads.
    """
    operator_value = _string_parameter(parameters, "operator_public_id")
    if operator_value.startswith(_LABEL_REFERENCE_PREFIX):
        parameters["operator_public_id"] = await _resolve_operator_label(
            repository, operator_value, principal_operator_public_ids, as_of
        )
    wallet_value = _string_parameter(parameters, "wallet_public_id")
    if wallet_value.startswith(_LABEL_REFERENCE_PREFIX):
        parameters["wallet_public_id"] = await _resolve_wallet_label(
            repository,
            wallet_value,
            _string_parameter(parameters, "operator_public_id"),
            wallet_resolution_mode,
            as_of,
        )


async def _resolve_user_label(
    repository: StrategyScopeRepository,
    value: str,
    operator_public_id: str,
    as_of: datetime,
) -> str:
    """Resolve a ``label:<username>`` user reference to a canonical public ID.

    The username must match exactly one active user (``users.username`` is
    active-unique) AND that user must hold an active membership on the
    RESOLVED operator, so a nested user reference can never bind a strategy
    to a user outside the operator that owns it. Fail-closed: an unknown
    username or a user with no membership on the operator raises. The caller
    (:func:`_resolve_nested_identity_references`) guarantees a non-empty
    ``operator_public_id`` before dispatch.

    Args:
        repository: Repository exposing the user catalogue and memberships.
        value: Parameter value carrying the label prefix.
        operator_public_id: The resolved operator the user must belong to.
        as_of: Temporal anchor for the active-user and membership reads.

    Returns:
        The resolved user public ID.

    Raises:
        StrategyLabelInvalidError: The reference is blank after the prefix.
        StrategyLabelUnresolvedError: No active user matched the username, or
            the user has no active membership on the resolved operator.
    """
    label = _label_from_reference(value)
    public_id = await repository.get_active_user_public_id_by_username(label, as_of)
    if public_id is None:
        raise StrategyLabelUnresolvedError(f"no active user matches label {label!r}")
    memberships = await repository.get_user_operator_memberships(public_id, as_of)
    if not any(row["operator_public_id"] == operator_public_id for row in memberships):
        raise StrategyLabelUnresolvedError(
            f"user label {label!r} has no active membership on operator {operator_public_id!r}"
        )
    return public_id


async def _validate_direct_user_reference(
    repository: StrategyScopeRepository,
    public_id: str,
    operator_public_id: str,
    as_of: datetime,
) -> None:
    """Require a direct user id to be active and a member of the owning desk."""
    active_public_id = await repository.get_active_user_public_id(public_id, as_of)
    memberships = await repository.get_user_operator_memberships(public_id, as_of)
    if active_public_id is not None and any(
        row["operator_public_id"] == operator_public_id for row in memberships
    ):
        return
    raise StrategyIdentityScopeError("declared user reference is outside strategy scope")


async def _validate_direct_operator_reference(
    repository: StrategyScopeRepository,
    public_id: str,
    operator_public_id: str,
    principal_operator_public_ids: list[str] | None,
    as_of: datetime,
) -> None:
    """Require a direct operator id to equal the active owning desk."""
    operators = await repository.list_active_operators(as_of)
    active_ids = {row["public_id"] for row in operators}
    _enforce_operator_membership(public_id, principal_operator_public_ids)
    if public_id == operator_public_id and public_id in active_ids:
        return
    raise StrategyIdentityScopeError("declared operator reference is outside strategy scope")


async def _validate_direct_wallet_reference(
    repository: StrategyScopeRepository,
    public_id: str,
    operator_public_id: str,
    wallet_resolution_mode: ExecutionModeEnum,
    as_of: datetime,
) -> None:
    """Require a direct wallet id to be accessible and mode-compatible."""
    wallets = await repository.list_accessible_wallets_for_operators([operator_public_id], as_of)
    want_paper = wallet_resolution_mode == ExecutionModeEnum.PAPER
    if any(row["public_id"] == public_id and row["is_paper"] == want_paper for row in wallets):
        return
    raise StrategyIdentityScopeError("declared wallet reference is outside strategy scope")


async def _validate_direct_identity_reference(
    repository: StrategyScopeRepository,
    kind: str,
    public_id: str,
    context: _IdentityReferenceContext,
) -> None:
    """Validate one non-label declared identity against its owning desk."""
    if not is_uuid7(public_id):
        raise StrategyIdentityScopeError(f"declared {kind} reference must be a canonical UUID7")
    if kind == "user":
        await _validate_direct_user_reference(
            repository, public_id, context.operator_public_id, context.as_of
        )
        return
    if kind == "operator":
        await _validate_direct_operator_reference(
            repository,
            public_id,
            context.operator_public_id,
            context.principal_operator_public_ids,
            context.as_of,
        )
        return
    if kind == "wallet":
        await _validate_direct_wallet_reference(
            repository,
            public_id,
            context.operator_public_id,
            context.wallet_resolution_mode,
            context.as_of,
        )
        return
    raise StrategyLabelInvalidError(f"unknown reference kind {kind!r}")


def _declared_identity_reference(
    nested: Mapping[object, object],
    param_name: str,
    kind: str,
) -> str | None:
    """Return one declared identity reference or reject malformed metadata."""
    if kind not in _REFERENCE_IDENTITY_KINDS:
        raise StrategyLabelInvalidError(
            f"unknown reference kind {kind!r} for nested param {param_name!r}"
        )
    raw_value = nested.get(param_name)
    if raw_value is None or raw_value == "":
        return None
    if not isinstance(raw_value, str):
        raise StrategyLabelInvalidError(
            f"invalid declared {kind} reference for nested param {param_name!r}"
        )
    return raw_value


async def _resolve_label_identity_reference(
    repository: StrategyScopeRepository,
    kind: str,
    value: str,
    context: _IdentityReferenceContext,
) -> str:
    """Resolve one label identity and require it to remain in desk scope."""
    if kind == "user":
        return await _resolve_user_label(
            repository,
            value,
            context.operator_public_id,
            context.as_of,
        )
    if kind == "operator":
        resolved = await _resolve_operator_label(
            repository,
            value,
            context.principal_operator_public_ids,
            context.as_of,
        )
        if resolved != context.operator_public_id:
            raise StrategyIdentityScopeError(
                "declared operator reference is outside strategy scope"
            )
        return resolved
    return await _resolve_wallet_label(
        repository,
        value,
        context.operator_public_id,
        context.wallet_resolution_mode,
        context.as_of,
    )


async def _resolve_declared_identity_reference(
    repository: StrategyScopeRepository,
    kind: str,
    value: str,
    context: _IdentityReferenceContext,
) -> str | None:
    """Validate a direct identity or resolve a label to its canonical id."""
    if not context.operator_public_id:
        raise StrategyIdentityScopeError(
            f"cannot scope nested {kind} reference without a resolved operator"
        )
    if not value.startswith(_LABEL_REFERENCE_PREFIX):
        await _validate_direct_identity_reference(repository, kind, value, context)
        return None
    return await _resolve_label_identity_reference(repository, kind, value, context)


async def _resolve_nested_identity_references(
    repository: StrategyScopeRepository,
    parameters: dict[str, object],
    reference_identity_params: Mapping[str, str],
    context: _IdentityReferenceContext,
) -> None:
    """Resolve labels and validate direct IDs in declared nested identities.

    For each declared ``{param_name: kind}`` reference, a
    ``label:``-prefixed value under ``parameters["params"]`` is resolved to
    a canonical public ID; direct IDs are validated against the same desk,
    activity, accessibility, and mode constraints. Runs AFTER the top-level
    operator/wallet resolution so a ``user`` reference resolves against the
    final operator. A nested label reference of ANY kind requires a resolved
    operator to scope it: when the launch has no operator (the unscoped-paper
    early return) any nested ``label:`` fails closed rather than resolving an
    operator/wallet/user reference unscoped. The nested ``params`` sub-dict
    is copied before any rewrite so the caller's (frozen) classification is
    never mutated. Resolution is fail-closed per kind, and an unknown
    declared kind raises.

    Args:
        repository: Repository exposing the identity catalogues.
        parameters: Mutable resolved strategy parameters; nested ``params``
            is replaced with a rewritten copy when a reference resolves.
        reference_identity_params: Declared ``{param_name: kind}`` map.
        context: Resolved operator, wallet mode, caller desk memberships, and
            temporal anchor shared by each nested identity check.

    Raises:
        StrategyLabelInvalidError: A reference is blank after the prefix, or
            declares an unknown kind.
        StrategyLabelUnresolvedError: A reference matched no in-scope row, or
            a nested label is present with no resolved operator to scope it.
        StrategyLabelAmbiguousError: A reference matched multiple rows.
    """
    if not reference_identity_params:
        return
    nested_raw = parameters.get("params")
    if not isinstance(nested_raw, dict):
        return
    nested = dict(nested_raw)
    changed = False
    for param_name, kind in reference_identity_params.items():
        raw_value = _declared_identity_reference(nested, param_name, kind)
        if raw_value is None:
            continue
        resolved = await _resolve_declared_identity_reference(
            repository,
            kind,
            raw_value,
            context,
        )
        if resolved is not None:
            nested[param_name] = resolved
            changed = True
    if changed:
        parameters["params"] = nested


async def resolve_classified_strategy_scope(
    repository: StrategyScopeRepository,
    *,
    classification: StrategyProcessClassification,
    principal_operator_public_ids: list[str] | None,
    allow_admin_lookup_without_operator: bool,
    allow_unscoped_paper: bool,
    require_operator_for_explicit_wallet: bool,
) -> StrategyWalletScope:
    """Resolve wallet scope for an already-classified strategy process.

    Args:
        repository: Repository exposing wallet-resolution lookups.
        classification: Classification from :func:`classify_strategy_process`.
        principal_operator_public_ids: Optional caller operator memberships.
        allow_admin_lookup_without_operator: Use the active wallet catalogue
            when no operator is pinned for non-live strategy launches.
        allow_unscoped_paper: Preserve legacy paper launches with no
            operator and no wallet.
        require_operator_for_explicit_wallet: Reject explicit wallets
            without an operator.

    Returns:
        Resolved wallet scope. Non-strategies return an empty scope.

    Raises:
        StrategyScopeError: Strategy parameters cannot be validated safely.
        StrategyOperatorScopeError: The strategy operator is outside caller scope.
        WalletUnresolvedError: No wallet matched the lookup scope.
        WalletAmbiguousError: More than one wallet matched the lookup scope.
    """
    if not classification.treat_as_strategy or classification.parameters is None:
        return _empty_strategy_wallet_scope()
    as_of = datetime.now(UTC)
    parameters = dict(classification.parameters)
    operator_public_id = _string_parameter(parameters, "operator_public_id")
    wallet_public_id = _string_parameter(parameters, "wallet_public_id")
    wallet_resolution_mode = strategy_wallet_resolution_mode(parameters)
    if operator_public_id.startswith(_LABEL_REFERENCE_PREFIX) or wallet_public_id.startswith(
        _LABEL_REFERENCE_PREFIX
    ):
        await _resolve_scope_reference_labels(
            repository,
            parameters,
            wallet_resolution_mode,
            principal_operator_public_ids,
            as_of,
        )
        operator_public_id = _string_parameter(parameters, "operator_public_id")
        wallet_public_id = _string_parameter(parameters, "wallet_public_id")
    if not operator_public_id:
        scope = _resolve_no_operator_strategy_scope(
            parameters,
            wallet_public_id,
            wallet_resolution_mode,
            allow_admin_lookup_without_operator=allow_admin_lookup_without_operator,
            allow_unscoped_paper=allow_unscoped_paper,
            require_operator_for_explicit_wallet=require_operator_for_explicit_wallet,
        )
        if scope is not None:
            await _resolve_nested_identity_references(
                repository,
                parameters,
                classification.reference_identity_params,
                _IdentityReferenceContext(
                    operator_public_id=operator_public_id,
                    wallet_resolution_mode=wallet_resolution_mode,
                    principal_operator_public_ids=principal_operator_public_ids,
                    as_of=as_of,
                ),
            )
            return scope
    _enforce_operator_membership(operator_public_id, principal_operator_public_ids)
    if not wallet_public_id:
        wallet_public_id = await _resolve_missing_strategy_wallet(
            repository,
            parameters,
            operator_public_id,
            wallet_resolution_mode,
        )
    await _resolve_nested_identity_references(
        repository,
        parameters,
        classification.reference_identity_params,
        _IdentityReferenceContext(
            operator_public_id=operator_public_id,
            wallet_resolution_mode=wallet_resolution_mode,
            principal_operator_public_ids=principal_operator_public_ids,
            as_of=as_of,
        ),
    )
    return StrategyWalletScope(
        True,
        parameters,
        operator_public_id,
        wallet_public_id,
        wallet_resolution_mode,
    )


async def enforce_wallet_grant_exists(
    repository: SQLAlchemyRepository,
    operator_public_id: str,
    wallet_public_id: str,
    as_of: datetime,
) -> None:
    """Verify the operator holds at least one active grant on the wallet.

    Args:
        repository: SQL repository with scope-grant reads.
        operator_public_id: Operator that will launch the strategy.
        wallet_public_id: Resolved wallet that will be passed to the strategy.
        as_of: Temporal anchor for active grant reads.

    Raises:
        StrategyGrantScopeError: The operator has no active grant on the wallet.
    """
    grants = await repository.list_active_scope_grants_for_wallet(
        wallet_public_id=wallet_public_id,
        as_of=as_of,
    )
    matching = [grant for grant in grants if grant["operator_public_id"] == operator_public_id]
    if matching:
        return
    raise StrategyGrantScopeError(
        f"Operator '{operator_public_id}' has no active scope grant on wallet '{wallet_public_id}'"
    )


async def enforce_strategy_outputs_covered(
    repository: SQLAlchemyRepository,
    parameters: dict[str, object],
    operator_public_id: str,
    wallet_public_id: str,
    as_of: datetime,
) -> None:
    """Verify every live strategy output instrument is grant-covered.

    Args:
        repository: SQL repository with instrument and grant coverage reads.
        parameters: Validated strategy parameters after wallet resolution.
        operator_public_id: Operator that will launch the strategy.
        wallet_public_id: Resolved wallet that will be passed to the strategy.
        as_of: Temporal anchor for active grant reads.

    Raises:
        StrategyOutputCoverageError: At least one output is not covered.
    """
    raw_outputs = parameters.get("outputs", [])
    raw_exchange = parameters.get("exchange", "")
    if not isinstance(raw_outputs, list) or not isinstance(raw_exchange, str):
        return
    outputs = [output for output in raw_outputs if isinstance(output, str)]
    if not outputs or not raw_exchange or raw_exchange == ExchangeEnum.PAPER:
        return
    covered = await repository.list_grant_covered_instrument_public_ids(
        operator_public_id=operator_public_id,
        wallet_public_id=wallet_public_id,
        as_of=as_of,
    )
    uncovered = await find_uncovered_outputs(
        repository,
        outputs,
        raw_exchange,
        covered,
        as_of,
    )
    if not uncovered:
        return
    raise StrategyOutputCoverageError(
        f"Operator '{operator_public_id}' has no active grant covering "
        f"instruments {sorted(uncovered)} on wallet '{wallet_public_id}'"
    )


async def find_uncovered_outputs(
    repository: SQLAlchemyRepository,
    outputs: list[str],
    exchange: str,
    covered: set[str],
    as_of: datetime,
) -> list[str]:
    """Return output symbols whose resolved instrument is not grant-covered.

    Args:
        repository: SQL repository with symbol-to-instrument reads.
        outputs: Strategy output native symbols.
        exchange: Exchange used by the strategy.
        covered: Instrument public IDs covered by the active grant set.
        as_of: Temporal anchor for instrument resolution.

    Returns:
        Output symbols not covered by the grant set.
    """
    instrument_public_ids = await repository.get_instrument_public_ids_by_symbols(
        native_symbols=set(outputs),
        exchange=exchange,
        as_of=as_of,
    )
    return [symbol for symbol in outputs if instrument_public_ids.get(symbol) not in covered]


async def enforce_classified_strategy_scope_complete(
    repository: StrategyScopeRepository,
    *,
    classification: StrategyProcessClassification,
    principal_operator_public_ids: list[str] | None,
    allow_admin_lookup_without_operator: bool,
    allow_unscoped_paper: bool,
    require_operator_for_explicit_wallet: bool,
) -> StrategyWalletScope:
    """Resolve and fully enforce scope for an already-classified strategy.

    The complete enforcement sequence is shared by REST start and boot
    autostart: classify upstream, resolve the final wallet, then enforce
    active grant existence and strategy output coverage for SQL repositories.

    Args:
        repository: Repository used for wallet and optional SQL grant reads.
        classification: Strategy classification result.
        principal_operator_public_ids: Optional caller operator memberships.
        allow_admin_lookup_without_operator: Use active wallet catalogue
            when no operator is pinned.
        allow_unscoped_paper: Preserve legacy unscoped paper launches.
        require_operator_for_explicit_wallet: Reject explicit wallets
            without an operator.

    Returns:
        Resolved strategy scope with parameters ready for launch.

    Raises:
        StrategyScopeError: Strategy classification or validation failed.
        StrategyOperatorScopeError: The strategy operator is outside caller scope.
        StrategyGrantScopeError: No active grant exists for the final pair.
        StrategyOutputCoverageError: Live output instruments are not covered.
    """
    scope = await resolve_classified_strategy_scope(
        repository,
        classification=classification,
        principal_operator_public_ids=principal_operator_public_ids,
        allow_admin_lookup_without_operator=allow_admin_lookup_without_operator,
        allow_unscoped_paper=allow_unscoped_paper,
        require_operator_for_explicit_wallet=require_operator_for_explicit_wallet,
    )
    if (
        not scope.treat_as_strategy
        or scope.parameters is None
        or not scope.operator_public_id
        or not scope.wallet_public_id
        or not isinstance(repository, SQLAlchemyRepository)
    ):
        return scope
    as_of = datetime.now(UTC)
    await enforce_wallet_grant_exists(
        repository,
        scope.operator_public_id,
        scope.wallet_public_id,
        as_of,
    )
    await enforce_strategy_outputs_covered(
        repository,
        scope.parameters,
        scope.operator_public_id,
        scope.wallet_public_id,
        as_of,
    )
    return scope


async def resolve_strategy_process_scope(
    repository: StrategyScopeRepository,
    *,
    raw_role: object,
    class_path: object,
    raw_parameters: object,
    principal_operator_public_ids: list[str] | None,
    allow_admin_lookup_without_operator: bool,
    allow_unscoped_paper: bool,
    require_operator_for_explicit_wallet: bool,
) -> StrategyWalletScope:
    """Classify a persisted process and resolve strategy wallet scope.

    Args:
        repository: Repository exposing wallet-resolution lookups.
        raw_role: Persisted row role value.
        class_path: Persisted class path value.
        raw_parameters: Persisted constructor parameters.
        principal_operator_public_ids: Optional caller operator memberships.
        allow_admin_lookup_without_operator: Use active wallet catalogue
            when no operator is pinned.
        allow_unscoped_paper: Preserve legacy paper launches with no
            operator and no wallet.
        require_operator_for_explicit_wallet: Reject explicit wallets
            without an operator.

    Returns:
        Resolved strategy wallet scope, or empty scope for non-strategies.

    Raises:
        StrategyScopeError: Classification or validation failed closed.
        StrategyOperatorScopeError: Operator is outside caller scope.
        WalletUnresolvedError: No wallet matched the lookup scope.
        WalletAmbiguousError: More than one wallet matched the lookup scope.
    """
    classification = classify_strategy_process(
        raw_role=raw_role,
        class_path=class_path,
        raw_parameters=raw_parameters,
    )
    return await resolve_classified_strategy_scope(
        repository,
        classification=classification,
        principal_operator_public_ids=principal_operator_public_ids,
        allow_admin_lookup_without_operator=allow_admin_lookup_without_operator,
        allow_unscoped_paper=allow_unscoped_paper,
        require_operator_for_explicit_wallet=require_operator_for_explicit_wallet,
    )


async def enforce_strategy_process_scope_complete(
    repository: StrategyScopeRepository,
    *,
    raw_role: object,
    class_path: object,
    raw_parameters: object,
    principal_operator_public_ids: list[str] | None,
    allow_admin_lookup_without_operator: bool,
    allow_unscoped_paper: bool,
    require_operator_for_explicit_wallet: bool,
) -> StrategyWalletScope:
    """Classify, resolve, and fully enforce strategy process scope.

    Args:
        repository: Repository used for wallet and optional SQL grant reads.
        raw_role: Persisted or registry role signal.
        class_path: Persisted process class path.
        raw_parameters: Persisted process constructor parameters.
        principal_operator_public_ids: Optional caller operator memberships.
        allow_admin_lookup_without_operator: Use active wallet catalogue
            when no operator is pinned.
        allow_unscoped_paper: Preserve legacy unscoped paper launches.
        require_operator_for_explicit_wallet: Reject explicit wallets
            without an operator.

    Returns:
        Resolved strategy scope, or empty scope for non-strategies.
    """
    classification = classify_strategy_process(
        raw_role=raw_role,
        class_path=class_path,
        raw_parameters=raw_parameters,
    )
    return await enforce_classified_strategy_scope_complete(
        repository,
        classification=classification,
        principal_operator_public_ids=principal_operator_public_ids,
        allow_admin_lookup_without_operator=allow_admin_lookup_without_operator,
        allow_unscoped_paper=allow_unscoped_paper,
        require_operator_for_explicit_wallet=require_operator_for_explicit_wallet,
    )
