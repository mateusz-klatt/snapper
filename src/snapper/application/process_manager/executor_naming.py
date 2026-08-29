"""Executor template + per-wallet instance name classification.

The per-wallet executor system uses two distinct process names:

- **Template**: ``executor_<exchange>`` — a config-only entry that
  carries the operator-tunable ``parameters``/``note``/``mode``/
  ``parameters_schema`` for an exchange. Templates are never directly
  runnable; the spawner expands them into per-wallet instances.
- **Instance**: ``executor_<exchange>_w<wallet_short>`` — the
  runnable per-wallet process. ``wallet_short`` is the last 12
  lowercase hex characters of the wallet UUID7 (the random portion;
  see :mod:`snapper.core.wallet_short`).

These helpers classify a process name and parse instance suffixes so
the API surface can present templates and instances distinctly.
"""

import re
from collections.abc import Mapping

_EXECUTOR_INSTANCE_PATTERN = re.compile(
    r"^executor_(?P<exchange>[a-z_]+?)_w(?P<short>[a-f0-9]{12})$"
)
_EXECUTOR_PREFIX = "executor_"


def is_executor_instance(name: str) -> bool:
    """Return True iff ``name`` matches the per-wallet instance pattern.

    Args:
        name: Process name to classify.

    Returns:
        True when ``name`` is ``executor_<exchange>_w<12-hex>``,
        False otherwise.
    """
    return _EXECUTOR_INSTANCE_PATTERN.match(name) is not None


def is_executor_template(name: str) -> bool:
    """Return True iff ``name`` is a bare executor template name.

    A template is any ``executor_*`` name that is NOT an instance —
    e.g. ``executor_kraken``, ``executor_kraken_futures``.

    Args:
        name: Process name to classify.

    Returns:
        True when ``name`` starts with ``executor_`` and is not a
        per-wallet instance, False otherwise.
    """
    if not name.startswith(_EXECUTOR_PREFIX):
        return False
    return not is_executor_instance(name)


def validate_ordinary_process_executor_identity(
    name: str,
    template_name: str | None,
) -> None:
    """Reject reserved executor identities from ordinary persistence APIs.

    Registry synchronization has a separate private path that may persist bare
    executor templates. Public create callers must never persist an ordinary
    row under a synthetic instance/template name or clone either identity.

    Args:
        name: Proposed configured process name.
        template_name: Proposed source registry identity.

    Raises:
        ValueError: When either identity belongs to the executor namespace.
    """
    identities = (name, template_name)
    if any(
        identity is not None and (is_executor_template(identity) or is_executor_instance(identity))
        for identity in identities
    ):
        raise ValueError(
            "Executor templates and synthetic per-wallet instance identities are reserved"
        )


def uses_executor_template_runtime(
    name: str,
    template_name: object,
    class_path: object,
    registry: Mapping[str, object],
) -> bool:
    """Return whether an ordinary config resolves to an executor runtime.

    Runtime class resolution prefers the registered process name, then its
    source template, and only then the persisted dynamic class path. Mirror
    that order when protecting the executor boundary: an alias backed by the
    same registered class as a bare ``executor_*`` template is just as
    reserved as the template's canonical class path.

    Args:
        name: Configured process name.
        template_name: Optional registered source-template name.
        class_path: Persisted dynamic class path.
        registry: Immutable or live process-registry mapping.

    Returns:
        True when the effective runtime identity matches a registered bare
        executor template, otherwise False.
    """
    executor_entries = tuple(
        entry for registry_name, entry in registry.items() if is_executor_template(registry_name)
    )
    if not executor_entries:
        return False

    selected_entry: object | None = None
    for registry_name in (name, template_name):
        if not isinstance(registry_name, str):
            continue
        selected_entry = registry.get(registry_name)
        if selected_entry is not None:
            break

    if selected_entry is not None:
        selected_class_ref = getattr(selected_entry, "class_ref", None)
        selected_class_path = getattr(selected_entry, "class_path", None)
        return is_executor_runtime_class(selected_class_ref, registry) or any(
            (
                isinstance(selected_class_path, str)
                and selected_class_path == getattr(entry, "class_path", None)
            )
            for entry in executor_entries
        )

    return isinstance(class_path, str) and any(
        class_path == getattr(entry, "class_path", None) for entry in executor_entries
    )


def is_executor_runtime_class(
    candidate: object,
    registry: Mapping[str, object],
) -> bool:
    """Return whether a resolved class is an executor template class/subclass.

    Args:
        candidate: Resolved runtime class candidate.
        registry: Process registry used to identify executor template classes.

    Returns:
        True when the candidate is an executor template class or subclass.
    """
    if not isinstance(candidate, type):
        return False
    for registry_name, entry in registry.items():
        if not is_executor_template(registry_name):
            continue
        executor_class = getattr(entry, "class_ref", None)
        if isinstance(executor_class, type) and issubclass(candidate, executor_class):
            return True
    return False


def parse_executor_instance(name: str) -> tuple[str, str] | None:
    """Parse a per-wallet instance name into ``(exchange, wallet_short)``.

    Args:
        name: Process name to parse.

    Returns:
        ``(exchange, wallet_short)`` tuple when ``name`` matches the
        instance pattern, ``None`` otherwise.
    """
    match = _EXECUTOR_INSTANCE_PATTERN.match(name)
    if match is None:
        return None
    return match.group("exchange"), match.group("short")


def parent_template_for_instance(name: str) -> str | None:
    """Return ``executor_<exchange>`` for a per-wallet instance name.

    Args:
        name: Per-wallet instance name to resolve.

    Returns:
        ``executor_<exchange>`` template name when ``name`` matches the
        instance pattern, ``None`` otherwise. Callers using this for
        response synthesis treat None as "no parent template".
    """
    parsed = parse_executor_instance(name)
    if parsed is None:
        return None
    exchange, _ = parsed
    return f"{_EXECUTOR_PREFIX}{exchange}"
