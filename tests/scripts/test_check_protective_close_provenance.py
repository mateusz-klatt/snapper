"""Tests for the gate that keeps protective-close provenance single-sourced.

``system_protective_close`` is what lets a reduce-only order proceed against
caps that exist to govern OPENING, so it is only worth anything while exactly
one place can set it. The gate counts the setters; these tests care about what
it REFUSES, because a provenance rule nobody enforces is a sentence in a
docstring.

Each refusal here corresponds to a channel that a green build once let through:
an impostor sharing the sanctioned NAME, a positional argument, a ``**``
unpacking, a frozen-dataclass bypass through ``setattr``, and the namespace
bypasses that reach the same storage without going through ``__setattr__`` at
all. They are written as attacks rather than as unit assertions on helpers,
because the helpers were not what was wrong — the shape of the question was.
"""

from collections.abc import Iterator
from pathlib import Path

import pytest

import scripts.check_protective_close_provenance as provenance

_SUBMISSION = '''"""Submission."""

from dataclasses import dataclass


@dataclass(frozen=True)
class TradeCommandSubmission:
    """Only the field ORDER matters to the gate."""

    user_public_id: str
    operator_public_id: str
    wallet_public_id: str
    instrument_public_id: str
    command_type: str
    side: str
    order_type: str
    quantity: int
    price: int
    source_surface: str
    idempotency_key: str
    system_protective_close: bool = False
'''

_SANCTIONED = '''"""Plans."""


class PlanExecutorService:
    """The one sanctioned holder of the provenance claim."""

    def _emit_trade_command(self) -> None:
        """The one sanctioned setter."""
        submit(system_protective_close=True)
'''


def _write(root: Path, relative: str, source: str) -> Path:
    """Write a module under a scan root, creating parents.

    Args:
        root: Directory the relative path is resolved against.
        relative: POSIX-style path below ``root``.
        source: File contents.

    Returns:
        The written path.
    """
    path = root / relative
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(source, encoding="utf-8")
    return path


@pytest.fixture
def project(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[Path]:
    """Build a synthetic scan root holding only the sanctioned setter.

    Yields:
        The ``src/snapper`` root the gate scans.
    """
    root = tmp_path / "src" / "snapper"
    _write(root, "application/trade/submission.py", _SUBMISSION)
    _write(root, "application/plans/service.py", _SANCTIONED)
    monkeypatch.chdir(tmp_path)
    yield root


def test_a_single_sanctioned_setter_is_clean(project: Path) -> None:
    """The positive control.

    Given: only the sanctioned method sets the field,
    When: the gate runs,
    Then: it exits zero.
    """
    assert provenance.main() == 0


def test_a_second_setter_anywhere_is_refused(project: Path) -> None:
    """One more source of provenance is one too many.

    Given: a second module that also sets the field,
    When: the gate runs,
    Then: it exits non-zero.
    """
    _write(
        project,
        "rogue.py",
        '"""Rogue."""\n\n\ndef build() -> None:\n'
        '    """Build."""\n'
        "    submit(system_protective_close=True)\n",
    )
    assert provenance.main() == 1


def test_an_impostor_sharing_the_sanctioned_name_is_refused(project: Path) -> None:
    """A NAME is not an identity, and this is the case that proved it.

    Given: the real setter is deleted and a second class in the SAME module
        defines a method with the SAME sanctioned name that sets the field,
    When: the gate runs,
    Then: it exits non-zero — even though the setter COUNT is still one and
        the bare function name still matches.
    """
    _write(
        project,
        "application/plans/service.py",
        '"""Plans."""\n\n\n'
        "class PlanExecutorService:\n"
        '    """The sanctioned holder, no longer setting anything."""\n\n'
        "    def _emit_trade_command(self) -> None:\n"
        '        """Emit."""\n'
        "        submit()\n\n\n"
        "class _Impostor:\n"
        '    """Borrows the sanctioned name from another class."""\n\n'
        "    def _emit_trade_command(self) -> None:\n"
        '        """Emit."""\n'
        "        submit(system_protective_close=True)\n",
    )
    assert provenance.main() == 1


def test_a_positional_twelfth_argument_is_refused(project: Path) -> None:
    """The dataclass is not kw_only, so position reaches the field.

    Given: a module constructing the submission with twelve positional
        arguments and no keyword anywhere,
    When: the gate runs,
    Then: it exits non-zero.
    """
    _write(
        project,
        "rogue.py",
        '"""Rogue."""\n\n\ndef build() -> None:\n'
        '    """Build."""\n'
        '    TradeCommandSubmission("u", "o", "w", "i", "c", "s", "t", 1, 2, "rest", "k", True)\n',
    )
    assert provenance.main() == 1


def test_positional_arguments_short_of_the_field_are_clean(project: Path) -> None:
    """The index is a boundary, so both sides of it are measured.

    Given: a construction with exactly eleven positional arguments, one short
        of the field,
    When: the gate runs,
    Then: it exits zero.
    """
    _write(
        project,
        "rogue.py",
        '"""Rogue."""\n\n\ndef build() -> None:\n'
        '    """Build."""\n'
        '    TradeCommandSubmission("u", "o", "w", "i", "c", "s", "t", 1, 2, "rest", "k")\n',
    )
    assert provenance.main() == 0


def test_an_unpacking_into_the_constructor_is_refused(project: Path) -> None:
    """A mapping hides the field NAME, so absence cannot be shown.

    Given: a module constructing the submission from ``**payload``,
    When: the gate runs,
    Then: it exits non-zero.
    """
    _write(
        project,
        "rogue.py",
        '"""Rogue."""\n\n\ndef build(payload: dict[str, object]) -> None:\n'
        '    """Build."""\n'
        "    TradeCommandSubmission(**payload)\n",
    )
    assert provenance.main() == 1


def test_an_unpacking_inside_the_sanctioned_scope_is_still_refused(project: Path) -> None:
    """Scope excuses a keyword; it must not excuse an unpacking.

    Given: the sanctioned method itself supplies the field through
        ``**_claim(...)`` rather than by name,
    When: the gate runs,
    Then: it exits non-zero — otherwise the decision moves to a helper the
        gate never reads while the count stays at one.
    """
    _write(
        project,
        "application/plans/service.py",
        '"""Plans."""\n\n\n'
        "def _claim() -> dict[str, bool]:\n"
        '    """Compute the claim out of sight."""\n'
        '    return {"system_protective_close": True}\n\n\n'
        "class PlanExecutorService:\n"
        '    """The sanctioned holder."""\n\n'
        "    def _emit_trade_command(self) -> None:\n"
        '        """Emit."""\n'
        "        TradeCommandSubmission(**_claim())\n",
    )
    assert provenance.main() == 1


def test_an_unpacking_into_dataclasses_replace_is_refused(project: Path) -> None:
    """``replace`` rebuilds the same dataclass and takes the same mapping.

    Given: a module that names the submission type and calls
        ``dataclasses.replace(sub, **payload)`` on it,
    When: the gate runs,
    Then: it exits non-zero.
    """
    _write(
        project,
        "rogue.py",
        '"""Rogue."""\n\nimport dataclasses\n\n'
        "from snapper.application.trade.submission import TradeCommandSubmission\n\n\n"
        "def build(sub: TradeCommandSubmission, payload: dict[str, object]) -> object:\n"
        '    """Build."""\n'
        "    return dataclasses.replace(sub, **payload)\n",
    )
    assert provenance.main() == 1


def test_a_replace_unpacking_that_never_names_the_type_is_refused(project: Path) -> None:
    """A ``replace(**payload)`` is opaque whether or not the type is named.

    Given: a module calling ``replace(sub, **payload)`` without ever naming
        the submission dataclass,
    When: the gate runs,
    Then: it exits non-zero.

    This test asserted the opposite one revision ago, and said so plainly: the
    call was "not reached" because the gate skipped any file mentioning
    neither the field nor the dataclass. That filter is gone, because the one
    channel it could never see is the one designed to name nothing. With the
    filter gone this call is reachable, and reachable it is a violation for
    the same reason an in-scope ``**`` unpacking is: the gate cannot read what
    the mapping carries, so it cannot claim the field has one setter. A census
    of all four first-party roots finds zero such calls, so the stricter
    reading costs nothing that exists — and if one appears later, the gate
    complaining is the outcome to prefer.
    """
    _write(
        project,
        "rogue.py",
        '"""Rogue."""\n\nimport dataclasses\n\n\n'
        "def build(sub: object, payload: dict[str, object]) -> object:\n"
        '    """Build."""\n'
        "    return dataclasses.replace(sub, **payload)\n",
    )
    assert provenance.main() == 1


def test_a_setattr_form_naming_the_field_is_refused(project: Path) -> None:
    """``frozen=True`` is not a boundary against ``object.__setattr__``.

    Given: a module setting the field by name through ``object.__setattr__``,
    When: the gate runs,
    Then: it exits non-zero.
    """
    _write(
        project,
        "rogue.py",
        '"""Rogue."""\n\n\ndef promote(sub: object) -> None:\n'
        '    """Promote."""\n'
        '    object.__setattr__(sub, "system_protective_close", True)\n',
    )
    assert provenance.main() == 1


def test_a_setattr_naming_another_field_is_clean(project: Path) -> None:
    """The setattr check keys on the field name, not on the call shape.

    Given: a setattr form naming a different attribute,
    When: the gate runs,
    Then: it exits zero.
    """
    _write(
        project,
        "rogue.py",
        '"""Rogue."""\n\n\ndef promote(sub: object) -> None:\n'
        '    """Promote."""\n'
        '    object.__setattr__(sub, "reduce_only", True)\n',
    )
    assert provenance.main() == 0


def test_the_attribute_assignment_form_is_also_counted(project: Path) -> None:
    """A plain attribute assignment is a setter too.

    Given: a module assigning the field as an attribute,
    When: the gate runs,
    Then: it exits non-zero.
    """
    _write(
        project,
        "rogue.py",
        '"""Rogue."""\n\n\ndef build(sub: object) -> None:\n'
        '    """Build."""\n'
        "    sub.system_protective_close = True\n",
    )
    assert provenance.main() == 1


def test_a_vars_subscript_naming_the_field_is_refused(project: Path) -> None:
    """``vars(sub)[FIELD] = True`` writes the field without ``__setattr__``.

    Given: a module writing the field through ``vars()`` on the instance,
    When: the gate runs,
    Then: it exits non-zero.

    This is the channel that survived the first fix. The gate read keyword
    arguments, attribute assignments, ``setattr`` forms and ``**`` unpackings —
    every spelling that goes through the attribute protocol — while
    ``vars(sub)`` hands back the instance ``__dict__`` and writes straight into
    it, which a frozen dataclass does not defend. A reviewer supplied it as a
    working bypass against a green gate.
    """
    _write(
        project,
        "rogue.py",
        '"""Rogue."""\n\n\ndef build(sub: object) -> None:\n'
        '    """Build."""\n'
        '    vars(sub)["system_protective_close"] = True\n',
    )
    assert provenance.main() == 1


def test_a_dunder_dict_subscript_naming_the_field_is_refused(project: Path) -> None:
    """``sub.__dict__[FIELD]`` is the same bypass spelled differently.

    Given: a module writing the field through the instance ``__dict__``,
    When: the gate runs,
    Then: it exits non-zero.

    Closing only the ``vars`` spelling would be closing a synonym, not a
    channel.
    """
    _write(
        project,
        "rogue.py",
        '"""Rogue."""\n\n\ndef build(sub: object) -> None:\n'
        '    """Build."""\n'
        '    sub.__dict__["system_protective_close"] = True\n',
    )
    assert provenance.main() == 1


def test_a_namespace_write_inside_the_sanctioned_scope_is_still_refused(project: Path) -> None:
    """Scope excuses a keyword; it must not excuse a namespace write.

    Given: the sanctioned method itself writes the field through ``vars()``,
    When: the gate runs,
    Then: it exits non-zero.

    The sanctioned channel is the constructor keyword, which a reviewer
    reading that one line can see. A namespace write in the same method is
    invisible to that reading, so the scope that excuses the keyword must not
    extend to it — the same reasoning that already makes an in-scope ``**``
    unpacking a violation.
    """
    _write(
        project,
        "application/plans/service.py",
        '"""Plans."""\n\n\nclass PlanExecutorService:\n'
        '    """The sanctioned holder."""\n\n'
        "    def _emit_trade_command(self, sub: object) -> None:\n"
        '        """Emit."""\n'
        '        vars(sub)["system_protective_close"] = True\n',
    )
    assert provenance.main() == 1


def test_a_computed_key_into_a_namespace_is_refused(project: Path) -> None:
    """A computed key hides the field name, so no scope may excuse it.

    Given: a module writing an instance namespace under a variable key,
    When: the gate runs,
    Then: it exits non-zero.

    Reported for the same reason a ``**`` unpacking is: the gate cannot read
    what name is written, so it cannot claim the field has one setter. The ban
    is narrow on purpose — it applies to ``vars(x)`` and ``x.__dict__``, not to
    ordinary dictionaries — and a census across all four first-party roots
    found zero existing uses of either shape before it was added.
    """
    _write(
        project,
        "rogue.py",
        '"""Rogue."""\n\n\ndef build(sub: object, key: str) -> None:\n'
        '    """Build."""\n'
        "    vars(sub)[key] = True\n",
    )
    assert provenance.main() == 1


def test_a_computed_key_into_an_ordinary_mapping_is_clean(project: Path) -> None:
    """The namespace ban must not become a ban on dictionaries.

    Given: a module writing an ordinary dict under a variable key,
    When: the gate runs,
    Then: it exits zero.

    Without this the previous test would pass for a gate that flagged every
    computed subscript in the codebase, which would be a different rule and an
    unusable one.
    """
    _write(
        project,
        "rogue.py",
        '"""Rogue."""\n\n\ndef build(payload: dict[str, bool], key: str) -> None:\n'
        '    """Build."""\n'
        "    payload[key] = True\n",
    )
    assert provenance.main() == 0


def test_an_annotated_assignment_of_the_field_is_refused(project: Path) -> None:
    """An annotation on the target does not make it a different statement.

    Given: a module assigning the field with an inline annotation,
    When: the gate runs,
    Then: it exits non-zero.
    """
    _write(
        project,
        "rogue.py",
        '"""Rogue."""\n\n\ndef build(sub: object) -> None:\n'
        '    """Build."""\n'
        "    sub.system_protective_close: bool = True\n",
    )
    assert provenance.main() == 1


def test_an_augmented_assignment_of_the_field_is_refused(project: Path) -> None:
    """``|=`` on the field is still a write of the field.

    Given: a module augmenting the field in place,
    When: the gate runs,
    Then: it exits non-zero.

    Reading only ``Assign`` and leaving ``AugAssign`` out would invite the one
    the gate does not read.
    """
    _write(
        project,
        "rogue.py",
        '"""Rogue."""\n\n\ndef build(sub: object) -> None:\n'
        '    """Build."""\n'
        "    sub.system_protective_close |= True\n",
    )
    assert provenance.main() == 1


def test_a_subscript_that_names_another_field_is_clean(project: Path) -> None:
    """Only the guarded field's name matters.

    Given: a module writing a differently-named key,
    When: the gate runs,
    Then: it exits zero.
    """
    _write(
        project,
        "rogue.py",
        '"""Rogue."""\n\n\ndef build(sub: object) -> None:\n'
        '    """Build."""\n'
        '    sub.__dict__["reduce_only"] = True\n',
    )
    assert provenance.main() == 0


def test_a_vars_update_is_refused(project: Path) -> None:
    """``vars(sub).update(...)`` is the namespace bypass with a mapping.

    Given: a module bulk-updating the instance namespace,
    When: the gate runs,
    Then: it exits non-zero.

    Same storage as the subscript form and the same opacity as a ``**``
    unpacking: the gate cannot read what the mapping carries. Closing only
    ``vars(sub)[key] = ...`` would have closed one spelling of one channel.
    """
    _write(
        project,
        "rogue.py",
        '"""Rogue."""\n\n\ndef build(sub: object, payload: dict[str, bool]) -> None:\n'
        '    """Build."""\n'
        "    vars(sub).update(payload)\n",
    )
    assert provenance.main() == 1


def test_a_dunder_dict_update_is_refused(project: Path) -> None:
    """``sub.__dict__.update(...)`` is the same call on the same storage.

    Given: a module bulk-updating through the instance ``__dict__``,
    When: the gate runs,
    Then: it exits non-zero.
    """
    _write(
        project,
        "rogue.py",
        '"""Rogue."""\n\n\ndef build(sub: object, payload: dict[str, bool]) -> None:\n'
        '    """Build."""\n'
        "    sub.__dict__.update(payload)\n",
    )
    assert provenance.main() == 1


def test_an_ordinary_mapping_update_is_clean(project: Path) -> None:
    """The ``update`` ban must not become a ban on dictionaries.

    Given: a module calling ``update`` on a plain dict,
    When: the gate runs,
    Then: it exits zero.
    """
    _write(
        project,
        "rogue.py",
        '"""Rogue."""\n\n\ndef build(target: dict[str, bool], payload: dict[str, bool]) -> None:\n'
        '    """Build."""\n'
        "    target.update(payload)\n",
    )
    assert provenance.main() == 0


def test_a_plain_dict_key_named_like_the_field_is_clean(project: Path) -> None:
    """Writing a dictionary is not writing the dataclass.

    Given: a module assigning the field's name as a key of an ordinary dict,
    When: the gate runs,
    Then: it exits zero.

    An earlier revision refused this, and a reviewer was right to call it a
    false positive: ``payload["system_protective_close"] = False`` sets no
    instance attribute. The hazard in that shape arrives when the mapping
    reaches the constructor, and ``**`` unpacking into the submission type or
    into ``replace`` is already an unconditional violation — so the gate loses
    nothing by declining to guess about plain mappings, and keeps the
    credibility it would spend refusing correct code.
    """
    _write(
        project,
        "rogue.py",
        '"""Rogue."""\n\n\ndef build(payload: dict[str, bool]) -> None:\n'
        '    """Build."""\n'
        '    payload["system_protective_close"] = False\n',
    )
    assert provenance.main() == 0


def test_a_wholesale_namespace_assignment_is_refused(project: Path) -> None:
    """``sub.__dict__ |= {...}`` replaces the storage without a subscript.

    Given: a module merging a mapping into the instance namespace in place,
    When: the gate runs,
    Then: it exits non-zero.

    Neither a subscript nor an ``update`` call, so both earlier rules missed
    it. A reviewer named it while agreeing the alias family stays out of
    scope, which is the distinction that matters: this one needs no binding
    followed, only the target read.
    """
    _write(
        project,
        "rogue.py",
        '"""Rogue."""\n\n\ndef build(sub: object) -> None:\n'
        '    """Build."""\n'
        '    sub.__dict__ |= {"system_protective_close": True}\n',
    )
    assert provenance.main() == 1


def test_a_getattr_spelling_of_the_namespace_is_refused(project: Path) -> None:
    """``getattr(sub, "__dict__")`` names the attribute in a readable constant.

    Given: a module reaching the instance namespace through ``getattr``,
    When: the gate runs,
    Then: it exits non-zero.

    Included where the alias family is not, and the line between them is
    whether the gate must follow a BINDING. ``getattr(sub, "__dict__")`` is an
    expression naming its target in a constant; ``d = vars(sub)`` is a name
    whose meaning lives in an earlier statement.
    """
    _write(
        project,
        "rogue.py",
        '"""Rogue."""\n\n\ndef build(sub: object) -> None:\n'
        '    """Build."""\n'
        '    getattr(sub, "__dict__")["system_protective_close"] = True\n',
    )
    assert provenance.main() == 1


def test_a_getattr_of_another_attribute_is_clean(project: Path) -> None:
    """Only the namespace attribute counts, not every ``getattr``.

    Given: a module subscripting ``getattr(sub, "params")``,
    When: the gate runs,
    Then: it exits zero.
    """
    _write(
        project,
        "rogue.py",
        '"""Rogue."""\n\n\ndef build(sub: object, key: str) -> None:\n'
        '    """Build."""\n'
        '    getattr(sub, "params")[key] = True\n',
    )
    assert provenance.main() == 0


def test_an_aliased_namespace_binding_is_a_documented_gap(project: Path) -> None:
    """The alias family is out of scope, and that is recorded as a fact.

    Given: a module binding ``vars(sub)`` to a name and writing through it,
    When: the gate runs,
    Then: it exits zero.

    This test asserts a LIMIT, not a guarantee, and it exists so the limit
    cannot drift into being believed as coverage. Following the binding needs
    alias tracking, which is the boundary where a source gate stops answering
    honestly — the module docstring names this shape and three siblings. What
    carries the guarantee past this line is the runtime truth table over the
    real setter, which no alias can reach around. If this test ever starts
    failing because someone taught the scanner to follow bindings, delete it
    and say so; do not weaken the truth table on the strength of it.
    """
    _write(
        project,
        "rogue.py",
        '"""Rogue."""\n\n\ndef build(sub: object) -> None:\n'
        '    """Build."""\n'
        "    namespace = vars(sub)\n"
        '    namespace["system_protective_close"] = True\n',
    )
    assert provenance.main() == 0


def test_a_setattr_with_a_computed_name_is_a_documented_gap(project: Path) -> None:
    """A genuine ``setattr`` hiding only the NAME is out of scope, and priced.

    Given: a module calling the real ``setattr`` with a computed field name,
    When: the gate runs,
    Then: it exits zero.

    Like the alias case, this pins a LIMIT rather than a guarantee. Unlike the
    alias case, nothing here needs a binding followed: the callable is the
    genuine builtin and the whole expression is local, so the shape looks as if
    it belongs on the closed side of the boundary. What keeps it out is the
    price. A census of the four first-party roots found 17 ``setattr`` forms
    naming a constant and 12 naming a computed value — ``setattr(new_row, key,
    value)`` in the repository, four in the backtest strategy, and seven more —
    so a blanket ban would refuse twelve correct call sites. Separating them
    would require knowing that the target IS a ``TradeCommandSubmission``, which
    is type inference, not parsing.

    A reviewer found this shape by running the scanner over fourteen candidate
    bypasses rather than by reading it, started writing the recommendation to
    close it, measured the twelve, and withdrew. The recommendation that
    survived was to document it — because a limits list a reader can trust as
    complete is worth more than one more rule.
    """
    _write(
        project,
        "rogue.py",
        '"""Rogue."""\n\n\ndef build(sub: object) -> None:\n'
        '    """Build."""\n'
        '    setattr(sub, "system_" + "protective_close", True)\n',
    )
    assert provenance.main() == 0


def test_the_sanctioned_module_but_the_wrong_method_is_refused(project: Path) -> None:
    """The sanctioned module is not a licence for the whole file.

    Given: a second method of the sanctioned class also sets the field,
    When: the gate runs,
    Then: it exits non-zero.
    """
    _write(
        project,
        "application/plans/service.py",
        _SANCTIONED + "\n"
        "    def _other(self) -> None:\n"
        '        """Another method of the sanctioned class."""\n'
        "        submit(system_protective_close=True)\n",
    )
    assert provenance.main() == 1


def test_a_nested_function_does_not_borrow_the_enclosing_scope(project: Path) -> None:
    """The qualified path keeps a nested definition distinguishable.

    Given: the setter sits in a function nested inside the sanctioned method,
    When: the gate runs,
    Then: it exits non-zero.
    """
    _write(
        project,
        "application/plans/service.py",
        '"""Plans."""\n\n\n'
        "class PlanExecutorService:\n"
        '    """The sanctioned holder."""\n\n'
        "    def _emit_trade_command(self) -> None:\n"
        '        """Emit."""\n\n'
        "        def _inner() -> None:\n"
        '            """Nested."""\n'
        "            submit(system_protective_close=True)\n\n"
        "        _inner()\n",
    )
    assert provenance.main() == 1


def test_a_module_level_setter_is_reported_as_module(project: Path) -> None:
    """A setter outside any definition still has to be named.

    Given: a module-level setter,
    When: the gate runs,
    Then: it exits non-zero and the report names ``<module>``.
    """
    _write(
        project,
        "rogue.py",
        '"""Rogue."""\n\nsubmit(system_protective_close=True)\n',
    )
    assert provenance.main() == 1


def test_no_setter_at_all_is_refused(project: Path) -> None:
    """Zero is as wrong as two: the sanctioned path must still exist.

    Given: nothing sets the field anywhere,
    When: the gate runs,
    Then: it exits non-zero.
    """
    _write(
        project,
        "application/plans/service.py",
        '"""Plans."""\n\n\n'
        "class PlanExecutorService:\n"
        '    """The sanctioned holder, setting nothing."""\n\n'
        "    def _emit_trade_command(self) -> None:\n"
        '        """Emit."""\n'
        "        submit()\n",
    )
    assert provenance.main() == 1


def test_a_missing_sanctioned_definition_is_refused(project: Path) -> None:
    """The sanctioned method must be a method of the sanctioned class.

    Given: the setter moves to a module-level function of the sanctioned name,
        so the qualified scope no longer exists as a method,
    When: the gate runs,
    Then: it exits non-zero.
    """
    _write(
        project,
        "application/plans/service.py",
        '"""Plans."""\n\n\n'
        "def _emit_trade_command() -> None:\n"
        '    """Not a method of the sanctioned class."""\n'
        "    submit(system_protective_close=True)\n",
    )
    assert provenance.main() == 1


def test_a_missing_submission_dataclass_is_refused(project: Path) -> None:
    """Without the field's position the positional channel is unguarded.

    Given: the submission module is gone, so the field index cannot be read,
    When: the gate runs,
    Then: it exits non-zero rather than scanning with the check disabled.
    """
    (project / "application" / "trade" / "submission.py").unlink()
    assert provenance.main() == 1


def test_a_renamed_field_in_the_dataclass_is_refused(project: Path) -> None:
    """The index is read from the dataclass, so it cannot go stale silently.

    Given: the dataclass no longer declares the field,
    When: the gate runs,
    Then: it exits non-zero.
    """
    _write(
        project,
        "application/trade/submission.py",
        _SUBMISSION.replace("    system_protective_close: bool = False\n", ""),
    )
    assert provenance.main() == 1


def test_other_first_party_roots_are_scanned(
    project: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """``src/snapper`` was never the whole of the first-party code.

    Given: a setter in ``proprietary/src`` rather than under ``src/snapper``,
    When: the gate runs,
    Then: it exits non-zero.
    """
    _write(
        tmp_path / "proprietary" / "src",
        "rogue.py",
        '"""Rogue."""\n\n\ndef build() -> None:\n'
        '    """Build."""\n'
        "    submit(system_protective_close=True)\n",
    )
    assert provenance.main() == 1


def test_absent_roots_are_skipped_rather_than_failing(project: Path) -> None:
    """A checkout without the proprietary submodule still scans what it has.

    Given: only ``src/snapper`` exists among the declared roots,
    When: the gate runs,
    Then: it exits zero.
    """
    assert provenance.main() == 0


def test_files_not_mentioning_the_field_are_skipped(project: Path) -> None:
    """The cheap text filter must not change the verdict.

    Given: a module mentioning neither the field nor the dataclass,
    When: the gate runs,
    Then: it exits zero.
    """
    _write(project, "quiet.py", '"""Quiet."""\n\nVALUE = 1\n')
    assert provenance.main() == 0


def test_generated_and_cached_trees_are_out_of_scope(project: Path) -> None:
    """Migrations and caches are not hand-written provenance.

    Given: setters under ``migrations`` and ``__pycache__``,
    When: the gate runs,
    Then: it exits zero.
    """
    body = (
        '"""Generated."""\n\n\ndef build() -> None:\n'
        '    """Build."""\n'
        "    submit(system_protective_close=True)\n"
    )
    _write(project, "data/migrations/versions/0001_x.py", body)
    _write(project, "__pycache__/x.py", body)
    assert provenance.main() == 0


def test_the_report_names_the_place_the_scope_and_the_count(
    project: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """A refusal has to be actionable without re-running anything.

    Given: a second setter in another module,
    When: the gate runs,
    Then: the report carries the path, the enclosing scope and the count.
    """
    _write(
        project,
        "rogue.py",
        '"""Rogue."""\n\n\ndef build() -> None:\n'
        '    """Build."""\n'
        "    submit(system_protective_close=True)\n",
    )
    assert provenance.main() == 1
    printed = capsys.readouterr().out
    assert "rogue.py" in printed
    assert "build()" in printed
    assert "found 2" in printed
    assert "PlanExecutorService._emit_trade_command()" in printed


def test_a_missing_sanctioned_module_is_refused(project: Path) -> None:
    """The gate cannot vouch for a file that is not there.

    Given: the sanctioned module does not exist,
    When: the gate runs,
    Then: it exits non-zero rather than treating the absence as clean.
    """
    (project / "application" / "plans" / "service.py").unlink()
    assert provenance.main() == 1


def test_a_sanctioned_class_without_the_method_is_refused(project: Path) -> None:
    """A class of the right name is not the same as the method.

    Given: the sanctioned class exists but holds only an unrelated method and
        a class attribute, while the setter moved to another class,
    When: the gate runs,
    Then: it exits non-zero.
    """
    _write(
        project,
        "application/plans/service.py",
        '"""Plans."""\n\n\n'
        "class PlanExecutorService:\n"
        '    """Right name, wrong contents."""\n\n'
        "    marker = 1\n\n"
        "    def _other(self) -> None:\n"
        '        """Not the sanctioned method."""\n'
        "        submit()\n\n\n"
        "class Elsewhere:\n"
        '    """Holds the setter."""\n\n'
        "    def _emit_trade_command(self) -> None:\n"
        '        """Emit."""\n'
        "        submit(system_protective_close=True)\n",
    )
    assert provenance.main() == 1


def test_an_unrelated_attribute_assignment_is_ignored(project: Path) -> None:
    """Only assignments to THIS field are setters.

    Given: a module assigning a different attribute,
    When: the gate runs,
    Then: it exits zero.
    """
    _write(
        project,
        "rogue.py",
        '"""Rogue."""\n\n\ndef build(sub: object) -> None:\n'
        '    """Build."""\n'
        "    sub.reduce_only = True\n"
        "    sub.system_protective_close_note = 1\n",
    )
    assert provenance.main() == 0


def test_an_annotation_that_is_not_a_plain_name_is_skipped(project: Path) -> None:
    """Field position counts declared fields, not every annotation.

    Given: the dataclass body carries an annotated ATTRIBUTE target before the
        field, which is not a dataclass field at all,
    When: the gate runs,
    Then: the field's index is still read correctly and the gate exits zero.
    """
    _write(
        project,
        "application/trade/submission.py",
        _SUBMISSION.replace(
            "    user_public_id: str\n",
            "    marker.value: int = 0\n    user_public_id: str\n",
        ),
    )
    assert provenance.main() == 0
