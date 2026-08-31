"""Tests for the gate that keeps protective-close provenance single-sourced.

``system_protective_close`` is what lets a reduce-only order proceed for a
principal with no caps row, so it is only worth anything while exactly one
function can set it. The gate counts the setters; these tests care about what it
REFUSES, because a provenance rule nobody enforces is a sentence in a docstring.
"""

from collections.abc import Iterator
from pathlib import Path

import pytest

import scripts.check_protective_close_provenance as provenance

_SANCTIONED = '''"""Plans."""


def _emit_trade_command() -> None:
    """The one sanctioned setter."""
    submit(system_protective_close=True)
'''


@pytest.fixture
def project(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[Path]:
    """Build a synthetic scan root holding only the sanctioned setter.

    Yields:
        The ``src/snapper`` root the gate scans.
    """
    root = tmp_path / "src" / "snapper"
    plans = root / "application" / "plans"
    plans.mkdir(parents=True)
    (plans / "service.py").write_text(_SANCTIONED, encoding="utf-8")
    monkeypatch.chdir(tmp_path)
    yield root


def test_a_single_sanctioned_setter_is_clean(project: Path) -> None:
    """The positive control.

    Given: only the sanctioned function sets the field,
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
    (project / "rogue.py").write_text(
        '"""Rogue."""\n\n\n'
        "def build() -> None:\n"
        '    """Build."""\n'
        "    submit(system_protective_close=True)\n",
        encoding="utf-8",
    )

    assert provenance.main() == 1


def test_the_attribute_assignment_form_is_also_counted(project: Path) -> None:
    """Constructing is not the only way to claim provenance.

    Given: a module that sets the field by attribute assignment rather than by
        keyword argument,
    When: the gate runs,
    Then: it exits non-zero.

    A scanner that only understood the keyword form would be satisfied by
    building the submission honestly and mutating it one line later.
    """
    (project / "rogue.py").write_text(
        '"""Rogue."""\n\n\n'
        "def build(cmd) -> None:\n"
        '    """Build."""\n'
        "    ignored = 1\n"
        "    cmd.system_protective_close = True\n",
        encoding="utf-8",
    )

    assert provenance.main() == 1


def test_the_sanctioned_module_but_the_wrong_function_is_refused(project: Path) -> None:
    """The right file is not the same as the right function.

    Given: the field set inside a different function of the sanctioned module,
    When: the gate runs,
    Then: it exits non-zero.
    """
    plans = project / "application" / "plans"
    (plans / "service.py").write_text(
        '"""Plans."""\n\n\n'
        "def _something_else() -> None:\n"
        '    """Not sanctioned."""\n'
        "    submit(system_protective_close=True)\n",
        encoding="utf-8",
    )

    assert provenance.main() == 1


def test_an_async_setter_is_attributed_to_its_function(project: Path) -> None:
    """Async is the shape the emitter actually has.

    Given: the field set inside an async function that is not sanctioned,
    When: the gate runs,
    Then: it exits non-zero.
    """
    (project / "rogue.py").write_text(
        '"""Rogue."""\n\n\n'
        "async def build() -> None:\n"
        '    """Build."""\n'
        "    submit(system_protective_close=True)\n",
        encoding="utf-8",
    )

    assert provenance.main() == 1


def test_a_nested_function_is_named_rather_than_its_parent(project: Path) -> None:
    """The report must name the function a reader can go and delete.

    Given: the field set inside a closure nested in another function,
    When: the gate runs,
    Then: it exits non-zero.

    Naming the outer function would send the reader to the wrong place, which
    for a provenance rule is the difference between a fix and a second setter.
    """
    (project / "rogue.py").write_text(
        '"""Rogue."""\n\n\n'
        "def outer() -> None:\n"
        '    """Outer."""\n\n'
        "    def inner() -> None:\n"
        '        """Inner."""\n'
        "        submit(system_protective_close=True)\n\n"
        "    inner()\n",
        encoding="utf-8",
    )

    assert provenance.main() == 1


def test_a_module_level_setter_is_reported_as_module(project: Path) -> None:
    """Provenance claimed at import time is still provenance.

    Given: the field set at module level, outside any function,
    When: the gate runs,
    Then: it exits non-zero.
    """
    (project / "rogue.py").write_text(
        '"""Rogue."""\n\n'
        "cmd.system_protective_close = True\n\n\n"
        "def unrelated() -> None:\n"
        '    """A function that does not contain the setter."""\n'
        "    return None\n",
        encoding="utf-8",
    )

    assert provenance.main() == 1


def test_no_setter_at_all_is_refused(project: Path) -> None:
    """A gate that passes when the guarded call vanished guards nothing.

    Given: a tree where nothing sets the field,
    When: the gate runs,
    Then: it exits non-zero.

    Deleting or renaming the sanctioned emitter must fail the build rather than
    quietly satisfy an "at most one" reading of the rule.
    """
    plans = project / "application" / "plans"
    (plans / "service.py").write_text('"""Plans."""\n', encoding="utf-8")

    assert provenance.main() == 1


def test_files_not_mentioning_the_field_are_skipped(project: Path) -> None:
    """The scan must stay cheap and must not misparse unrelated code.

    Given: an unrelated module alongside the sanctioned one,
    When: the gate runs,
    Then: it still exits zero.
    """
    (project / "unrelated.py").write_text('"""Unrelated."""\n\nVALUE = 1\n', encoding="utf-8")

    assert provenance.main() == 0


def test_generated_and_cached_trees_are_out_of_scope(project: Path) -> None:
    """Migrations and bytecode caches are not hand-written provenance.

    Given: a setter inside a migrations package and another inside __pycache__,
    When: the gate runs,
    Then: it still exits zero.

    Migrations are historical records that must not be rewritten to satisfy a
    present-day rule, and __pycache__ is not source at all.
    """
    for folder in ("migrations", "__pycache__"):
        directory = project / "data" / folder
        directory.mkdir(parents=True)
        (directory / "0001_thing.py").write_text(
            '"""Old."""\n\n\n'
            "def upgrade() -> None:\n"
            '    """Upgrade."""\n'
            "    submit(system_protective_close=True)\n",
            encoding="utf-8",
        )

    assert provenance.main() == 0


def test_the_report_names_both_the_place_and_the_count(
    project: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """A refusal has to tell the reader where to go.

    Given: a rogue setter,
    When: the gate runs,
    Then: the output names the offending file and the setter count.
    """
    (project / "rogue.py").write_text(
        '"""Rogue."""\n\n\n'
        "def build() -> None:\n"
        '    """Build."""\n'
        "    submit(system_protective_close=True)\n",
        encoding="utf-8",
    )

    provenance.main()

    printed = capsys.readouterr().out
    assert "rogue.py" in printed
    assert "build()" in printed
    assert "found 2" in printed
