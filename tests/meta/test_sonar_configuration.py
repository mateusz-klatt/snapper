"""Pin the analysis surface of every Snapper SonarCloud project."""

import re
import subprocess
from fnmatch import fnmatchcase
from pathlib import Path
from pathlib import PurePosixPath
from typing import cast

import pytest
import yaml

from scripts.check_type_drift import get_files_to_check

_REPO_ROOT = Path(__file__).resolve().parents[2]
_PROJECT_SCOPES = (
    (Path("sonar-project.properties"), _REPO_ROOT),
    (Path("frontend/sonar-project.properties"), _REPO_ROOT / "frontend"),
    (
        Path("integrations/snapper-mcp/sonar-project.properties"),
        _REPO_ROOT / "integrations" / "snapper-mcp",
    ),
    (
        Path("integrations/snapper-delegate/sonar-project.properties"),
        _REPO_ROOT / "integrations" / "snapper-delegate",
    ),
    (Path("ios/sonar-project.properties"), _REPO_ROOT / "ios"),
    (Path("android/sonar-project.properties"), _REPO_ROOT / "android"),
)
_PARENT_CONFIG_PATH = Path("sonar-project.properties")
_PARENT_SUBMODULE_EXCLUSIONS = frozenset(
    {
        "frontend/**",
        "integrations/snapper-mcp/**",
        "integrations/snapper-delegate/**",
        "ios/**",
        "android/**",
    }
)
_PARENT_TEMPORARY_SOURCE_EXCLUSIONS = frozenset({"src/snapper/data/repository.py"})
_PARENT_BINARY_ASSET_EXCLUSION = "docs/assets/snapper-showcase.gif"
_PARENT_EXCLUSIONS = (
    _PARENT_SUBMODULE_EXCLUSIONS
    | _PARENT_TEMPORARY_SOURCE_EXCLUSIONS
    | {_PARENT_BINARY_ASSET_EXCLUSION}
)
_FRONTEND_CONFIG_PATH = Path("frontend/sonar-project.properties")
_FRONTEND_GENERATED_CPD_EXCLUSION = (
    "sonar.cpd.exclusions",
    "src/types/*.generated.ts,src/lib/schemas/*.generated.zod.ts",
)
"""The only suppression a submodule may carry: duplication detection skips the frontend's
generated OpenAPI/WebSocket types and Zod schemas. Those files are deterministic generator
output whose repeated operation shapes are not maintainable duplication, and every added
endpoint would otherwise re-trigger the new-code duplication gate. The files stay analysed
for issues, coverage and security; only copy-paste detection is narrowed, and only to these
exact generated globs."""
_PINNED_PROPERTY_VALUES: dict[Path, dict[str, str | frozenset[str]]] = {
    _PARENT_CONFIG_PATH: {
        "sonar.projectKey": "mateusz-klatt_snapper",
        "sonar.organization": "mateusz-klatt",
        "sonar.scanner.responseTimeout": "300",
        "sonar.scanner.socketTimeout": "300",
        "sonar.sources": ".",
        "sonar.tests": ".",
        "sonar.python.coverage.reportPaths": "coverage.xml",
        "sonar.test.inclusions": "tests/**",
        "sonar.exclusions": _PARENT_EXCLUSIONS,
        "sonar.python.version": "3.14",
        "sonar.sourceEncoding": "UTF-8",
    },
    _FRONTEND_CONFIG_PATH: {
        "sonar.projectKey": "mateusz-klatt_snapper-frontend",
        "sonar.organization": "mateusz-klatt",
        "sonar.host.url": "https://sonarcloud.io",
        "sonar.sources": ".",
        "sonar.tests": ".",
        "sonar.test.inclusions": (
            "e2e/**,src/test/**,**/*.test.mjs,**/*.test.ts,**/*.test.tsx,"
            "**/*.spec.ts,**/*.spec.tsx"
        ),
        "sonar.cpd.exclusions": _FRONTEND_GENERATED_CPD_EXCLUSION[1],
        "sonar.typescript.tsconfigPaths": "tsconfig.json",
        "sonar.javascript.environments": "browser,node",
        "sonar.javascript.lcov.reportPaths": "coverage/lcov.info",
        "sonar.typescript.lcov.reportPaths": "coverage/lcov.info",
        "sonar.sourceEncoding": "UTF-8",
    },
    Path("integrations/snapper-mcp/sonar-project.properties"): {
        "sonar.projectKey": "mateusz-klatt_snapper-mcp",
        "sonar.organization": "mateusz-klatt",
        "sonar.host.url": "https://sonarcloud.io",
        "sonar.sources": ".",
        "sonar.tests": ".",
        "sonar.test.inclusions": "test/**",
        "sonar.typescript.tsconfigPaths": "tsconfig.json",
        "sonar.javascript.environments": "node",
        "sonar.javascript.lcov.reportPaths": "coverage/lcov.info",
        "sonar.typescript.lcov.reportPaths": "coverage/lcov.info",
        "sonar.sourceEncoding": "UTF-8",
    },
    Path("integrations/snapper-delegate/sonar-project.properties"): {
        "sonar.projectKey": "mateusz-klatt_snapper-delegate",
        "sonar.organization": "mateusz-klatt",
        "sonar.host.url": "https://sonarcloud.io",
        "sonar.sources": ".",
        "sonar.tests": ".",
        "sonar.test.inclusions": "tests/**",
        "sonar.python.version": "3.14",
        "sonar.python.coverage.reportPaths": "coverage.xml",
        "sonar.sourceEncoding": "UTF-8",
    },
    Path("ios/sonar-project.properties"): {
        "sonar.projectKey": "mateusz-klatt_snapper-ios",
        "sonar.organization": "mateusz-klatt",
        "sonar.host.url": "https://sonarcloud.io",
        "sonar.sources": ".",
        "sonar.tests": ".",
        "sonar.test.inclusions": "SnapperTests/**,SnapperUITests/**",
        "sonar.coverageReportPaths": "build/sonarqube-generic-coverage.xml",
        "sonar.sourceEncoding": "UTF-8",
        "sonar.python.version": "3",
    },
    Path("android/sonar-project.properties"): {
        "sonar.projectKey": "mateusz-klatt_snapper-android",
        "sonar.organization": "mateusz-klatt",
        "sonar.sourceEncoding": "UTF-8",
        "sonar.kotlin.source.version": "2.4",
        "sonar.java.source": "17",
        "sonar.sources": ".",
        "sonar.tests": ".",
        "sonar.test.inclusions": "app/src/test/**,app/src/androidTest/**",
        "sonar.coverage.jacoco.xmlReportPaths": (
            "app/build/reports/jacoco/combinedDebugCoverageReport/"
            "combinedDebugCoverageReport.xml"
        ),
    },
}
"""Exact key-value contract of every Snapper ``sonar-project.properties`` file.

Every key in each configuration is both required and pinned to its exact value (or exact
comma-separated item set for ``sonar.exclusions``). Any extra, missing or altered key—including
coverage report paths, TypeScript tsconfig paths, project targets or tuning exclusions—fails."""
_FRONTEND_GENERATOR_OUTPUTS = frozenset(
    path.relative_to(_REPO_ROOT / "frontend").as_posix()
    for path in get_files_to_check(_REPO_ROOT)
    if path.is_relative_to(_REPO_ROOT / "frontend")
)
"""Frontend files written by the ``ui-gen-*`` targets, taken from the type-drift check."""
_CANONICAL_PROPERTY_LINE = re.compile(r"(?P<key>sonar\.[A-Za-z0-9_.-]+)=(?P<value>[!-\[\]-~]+)")
"""One active line: a lowercase ``sonar.`` key, a bare ``=``, and a printable ASCII value
without whitespace or backslashes, so Java's escapes and continuations cannot occur."""
_JAVA_LINE_BREAK = re.compile(r"\r\n|\r|\n")
_INDEPENDENT_DELEGATE_SOURCE_WITNESS = (
    "integrations/snapper-delegate/src/snapper_delegate/runner.py"
)
_SONAR_WORKFLOWS = (
    Path(".github/workflows/ci.yml"),
    Path("frontend/.github/workflows/sonarcloud.yml"),
    Path("integrations/snapper-mcp/.github/workflows/sonarcloud.yml"),
    Path("integrations/snapper-delegate/.github/workflows/ci.yml"),
    Path("ios/.github/workflows/sonarcloud.yml"),
    Path("android/.github/workflows/ci.yml"),
)
_TRACKED_TEXT_PROJECT_ROOTS = tuple(project_root for _, project_root in _PROJECT_SCOPES)
_WORKFLOW_PROJECT_ROOTS = _TRACKED_TEXT_PROJECT_ROOTS
_ALL_WORKFLOWS = tuple(
    workflow_path.relative_to(_REPO_ROOT)
    for project_root in _WORKFLOW_PROJECT_ROOTS
    for workflow_path in sorted((project_root / ".github" / "workflows").iterdir())
    if workflow_path.is_file()
)
"""Every regular file under each project's ``.github/workflows`` directory.

Enumerating with ``iterdir()`` rather than a case-sensitive ``*.yml`` glob is deliberate
fail-closed policy so dot-prefixed, uppercase-extension, or stray non-YAML files cannot
hide from the workflow security and spoofing guards."""
_FORBIDDEN_WRITE_PERMISSIONS = frozenset({"checks", "statuses"})
"""Job permissions that would let ``GITHUB_TOKEN`` post a forged ``SonarCloud scan`` check."""
_SCAN_ACTION_PREFIX = "SonarSource/sonarqube-scan-action@"
_SECRET_SONAR_TOKEN = "${{ secrets.SONAR_TOKEN }}"
_SUBMODULE_SCAN_ENV = {
    "GITHUB_TOKEN": "${{ secrets.GITHUB_TOKEN }}",
    "SONAR_TOKEN": _SECRET_SONAR_TOKEN,
    "SONAR_HOST_URL": "https://sonarcloud.io",
}
_ENV_FILE_PATTERN = re.compile(r"GITHUB_(?:ENV|PATH)\b")
"""Any spelling that names an environment file: ``$GITHUB_ENV``, ``${GITHUB_ENV}``,
``"$GITHUB_ENV"``, ``${{ env.GITHUB_ENV }}`` and the same for ``GITHUB_PATH``."""
_PINNED_PRE_SCAN_ENV_WRITES: dict[Path, frozenset[str]] = {
    Path("integrations/snapper-delegate/.github/workflows/ci.yml"): frozenset(
        {
            (
                'echo "UV_PROJECT_ENVIRONMENT=$RUNNER_TEMP/snapper-delegate-venv-'
                '$GITHUB_RUN_ID-$GITHUB_RUN_ATTEMPT" >> "$GITHUB_ENV"'
            )
        }
    ),
    Path("ios/.github/workflows/sonarcloud.yml"): frozenset(
        {
            (
                "xcodebuild -version\n"
                "destination=$(bash scripts/select-simulator.sh --install-runtime)\n"
                'echo "DESTINATION=$destination" >> "$GITHUB_ENV"\n'
            )
        }
    ),
}
"""Exact decoded ``run`` scripts that may write an environment file before a scan.

A step before the scan can append ``SONAR_SCANNER_JSON_PARAMS`` or any other scanner
override to ``$GITHUB_ENV`` and the scan step inherits it while staying byte-identical, so
every other pre-scan write to ``GITHUB_ENV`` or ``GITHUB_PATH`` fails."""
_PINNED_PRE_SCAN_ENV_NAMES = frozenset({"UV_PROJECT_ENVIRONMENT", "DESTINATION"})
_ENV_FILE_WRITE_LINE = re.compile(r'echo "(?P<name>[A-Z_]+)=[^"\n]*" >> "\$GITHUB_ENV"')
_PINNED_PRE_SCAN_LOCAL_ACTIONS: dict[Path, frozenset[str]] = {}
"""Local or composite actions (``uses: ./...``) that may run before a scan. None may today:
such an action can write environment files that this test cannot see."""
_SCAN_STEP_CONTRACTS: dict[Path, tuple[dict[str, str], dict[str, str]]] = {
    Path(".github/workflows/ci.yml"): (
        {},
        {"SONAR_SCANNER_JAVA_OPTS": "-Xmx4g", "SONAR_TOKEN": _SECRET_SONAR_TOKEN},
    ),
    Path("frontend/.github/workflows/sonarcloud.yml"): ({}, _SUBMODULE_SCAN_ENV),
    Path("integrations/snapper-mcp/.github/workflows/sonarcloud.yml"): ({}, _SUBMODULE_SCAN_ENV),
    Path("integrations/snapper-delegate/.github/workflows/ci.yml"): ({}, _SUBMODULE_SCAN_ENV),
    Path("ios/.github/workflows/sonarcloud.yml"): ({}, _SUBMODULE_SCAN_ENV),
    Path("android/.github/workflows/ci.yml"): (
        {"args": "-Dproject.settings=app/build/sonar/sonar-project.properties"},
        _SUBMODULE_SCAN_ENV,
    ),
}
"""Exact decoded ``with`` inputs and ``env`` of each workflow's scan step.

Scanner inputs such as ``args`` or ``projectBaseDir`` can select another settings file or
pass ``-Dsonar.*`` overrides, and environment variables such as ``SONAR_SCANNER_JSON_PARAMS``,
``SONARQUBE_SCANNER_PARAMS`` or ``SONAR_SCANNER_OPTS`` inject properties that override the
checked configuration. The values are compared after YAML decoding, so escaped scalars
cannot hide an override, and workflow- or job-level ``env`` is refused for scanner jobs.
Android's ``args`` points at the build-generated copy of its checked configuration."""
_PINNED_SCAN_JOB_CONDITIONS: dict[Path, str] = {
    Path("android/.github/workflows/ci.yml"): "${{ !cancelled() }}",
}
"""Exact ``if`` expressions allowed on a scanner job.

Android's ``build-test`` job depends on ``device-test`` and sets ``${{ !cancelled() }}`` so
the required check runs and fails instead of being skipped when an emulator shard fails. Every
other scanner job must omit ``if``."""
_PINNED_SCAN_JOB_NEEDS: dict[Path, str | list[str]] = {
    Path("android/.github/workflows/ci.yml"): "device-test",
}
"""Exact ``needs`` dependencies allowed on a scanner job.

A scanner job with ``needs`` pointing at a job whose ``if`` evaluates to false is skipped by
GitHub Actions even when the scanner job itself has no ``if``, and GitHub treats a skipped
required check as passing. Every scanner job except Android's ``build-test`` must omit
``needs``, and Android's ``build-test`` may depend only on ``device-test``."""
_MASTER_ONLY_TRIGGERS: dict[str, object] = {
    "push": {"branches": ["master"]},
    "pull_request": {"branches": ["master"]},
    "workflow_dispatch": None,
}
_MAIN_OR_MASTER_TRIGGERS: dict[str, object] = {
    "push": {"branches": ["master", "main"]},
    "pull_request": None,
    "workflow_dispatch": None,
}
_PINNED_SCAN_WORKFLOW_TRIGGERS: dict[Path, dict[str, object]] = {
    Path(".github/workflows/ci.yml"): _MAIN_OR_MASTER_TRIGGERS,
    Path("frontend/.github/workflows/sonarcloud.yml"): _MASTER_ONLY_TRIGGERS,
    Path("integrations/snapper-mcp/.github/workflows/sonarcloud.yml"): _MASTER_ONLY_TRIGGERS,
    Path("integrations/snapper-delegate/.github/workflows/ci.yml"): _MAIN_OR_MASTER_TRIGGERS,
    Path("ios/.github/workflows/sonarcloud.yml"): _MASTER_ONLY_TRIGGERS,
    Path("android/.github/workflows/ci.yml"): _MASTER_ONLY_TRIGGERS,
}
"""Exact decoded ``on`` triggers of every Sonar scan workflow.

Prevents narrowing ``pull_request`` with ``paths:`` or ``paths-ignore:`` so a required scan
workflow cannot be silently skipped on code PRs."""
_PINNED_SCAN_JOB_NAMES: dict[Path, str | None] = {
    Path(".github/workflows/ci.yml"): None,
    Path("frontend/.github/workflows/sonarcloud.yml"): "SonarCloud scan",
    Path("integrations/snapper-mcp/.github/workflows/sonarcloud.yml"): "SonarCloud scan",
    Path("integrations/snapper-delegate/.github/workflows/ci.yml"): None,
    Path("ios/.github/workflows/sonarcloud.yml"): "SonarCloud scan",
    Path("android/.github/workflows/ci.yml"): None,
}
"""Exact ``name`` of each Sonar scanner job so required check names cannot drift or hide."""
_ALLOWED_DYNAMIC_JOB_NAMES: dict[Path, frozenset[str]] = {
    Path("android/.github/workflows/ci.yml"): frozenset(
        {"device-test (shard ${{ matrix.shard }})"}
    ),
}
"""Dynamic job ``name`` expressions allowed on non-scanner jobs (prevents check-name spoofing)."""
_QUALITY_GATE_ACTION_PREFIX = "SonarSource/sonarqube-quality-gate-action@"
_PINNED_QUALITY_GATE_ACTION = (
    "SonarSource/sonarqube-quality-gate-action@7a5fffe8e523c40e0c740b6bc2712ab503e52efa"
)
"""v1.2.1. Bumping this is a deliberate two-step: move all project workflows, then
move this pin. The test exists so their versions cannot drift apart silently, which
means a refresh that touches only the workflows is SUPPOSED to fail here."""
_PINNED_ACTION_PATTERN = re.compile(r"^[^@\s]+@[0-9a-f]{40}$")
_UNTRUSTED_SHELL_CONTEXT_PATTERN = re.compile(
    r"\$\{\{\s*(?:inputs(?:\.|\[)|github\.(?:event|ref))",
    re.IGNORECASE,
)
_NPM_CI_PATTERN = re.compile(r"\bnpm\s+ci\b")
_DOCUMENT_DIRECTORIES = frozenset({"docs", "documentation"})
_TEST_DIRECTORIES = frozenset(
    {"__tests__", "androidtest", "e2e", "snappertests", "snapperuitests", "test", "tests"}
)
_CLI_PROPERTY_PATTERN = re.compile(
    r"-D\s*[\"']?(?P<key>sonar\.[A-Za-z0-9_.-]+)\s*=",
    re.IGNORECASE,
)
_INLINE_SUPPRESSION_PATTERNS = (
    ("NOSONAR", re.compile(r"\bNOSONAR\b", re.IGNORECASE)),
    (
        "Sonar ignore directive",
        re.compile(r"\bsonar(?:lint)?[-_ :]+(?:disable|ignore|suppress)\b", re.IGNORECASE),
    ),
    (
        "Sonar rule suppression annotation",
        re.compile(
            r"(?:SuppressMessage|SuppressWarnings)\s*\([^)]*"
            r"(?:\bsonar(?:lint)?\b|\bsquid\s*:\s*S\d+\b|"
            r"\b[A-Za-z][A-Za-z0-9_.-]*\s*:\s*S\d+\b|"
            r"\bS\d{3,}\b|\ball\b)[^)]*\)",
            re.IGNORECASE | re.DOTALL,
        ),
    ),
)


def _parse_canonical_properties(text: str) -> dict[str, str]:
    """Parse Sonar properties, refusing any syntax whose Java decoding could differ.

    Lines split exactly where ``java.util.Properties`` splits them, and ``#`` or ``!``
    lines are comments. Every other non-blank line must be canonical and set a new key,
    which rules out escapes, continuations, ``:`` or whitespace separators, padding
    around ``=``, and a later line overriding an earlier one.
    """
    properties: dict[str, str] = {}
    for line in _JAVA_LINE_BREAK.split(text):
        stripped = line.lstrip(" \t\f")
        if not stripped or stripped[0] in "#!":
            continue
        match = _CANONICAL_PROPERTY_LINE.fullmatch(line)
        if match is None:
            raise ValueError(f"non-canonical Sonar property line: {line!r}")
        key = match["key"]
        if key in properties:
            raise ValueError(f"duplicate Sonar property: {key}")
        properties[key] = match["value"]
    return properties


def _read_properties(config_path: Path) -> dict[str, str]:
    """Parse the canonical active properties of one Sonar configuration file."""
    return _parse_canonical_properties(config_path.read_text(encoding="utf-8"))


def _is_suppressive_property(key: str) -> bool:
    """Return whether a Sonar property can narrow analysis or hide findings."""
    normalized_key = key.casefold()
    return (
        normalized_key.endswith(".exclusions")
        or normalized_key.startswith("sonar.issue.ignore")
        or normalized_key.endswith(".file.suffixes")
        or (normalized_key.endswith(".inclusions") and normalized_key != "sonar.test.inclusions")
    )


def _matches_pinned(value: str | None, expected: str | frozenset[str]) -> bool:
    """Return whether a property value equals its pinned string or item set."""
    if value is None:
        return False
    if isinstance(expected, str):
        return value == expected
    items = value.split(",")
    return len(items) == len(set(items)) and frozenset(items) == expected


def _policy_violations(relative_path: Path, properties: dict[str, str]) -> list[str]:
    """List every way one config departs from its exact pinned key-value contract.

    Every key in ``_PINNED_PROPERTY_VALUES[relative_path]`` is required with its exact pinned
    value, and no extra keys are permitted.
    """
    pinned = _PINNED_PROPERTY_VALUES[relative_path]
    violations = [f"unexpected key {key}" for key in sorted(properties.keys() - pinned.keys())]
    violations.extend(
        f"{key} differs from its pinned value"
        for key, expected in sorted(pinned.items())
        if not _matches_pinned(properties.get(key), expected)
    )
    return violations


def _is_document_or_test(relative_path: Path) -> bool:
    """Return whether text may legitimately discuss suppression syntax."""
    lowered_parts = tuple(part.casefold() for part in relative_path.parts)
    if any(part in _DOCUMENT_DIRECTORIES | _TEST_DIRECTORIES for part in lowered_parts[:-1]):
        return True
    filename = relative_path.name.casefold()
    return (
        relative_path.suffix.casefold() in {".md", ".rst"}
        or filename.startswith("test_")
        or filename.endswith("_test.py")
        or ".test." in filename
        or ".spec." in filename
    )


def _tracked_text_files(project_root: Path) -> list[tuple[Path, str]]:
    """Read non-test, non-documentation UTF-8 text tracked by one project."""
    tracked = subprocess.run(
        ["git", "ls-files", "-z"],
        cwd=project_root,
        check=True,
        capture_output=True,
    ).stdout
    text_files: list[tuple[Path, str]] = []
    for encoded_path in tracked.split(b"\0"):
        if not encoded_path:
            continue
        relative_path = Path(encoded_path.decode("utf-8"))
        candidate_path = project_root / relative_path
        if _is_document_or_test(relative_path) or not candidate_path.is_file():
            continue
        content = candidate_path.read_bytes()
        if b"\0" in content:
            continue
        try:
            decoded_content = content.decode("utf-8")
        except UnicodeDecodeError:
            continue
        text_files.append((candidate_path, decoded_content))
    return text_files


def _scan_steps(job: dict[str, object]) -> list[dict[str, object]]:
    """Return the decoded SonarSource scan steps of one workflow job."""
    steps = job.get("steps", [])
    assert isinstance(steps, list)
    return [
        cast(dict[str, object], step)
        for step in steps
        if isinstance(step, dict) and str(step.get("uses", "")).startswith(_SCAN_ACTION_PREFIX)
    ]


def _pre_scan_violations(relative_path: Path, job_name: str, job: dict[str, object]) -> list[str]:
    """List unpinned environment-file writes and local actions that run before the scan."""
    steps = job.get("steps", [])
    assert isinstance(steps, list)
    scan_steps = _scan_steps(job)
    first_scan = next(index for index, step in enumerate(steps) if step is scan_steps[0])
    allowed_writes = _PINNED_PRE_SCAN_ENV_WRITES.get(relative_path, frozenset())
    allowed_actions = _PINNED_PRE_SCAN_LOCAL_ACTIONS.get(relative_path, frozenset())
    violations: list[str] = []
    for index, step in enumerate(steps[:first_scan]):
        assert isinstance(step, dict)
        command = step.get("run")
        action = step.get("uses")
        if isinstance(command, str) and _ENV_FILE_PATTERN.search(command):
            if command not in allowed_writes:
                violations.append(f"{job_name}[{index}]: unpinned environment-file write")
        if isinstance(action, str) and action.startswith("./") and action not in allowed_actions:
            violations.append(f"{job_name}[{index}]: unpinned local action {action}")
    return violations


def _scan_step_violations(
    job_name: str,
    steps: list[dict[str, object]],
    expected_inputs: dict[str, str],
    expected_env: dict[str, str],
) -> list[str]:
    """List how scanner steps in one job depart from their unconditional pinned contract."""
    violations: list[str] = []
    for step in steps:
        if "if" in step:
            violations.append(f"{job_name}: scan step must not be conditional")
        if "continue-on-error" in step:
            violations.append(f"{job_name}: scan step must not set continue-on-error")
        if step.get("with", {}) != expected_inputs:
            violations.append(f"{job_name}: scan inputs differ from the pinned contract")
        if step.get("env", {}) != expected_env:
            violations.append(f"{job_name}: scan env differs from the pinned contract")
    return violations


def _quality_gate_step_violations(job_name: str, gate_step: dict[str, object]) -> list[str]:
    """List how one Quality Gate step departs from its blocking pinned contract."""
    violations: list[str] = []
    if gate_step.get("uses") != _PINNED_QUALITY_GATE_ACTION:
        violations.append(f"{job_name}: quality gate action differs from the pinned SHA")
    if gate_step.get("timeout-minutes") != 5:
        violations.append(f"{job_name}: quality gate timeout must be 5 minutes")
    if "if" in gate_step:
        violations.append(f"{job_name}: quality gate step must not be conditional")
    if "continue-on-error" in gate_step:
        violations.append(f"{job_name}: quality gate step must not set continue-on-error")
    if "with" in gate_step:
        violations.append(f"{job_name}: quality gate step must not set with inputs")
    if gate_step.get("env") != {"SONAR_TOKEN": _SECRET_SONAR_TOKEN}:
        violations.append(f"{job_name}: quality gate env must contain only SONAR_TOKEN")
    return violations


def _scan_job_control_violations(
    relative_path: Path,
    job_name: str,
    job: dict[str, object],
) -> list[str]:
    """List how a scanner job's ``if``, ``needs`` or ``continue-on-error`` departs from policy."""
    violations: list[str] = []
    expected_condition = _PINNED_SCAN_JOB_CONDITIONS.get(relative_path)
    if expected_condition is None and "if" in job:
        violations.append(f"{job_name}: scan job must not be conditional")
    elif expected_condition is not None and job.get("if") != expected_condition:
        violations.append(f"{job_name}: scan job condition differs from the pinned contract")
    expected_needs = _PINNED_SCAN_JOB_NEEDS.get(relative_path)
    if expected_needs is None and "needs" in job:
        violations.append(f"{job_name}: scan job must not declare needs")
    elif expected_needs is not None and job.get("needs") != expected_needs:
        violations.append(f"{job_name}: scan job needs differs from the pinned contract")
    if "continue-on-error" in job:
        violations.append(f"{job_name}: scan job must not set continue-on-error")
    return violations


def _scan_trigger_and_identity_violations(
    relative_path: Path,
    document: dict[object, object],
    job_name: str,
    job: dict[str, object],
) -> list[str]:
    """Verify exact workflow triggers, scan job name, and absence of strategy matrix."""
    violations: list[str] = []
    expected_triggers = _PINNED_SCAN_WORKFLOW_TRIGGERS.get(relative_path)
    actual_triggers = document.get("on")
    if actual_triggers != expected_triggers:
        violations.append(f"{job_name}: scan workflow triggers differ from the pinned contract")
    if job.get("name") != _PINNED_SCAN_JOB_NAMES.get(relative_path):
        violations.append(f"{job_name}: scan job name differs from the pinned contract")
    if "strategy" in job:
        violations.append(f"{job_name}: scan job must not declare strategy")
    return violations


class _UniqueKeySafeLoader(yaml.SafeLoader):
    """Safe YAML 1.2-bool loader rejecting duplicate, merge, and non-string mapping keys."""

    yaml_implicit_resolvers = {
        first_char: [
            (tag, pattern) for tag, pattern in resolvers if tag != "tag:yaml.org,2002:bool"
        ]
        for first_char, resolvers in yaml.SafeLoader.yaml_implicit_resolvers.items()
    }


_UniqueKeySafeLoader.add_implicit_resolver(
    "tag:yaml.org,2002:bool",
    re.compile(r"^(?:true|True|TRUE|false|False|FALSE)$"),
    list("tTfF"),
)


def _construct_unique_mapping(
    loader: _UniqueKeySafeLoader,
    node: yaml.MappingNode,
    deep: bool = False,
) -> dict[object, object]:
    """Construct a YAML mapping while refusing duplicate, merge, or non-string keys.

    Args:
        loader: Active safe YAML loader instance.
        node: Parsed YAML mapping node.
        deep: Whether to construct nested nodes eagerly.

    Returns:
        Decoded mapping dictionary with strictly unique string keys.

    Raises:
        ValueError: When a mapping contains duplicate, merge (``<<``), or non-string keys.
    """
    mapping: dict[object, object] = {}
    for key_node, value_node in node.value:
        if key_node.tag == "tag:yaml.org,2002:merge":
            raise ValueError("duplicate or merge YAML key: '<<'")
        key = loader.construct_object(key_node, deep=deep)
        if not isinstance(key, str):
            raise ValueError(f"non-string YAML mapping key: {key!r}")
        if key == "<<" or key in mapping:
            raise ValueError(f"duplicate or merge YAML key: {key!r}")
        mapping[key] = loader.construct_object(value_node, deep=deep)
    return mapping


_UniqueKeySafeLoader.add_constructor(
    yaml.resolver.BaseResolver.DEFAULT_MAPPING_TAG,
    _construct_unique_mapping,
)


def _load_unique_yaml(text: str) -> object:
    """Decode one YAML document while rejecting duplicate, merge, and non-string keys.

    Args:
        text: Raw YAML document text.

    Returns:
        Decoded Python object from the single YAML document.
    """
    loader = _UniqueKeySafeLoader(text)
    try:
        return loader.get_single_data()
    finally:
        loader.dispose()


def _non_scan_spoofing_violations(
    relative_path: Path,
    job_name: str,
    job: dict[str, object],
) -> list[str]:
    """Refuse non-scanner jobs that call reusable workflows or spoof a Sonar check name."""
    violations: list[str] = []
    if "uses" in job:
        violations.append(f"{job_name}: non-scan job must not call a reusable workflow")
    if job_name.strip().casefold() == "sonarcloud scan":
        violations.append(
            f"{job_name}: non-scan job id must not reuse the SonarCloud scan check name"
        )
    if "name" not in job:
        return violations
    display_name = job.get("name")
    if not isinstance(display_name, str):
        violations.append(f"{job_name}: non-scan job name must be a string")
        return violations
    if display_name.strip().casefold() == "sonarcloud scan":
        violations.append(f"{job_name}: non-scan job must not reuse the SonarCloud scan check name")
    if "${{" in display_name and display_name not in _ALLOWED_DYNAMIC_JOB_NAMES.get(
        relative_path, frozenset()
    ):
        violations.append(
            f"{job_name}: unpinned dynamic job name could spoof a required Sonar check"
        )
    return violations


def _scan_job_violations(
    relative_path: Path,
    document: dict[object, object],
    job_name: str,
    job: dict[str, object],
) -> list[str]:
    """List how one job's scanner inputs, gate or environment depart from the pinned contract."""
    contract = _SCAN_STEP_CONTRACTS.get(relative_path)
    if contract is None:
        return [f"{job_name}: Sonar scan in a workflow without a pinned contract"]
    expected_inputs, expected_env = contract
    violations: list[str] = []
    if "env" in document:
        violations.append(f"{job_name}: workflow-level env reaches the scanner")
    if "env" in job:
        violations.append(f"{job_name}: job-level env reaches the scanner")
    if "container" in job:
        violations.append(f"{job_name}: a job container can bring its own env to the scanner")
    violations.extend(_scan_trigger_and_identity_violations(relative_path, document, job_name, job))
    violations.extend(_scan_job_control_violations(relative_path, job_name, job))
    violations.extend(
        _scan_step_violations(job_name, _scan_steps(job), expected_inputs, expected_env)
    )
    violations.extend(_pre_scan_violations(relative_path, job_name, job))
    return violations


def _scan_contract_violations(relative_path: Path, workflow_text: str) -> list[str]:
    """Decode one workflow and list every scan step that departs from its contract."""
    document: object = _load_unique_yaml(workflow_text)
    assert isinstance(document, dict)
    workflow = cast(dict[object, object], document)
    jobs = workflow.get("jobs")
    assert isinstance(jobs, dict)
    violations: list[str] = []
    for job_name, job in jobs.items():
        assert isinstance(job, dict)
        typed_job = cast(dict[str, object], job)
        if _scan_steps(typed_job):
            violations.extend(_scan_job_violations(relative_path, workflow, job_name, typed_job))
        else:
            violations.extend(
                _non_scan_spoofing_violations(relative_path, str(job_name), typed_job)
            )
    return violations


def _workflow_action_steps(workflow_path: Path) -> list[tuple[str, int, dict[str, object]]]:
    """Return action steps with their job and order from one workflow."""
    document: object = _load_unique_yaml(workflow_path.read_text(encoding="utf-8"))
    assert isinstance(document, dict)
    jobs = document.get("jobs")
    assert isinstance(jobs, dict)
    action_steps: list[tuple[str, int, dict[str, object]]] = []
    for job_name, raw_job in jobs.items():
        assert isinstance(job_name, str)
        assert isinstance(raw_job, dict)
        steps = raw_job.get("steps")
        assert isinstance(steps, list)
        for index, raw_step in enumerate(steps):
            assert isinstance(raw_step, dict)
            step = cast(dict[str, object], raw_step)
            if isinstance(step.get("uses"), str):
                action_steps.append((job_name, index, step))
    return action_steps


@pytest.mark.parametrize(("relative_path", "project_root"), _PROJECT_SCOPES)
def test_sonar_configs_analyze_the_full_checked_out_scope(
    relative_path: Path,
    project_root: Path,
) -> None:
    """Require exact pinned key-value contracts across every Snapper Sonar project.

    Given: one of the active Snapper Sonar project configurations,
    When: its canonical properties are compared against ``_PINNED_PROPERTY_VALUES``,
    Then: every expected key matches its pinned value (including sources, tests,
        coverage paths, project targets and only the explicitly approved exclusions),
        with no missing, altered or unapproved extra keys.
    """
    assert project_root.is_dir()
    properties = _read_properties(_REPO_ROOT / relative_path)
    assert _policy_violations(relative_path, properties) == []
    if relative_path == _PARENT_CONFIG_PATH:
        exclusions = frozenset(properties["sonar.exclusions"].split(","))
        assert (_REPO_ROOT / _INDEPENDENT_DELEGATE_SOURCE_WITNESS).is_file()
        assert (_REPO_ROOT / next(iter(_PARENT_TEMPORARY_SOURCE_EXCLUSIONS))).is_file()
        with (_REPO_ROOT / _PARENT_BINARY_ASSET_EXCLUSION).open("rb") as asset:
            assert asset.read(6) in {b"GIF87a", b"GIF89a"}
        assert any(
            fnmatchcase(_INDEPENDENT_DELEGATE_SOURCE_WITNESS, pattern) for pattern in exclusions
        )


def test_frontend_config_carries_exactly_the_generated_cpd_exclusion() -> None:
    """Pin the frontend's single approved suppression to its exact value.

    Given: the checked-out frontend Sonar configuration,
    When: its suppressive properties are collected,
    Then: the generated-code duplication exclusion is the only one, with the exact globs.
    """
    properties = _read_properties(_REPO_ROOT / _FRONTEND_CONFIG_PATH)
    suppressive = {key: value for key, value in properties.items() if _is_suppressive_property(key)}
    assert suppressive == dict([_FRONTEND_GENERATED_CPD_EXCLUSION])


def test_frontend_generated_cpd_globs_match_exactly_the_generator_outputs() -> None:
    """Keep the duplication globs on generator output and away from hand-written code.

    Given: the files tracked by the frontend repository and the ``ui-gen-*`` outputs,
    When: the approved duplication globs are matched against the tracked files,
    Then: they match exactly the generator outputs, so a hand-written
        ``*.generated.ts`` file next to them fails until a generator writes it.
    """
    tracked = subprocess.run(
        ["git", "ls-files", "-z"],
        cwd=_REPO_ROOT / "frontend",
        check=True,
        capture_output=True,
    ).stdout.split(b"\0")
    tracked_paths = [PurePosixPath(raw.decode("utf-8")) for raw in tracked if raw]
    globs = _FRONTEND_GENERATED_CPD_EXCLUSION[1].split(",")
    matched = {
        path.as_posix() for path in tracked_paths if any(path.full_match(glob) for glob in globs)
    }
    assert len(_FRONTEND_GENERATOR_OUTPUTS) == 7
    assert matched == _FRONTEND_GENERATOR_OUTPUTS


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        pytest.param(
            "sonar.sources=.\r\nsonar.tests=.\r\n",
            {"sonar.sources": ".", "sonar.tests": "."},
            id="crlf-line-endings",
        ),
        pytest.param(
            "sonar.sources=.\rsonar.tests=.",
            {"sonar.sources": ".", "sonar.tests": "."},
            id="bare-cr-line-endings",
        ),
        pytest.param(
            "! sonar.cpd.exclusions=**/*\n  # sonar.exclusions=**\nsonar.sources=.",
            {"sonar.sources": "."},
            id="bang-and-hash-comments",
        ),
        pytest.param(
            "# a comment ending in a backslash \\\nsonar.sources=.\n \t\n",
            {"sonar.sources": "."},
            id="comment-is-not-continued",
        ),
    ],
)
def test_canonical_properties_parse_like_java(text: str, expected: dict[str, str]) -> None:
    """Read comments and line breaks the way ``java.util.Properties`` does.

    Given: raw property text using CRLF, CR, ``!``/``#`` comments or blank lines,
    When: it is parsed canonically,
    Then: exactly the properties Java would load are returned.
    """
    assert _parse_canonical_properties(text) == expected


@pytest.mark.parametrize(
    "text",
    [
        pytest.param(
            "sonar.cpd.exclusions=src/types/*.generated.ts\nsonar.cpd.exclusion\\u0073=**/*",
            id="unicode-escape-in-key",
        ),
        pytest.param("sonar.cpd.exclusions=\\u002a\\u002a", id="unicode-escape-in-value"),
        pytest.param(
            "sonar.cpd.exclusions=src/types/*.generated.ts,\\\n    src/lib/**",
            id="continuation-line",
        ),
        pytest.param(
            "sonar.cpd.exclusions=src/types/*.generated.ts\nsonar.cpd.exclusions=**/*",
            id="duplicate-key",
        ),
        pytest.param("SONAR.CPD.EXCLUSIONS=**/*", id="uppercase-key"),
        pytest.param("sonar.cpd.exclusions:**/*", id="colon-separator"),
        pytest.param("sonar.cpd.exclusions **/*", id="whitespace-separator"),
        pytest.param("sonar.cpd.exclusions = **/*", id="spaces-around-equals"),
        pytest.param("  sonar.cpd.exclusions=**/*", id="indented-line"),
        pytest.param("sonar.sources=. ", id="trailing-whitespace"),
        pytest.param("sonar.sources=", id="empty-value"),
        pytest.param("sonar.sources=src\\main", id="backslash-in-value"),
    ],
)
def test_non_canonical_properties_are_rejected(text: str) -> None:
    """Refuse property syntax whose Java decoding could hide a suppression.

    Given: raw property text with an escape, continuation, duplicate key, case change,
        alternative separator, padding or empty value,
    When: it is parsed canonically,
    Then: parsing fails instead of returning a value Sonar might decode differently.
    """
    with pytest.raises(ValueError, match="non-canonical|duplicate"):
        _parse_canonical_properties(text)


_MCP_CONFIG_PATH = Path("integrations/snapper-mcp/sonar-project.properties")


@pytest.mark.parametrize(
    ("relative_path", "overrides"),
    [
        pytest.param(
            _FRONTEND_CONFIG_PATH,
            {"sonar.cpd.exclusions": f"{_FRONTEND_GENERATED_CPD_EXCLUSION[1]},src/lib/**"},
            id="frontend-extra-glob",
        ),
        pytest.param(
            _FRONTEND_CONFIG_PATH,
            {"sonar.cpd.exclusions": "src/types/*.generated.ts"},
            id="frontend-different-cpd-value",
        ),
        pytest.param(
            _FRONTEND_CONFIG_PATH,
            {"sonar.cpd.typescript.minimumTokens": "999999"},
            id="frontend-cpd-minimum-tokens",
        ),
        pytest.param(
            _FRONTEND_CONFIG_PATH,
            {"sonar.cpd.js.exclusions": "**"},
            id="frontend-language-cpd-exclusion",
        ),
        pytest.param(
            _FRONTEND_CONFIG_PATH,
            {"sonar.inclusions": "src/types/**"},
            id="frontend-source-inclusion",
        ),
        pytest.param(
            _FRONTEND_CONFIG_PATH,
            {"sonar.coverage.exclusions": "src/types/*.generated.ts"},
            id="frontend-coverage-exclusion",
        ),
        pytest.param(
            _FRONTEND_CONFIG_PATH,
            {"sonar.exclusions": "src/types/*.generated.ts"},
            id="frontend-source-exclusion",
        ),
        pytest.param(
            _FRONTEND_CONFIG_PATH,
            {"sonar.issue.ignore.multicriteria": "e1"},
            id="frontend-issue-ignore",
        ),
        pytest.param(_FRONTEND_CONFIG_PATH, {"sonar.sources": "src"}, id="frontend-sources"),
        pytest.param(
            _FRONTEND_CONFIG_PATH,
            {"sonar.test.inclusions": "src/**"},
            id="frontend-test-inclusions",
        ),
        pytest.param(_FRONTEND_CONFIG_PATH, {"sonar.verbose": "true"}, id="frontend-unknown-key"),
        pytest.param(
            _MCP_CONFIG_PATH,
            dict([_FRONTEND_GENERATED_CPD_EXCLUSION]),
            id="mcp-same-cpd-property",
        ),
        pytest.param(
            Path("integrations/snapper-delegate/sonar-project.properties"),
            dict([_FRONTEND_GENERATED_CPD_EXCLUSION]),
            id="delegate-same-cpd-property",
        ),
        pytest.param(
            Path("ios/sonar-project.properties"),
            dict([_FRONTEND_GENERATED_CPD_EXCLUSION]),
            id="ios-same-cpd-property",
        ),
        pytest.param(
            Path("android/sonar-project.properties"),
            dict([_FRONTEND_GENERATED_CPD_EXCLUSION]),
            id="android-same-cpd-property",
        ),
        pytest.param(
            _PARENT_CONFIG_PATH,
            dict([_FRONTEND_GENERATED_CPD_EXCLUSION]),
            id="parent-same-cpd-property",
        ),
        pytest.param(
            _PARENT_CONFIG_PATH,
            {"sonar.exclusions": "frontend/**,frontend/**"},
            id="parent-changed-exclusions",
        ),
        pytest.param(
            _MCP_CONFIG_PATH,
            {"sonar.cpd.typescript.minimumTokens": "999999"},
            id="mcp-cpd-minimum-tokens",
        ),
        pytest.param(
            _PARENT_CONFIG_PATH,
            {"sonar.python.coverage.reportPaths": "fake-coverage.xml"},
            id="parent-changed-coverage-path",
        ),
        pytest.param(
            _FRONTEND_CONFIG_PATH,
            {"sonar.typescript.tsconfigPaths": "tsconfig.empty.json"},
            id="frontend-changed-tsconfig-path",
        ),
        pytest.param(
            _FRONTEND_CONFIG_PATH,
            {"sonar.typescript.lcov.reportPaths": "fake/lcov.info"},
            id="frontend-changed-lcov-path",
        ),
        pytest.param(
            _MCP_CONFIG_PATH,
            {"sonar.projectKey": "other_project"},
            id="mcp-changed-project-key",
        ),
        pytest.param(
            Path("ios/sonar-project.properties"),
            {"sonar.coverageReportPaths": "fake.xml"},
            id="ios-changed-coverage-path",
        ),
        pytest.param(
            Path("android/sonar-project.properties"),
            {"sonar.coverage.jacoco.xmlReportPaths": "fake.xml"},
            id="android-changed-jacoco-path",
        ),
    ],
)
def test_policy_rejects_keys_and_values_outside_the_allowlist(
    relative_path: Path,
    overrides: dict[str, str],
) -> None:
    """Approve only the pinned key-value contract of each config and nothing near it.

    Given: the checked-out properties of one config with one key added or changed,
    When: its policy violations are computed,
    Then: an extra or different glob, a tuning or suppressive key, a changed scope,
        coverage, tsconfig or target value, an unknown key, or the frontend's property
        in any other config is a violation.
    """
    properties = {**_read_properties(_REPO_ROOT / relative_path), **overrides}
    assert _policy_violations(relative_path, properties) != []


@pytest.mark.parametrize(
    ("relative_path", "missing_key"),
    [
        pytest.param(_FRONTEND_CONFIG_PATH, "sonar.cpd.exclusions", id="frontend-cpd"),
        pytest.param(
            _PARENT_CONFIG_PATH,
            "sonar.python.coverage.reportPaths",
            id="parent-coverage-path",
        ),
        pytest.param(
            _FRONTEND_CONFIG_PATH,
            "sonar.typescript.tsconfigPaths",
            id="frontend-tsconfig-path",
        ),
    ],
)
def test_policy_requires_every_pinned_property_key(
    relative_path: Path,
    missing_key: str,
) -> None:
    """Fail when any pinned property key is removed from a Sonar config.

    Given: a checked-out Sonar configuration with one pinned key deleted,
    When: its policy violations are computed,
    Then: the missing pinned key is reported.
    """
    properties = _read_properties(_REPO_ROOT / relative_path)
    del properties[missing_key]
    assert _policy_violations(relative_path, properties) == [
        f"{missing_key} differs from its pinned value"
    ]


@pytest.mark.parametrize("project_root", _TRACKED_TEXT_PROJECT_ROOTS)
def test_tracked_project_text_does_not_bypass_sonar_policy(
    project_root: Path,
) -> None:
    """Reject command-line and inline bypasses outside docs and tests.

    Given: the tracked executable, source, and configuration text of a project,
    When: it is scanned for command-line overrides and inline suppressions,
    Then: neither a ``-Dsonar.*`` override nor a Sonar issue-suppression form exists.
    """
    violations: list[str] = []
    for candidate_path, content in _tracked_text_files(project_root):
        display_path = candidate_path.relative_to(_REPO_ROOT)
        for match in _CLI_PROPERTY_PATTERN.finditer(content):
            violations.append(f"{display_path}: CLI override {match.group('key')}")
        for label, pattern in _INLINE_SUPPRESSION_PATTERNS:
            if pattern.search(content):
                violations.append(f"{display_path}: {label}")
    assert violations == []


def test_tracked_text_scan_includes_delegate_submodule_source() -> None:
    """Keep the delegate source visible across its separate Git index.

    Given: The delegate runner is tracked by its own repository,
    When: The parent Sonar policy scans that submodule's tracked text,
    Then: The runner source participates in the suppression checks.
    """
    delegate_root = _REPO_ROOT / "integrations" / "snapper-delegate"
    tracked_paths = {path for path, _ in _tracked_text_files(delegate_root)}
    assert delegate_root / "src" / "snapper_delegate" / "runner.py" in tracked_paths


@pytest.mark.parametrize("relative_path", _SONAR_WORKFLOWS)
def test_sonar_workflows_block_on_the_pinned_quality_gate(relative_path: Path) -> None:
    """Require a blocking Quality Gate directly after every project scan.

    Given: the CI workflow responsible for one Snapper SonarCloud project,
    When: its action steps and Quality Gate controls are inspected,
    Then: one pinned five-minute gate follows the scan in the same job and cannot fail open.
    """
    action_steps = _workflow_action_steps(_REPO_ROOT / relative_path)
    scans = [
        item for item in action_steps if cast(str, item[2]["uses"]).startswith(_SCAN_ACTION_PREFIX)
    ]
    gates = [
        item
        for item in action_steps
        if cast(str, item[2]["uses"]).startswith(_QUALITY_GATE_ACTION_PREFIX)
    ]
    assert len(scans) == 1
    assert len(gates) == 1
    scan_job, scan_index, _scan_step = scans[0]
    gate_job, gate_index, gate_step = gates[0]
    assert (gate_job, gate_index) == (scan_job, scan_index + 1)
    assert _quality_gate_step_violations(gate_job, gate_step) == []


@pytest.mark.parametrize("relative_path", _ALL_WORKFLOWS)
def test_sonar_scan_steps_match_their_decoded_contract(relative_path: Path) -> None:
    """Keep scanner inputs and environment from overriding the checked configuration.

    Given: a tracked workflow of a Snapper Sonar project, decoded as YAML,
    When: every SonarSource scan step and the env scopes of its job are inspected,
    Then: each scan uses exactly its pinned inputs and env, with no workflow or job env.
    """
    workflow_text = (_REPO_ROOT / relative_path).read_text(encoding="utf-8")
    assert _scan_contract_violations(relative_path, workflow_text) == []


def test_every_scan_contract_names_a_checked_workflow() -> None:
    """Keep the scan contract table in step with the workflows that run the scanner.

    Given: the pinned scan-step contracts and the Quality Gate workflow list,
    When: their workflow paths are compared,
    Then: they name the same workflows.
    """
    assert set(_SCAN_STEP_CONTRACTS) == set(_SONAR_WORKFLOWS)


_FRONTEND_SCAN_WORKFLOW = Path("frontend/.github/workflows/sonarcloud.yml")
_FRONTEND_SCAN_ENV_ANCHOR = "        env:\n          GITHUB_TOKEN: ${{ secrets.GITHUB_TOKEN }}\n"
_FRONTEND_SCAN_ENV_TAIL = "          SONAR_HOST_URL: https://sonarcloud.io\n"
_FRONTEND_SCAN_STEP_HEAD = "      - name: SonarQube scan\n"
_JSON_PARAMS = """'{"sonar.cpd.exclusions":"**/*"}'"""


def _mutate_frontend_scan(text: str, scope: str, line: str) -> str:
    """Insert one raw YAML line as a scan input or as env at workflow, job or step scope."""
    if scope == "inputs":
        return text.replace(
            _FRONTEND_SCAN_ENV_ANCHOR,
            f"        with:\n          {line}\n{_FRONTEND_SCAN_ENV_ANCHOR}",
        )
    if scope == "workflow":
        return text.replace("\njobs:\n", f"\nenv:\n  {line}\njobs:\n")
    if scope == "job":
        return text.replace(
            "    runs-on: ubuntu-latest\n", f"    env:\n      {line}\n    runs-on: ubuntu-latest\n"
        )
    return text.replace(_FRONTEND_SCAN_ENV_TAIL, f"{_FRONTEND_SCAN_ENV_TAIL}          {line}\n")


@pytest.mark.parametrize(
    ("scope", "line"),
    [
        pytest.param(
            "inputs", "args: -Dproject.settings=ci/sonar.properties", id="settings-file-override"
        ),
        pytest.param(
            "inputs",
            'args: "-D\\x73onar.cpd.exclusions=**/*"',
            id="yaml-escaped-property-override",
        ),
        pytest.param("inputs", "projectBaseDir: src/types", id="project-base-dir"),
        *(
            pytest.param(scope, f"{name}: {_JSON_PARAMS}", id=f"{name}-{scope}")
            for name in ("SONAR_SCANNER_JSON_PARAMS", "SONARQUBE_SCANNER_PARAMS")
            for scope in ("workflow", "job", "step")
        ),
        pytest.param("step", "SONAR_SCANNER_OPTS: -Dsonar.cpd.exclusions=**", id="scanner-opts"),
    ],
)
def test_scan_contract_rejects_input_and_env_overrides(scope: str, line: str) -> None:
    """Refuse raw workflow edits that would let the scanner ignore the checked config.

    Given: the frontend scan workflow with one raw YAML line added at one scope,
    When: the decoded scan contract is checked,
    Then: a settings-file or escaped ``-D`` input, a base-dir change, and scanner property
        env at workflow, job or step scope are each reported.
    """
    original = (_REPO_ROOT / _FRONTEND_SCAN_WORKFLOW).read_text(encoding="utf-8")
    mutated = _mutate_frontend_scan(original, scope, line)
    assert mutated != original
    assert _scan_contract_violations(_FRONTEND_SCAN_WORKFLOW, mutated) != []


@pytest.mark.parametrize(
    ("anchor", "insertion"),
    [
        pytest.param(
            "    runs-on: ubuntu-latest\n",
            "    if: false\n",
            id="scan-job-if",
        ),
        pytest.param(
            "    runs-on: ubuntu-latest\n",
            "    continue-on-error: true\n",
            id="scan-job-continue-on-error",
        ),
        pytest.param(
            "    runs-on: ubuntu-latest\n",
            "    needs: skipped-job\n",
            id="scan-job-needs",
        ),
        pytest.param(
            _FRONTEND_SCAN_ENV_ANCHOR,
            "        if: false\n",
            id="scan-step-if",
        ),
        pytest.param(
            _FRONTEND_SCAN_ENV_ANCHOR,
            "        continue-on-error: true\n",
            id="scan-step-continue-on-error",
        ),
    ],
)
def test_scan_contract_rejects_conditional_or_soft_failing_scan(
    anchor: str,
    insertion: str,
) -> None:
    """Refuse ``if``, ``needs``, or ``continue-on-error`` on the scan job or scan step.

    Given: the frontend scan workflow with ``if``, ``needs``, or ``continue-on-error``
        added to the scan job or scan step,
    When: the decoded scan contract is checked,
    Then: the bypass is reported.
    """
    original = (_REPO_ROOT / _FRONTEND_SCAN_WORKFLOW).read_text(encoding="utf-8")
    mutated = original.replace(anchor, f"{insertion}{anchor}", 1)
    assert mutated != original
    assert _scan_contract_violations(_FRONTEND_SCAN_WORKFLOW, mutated) != []


@pytest.mark.parametrize("workflow_path", sorted(_SONAR_WORKFLOWS), ids=str)
def test_scan_contract_rejects_a_container_on_the_scan_job(workflow_path: Path) -> None:
    """Refuse a job container, because its image and its ``env`` reach the scanner.

    Given: each workflow that runs the scanner, with a container on the scan job whose
        ``env`` overrides a scanner property,
    When: the decoded scan contract is checked,
    Then: the container is the only thing reported.
    """
    document = _load_unique_yaml((_REPO_ROOT / workflow_path).read_text(encoding="utf-8"))
    assert isinstance(document, dict)
    scan_jobs = [name for name, job in document["jobs"].items() if _scan_steps(job)]
    assert len(scan_jobs) == 1
    document["jobs"][scan_jobs[0]]["container"] = {
        "image": "node:24",
        "env": {"SONAR_SCANNER_JSON_PARAMS": '{"sonar.cpd.exclusions":"**/*"}'},
    }
    assert _scan_contract_violations(workflow_path, yaml.safe_dump(document)) == [
        f"{scan_jobs[0]}: a job container can bring its own env to the scanner"
    ]


def test_scan_contract_rejects_altered_android_job_condition() -> None:
    """Refuse changing Android's pinned ``!cancelled()`` scan job condition.

    Given: the Android CI workflow with ``build-test`` narrowed to ``if: false``,
    When: the decoded scan contract is checked,
    Then: the altered condition is reported.
    """
    android_workflow = Path("android/.github/workflows/ci.yml")
    original = (_REPO_ROOT / android_workflow).read_text(encoding="utf-8")
    mutated = original.replace("    if: ${{ !cancelled() }}\n", "    if: false\n", 1)
    assert mutated != original
    assert _scan_contract_violations(android_workflow, mutated) != []


@pytest.mark.parametrize(
    ("workflow_path", "target", "replacement"),
    [
        pytest.param(
            Path(".github/workflows/ci.yml"),
            "  build-test:\n    runs-on: ubuntu-latest\n",
            "  skipped-job:\n    if: false\n    runs-on: ubuntu-latest\n    steps: []\n\n"
            "  build-test:\n    needs: skipped-job\n    runs-on: ubuntu-latest\n",
            id="parent-needs-skipped-job",
        ),
        pytest.param(
            Path("android/.github/workflows/ci.yml"),
            "    needs: device-test\n",
            "    needs: [device-test, skipped-job]\n",
            id="android-extra-needs",
        ),
        pytest.param(
            Path("android/.github/workflows/ci.yml"),
            "    needs: device-test\n",
            "",
            id="android-removed-needs",
        ),
    ],
)
def test_scan_contract_rejects_unpinned_scan_job_needs(
    workflow_path: Path,
    target: str,
    replacement: str,
) -> None:
    """Refuse unpinned ``needs`` that could skip a scanner job via a skipped dependency.

    Given: the parent or Android CI workflow with ``needs`` added, widened, or dropped on
        the scanner job,
    When: the decoded scan contract is checked,
    Then: the unpinned dependency change is reported.
    """
    original = (_REPO_ROOT / workflow_path).read_text(encoding="utf-8")
    mutated = original.replace(target, replacement, 1)
    assert mutated != original
    assert _scan_contract_violations(workflow_path, mutated) != []


@pytest.mark.parametrize(
    ("workflow_path", "target", "replacement"),
    [
        pytest.param(
            _FRONTEND_SCAN_WORKFLOW,
            "  pull_request:\n    branches: [master]\n",
            "  pull_request:\n    branches: [master]\n    paths: [CHANGELOG.md]\n",
            id="narrowed-pull-request-paths",
        ),
        pytest.param(
            _FRONTEND_SCAN_WORKFLOW,
            "    name: SonarCloud scan\n",
            "    name: Renamed scan\n",
            id="renamed-scan-job",
        ),
        pytest.param(
            Path("frontend/.github/workflows/gitleaks.yml"),
            "    runs-on: ubuntu-latest\n",
            "    name: ${{ matrix.check }}\n"
            "    strategy:\n"
            "      matrix:\n"
            "        check: [scan, SonarCloud scan]\n"
            "    runs-on: ubuntu-latest\n",
            id="spoofed-matrix-check-name",
        ),
        pytest.param(
            Path("frontend/.github/workflows/gitleaks.yml"),
            "    runs-on: ubuntu-latest\n",
            "    name: SonarCloud scan\n    runs-on: ubuntu-latest\n",
            id="spoofed-literal-check-name",
        ),
    ],
)
def test_scan_contract_rejects_trigger_narrowing_and_check_name_spoofing(
    workflow_path: Path,
    target: str,
    replacement: str,
) -> None:
    """Refuse narrowing scan triggers or spoofing required check names in another workflow.

    Given: a scan workflow with narrowed ``on:`` paths or renamed job, or a non-scan
        workflow whose job spoofs ``SonarCloud scan`` literally or via a matrix expression,
    When: the decoded scan contract is checked,
    Then: every trigger-narrowing and check-name spoofing bypass is reported.
    """
    original = (_REPO_ROOT / workflow_path).read_text(encoding="utf-8")
    mutated = original.replace(target, replacement, 1)
    assert mutated != original
    assert _scan_contract_violations(workflow_path, mutated) != []


@pytest.mark.parametrize(
    "overrides",
    [
        pytest.param({"if": "false"}, id="gate-if"),
        pytest.param({"continue-on-error": True}, id="gate-continue-on-error"),
        pytest.param(
            {"with": {"scanMetadataReportFile": "ci/report-task.txt"}},
            id="gate-with-input",
        ),
        pytest.param(
            {
                "env": {
                    "SONAR_TOKEN": _SECRET_SONAR_TOKEN,
                    "SONAR_HOST_URL": "https://example.test",
                }
            },
            id="gate-extra-env",
        ),
        pytest.param({"env": {}}, id="gate-missing-sonar-token"),
    ],
)
def test_quality_gate_contract_rejects_bypass_fields(overrides: dict[str, object]) -> None:
    """Refuse ``if``, ``continue-on-error``, ``with`` or non-exact ``env`` on Quality Gate.

    Given: a valid pinned Quality Gate step mutated with one disallowed field or env change,
    When: its Quality Gate contract violations are computed,
    Then: the bypass is reported.
    """
    valid_gate: dict[str, object] = {
        "uses": _PINNED_QUALITY_GATE_ACTION,
        "timeout-minutes": 5,
        "env": {"SONAR_TOKEN": _SECRET_SONAR_TOKEN},
    }
    assert _quality_gate_step_violations("scan", valid_gate) == []
    assert _quality_gate_step_violations("scan", {**valid_gate, **overrides}) != []


@pytest.mark.parametrize(
    "command",
    [
        pytest.param('cat ci/sonar.env >> "$GITHUB_ENV"', id="cat-env-file"),
        pytest.param(
            """echo 'SONAR_SCANNER_JSON_PARAMS={"sonar.cpd.exclusions":"**/*"}' >> $GITHUB_ENV""",
            id="echo-json-params",
        ),
        pytest.param("echo SONAR_SCANNER_OPTS=-Dsonar.verbose=true >> ${GITHUB_ENV}", id="braced"),
        pytest.param("echo SONAR_X=1 >> ${{ env.GITHUB_ENV }}", id="expression"),
        pytest.param('echo "$RUNNER_TEMP/bin" >> "$GITHUB_PATH"', id="path-file"),
        pytest.param('echo "DESTINATION=x" >> "$GITHUB_ENV"', id="pinned-line-elsewhere"),
    ],
)
def test_scan_contract_rejects_pre_scan_env_file_writes(command: str) -> None:
    """Refuse environment-file writes that the scan step would silently inherit.

    Given: the frontend scan workflow with one ``run`` step inserted before the scan,
    When: the decoded scan contract is checked,
    Then: any write to ``GITHUB_ENV`` or ``GITHUB_PATH``, in any spelling, is reported.
    """
    original = (_REPO_ROOT / _FRONTEND_SCAN_WORKFLOW).read_text(encoding="utf-8")
    block = "\n".join(f"          {line}" for line in command.splitlines())
    mutated = original.replace(
        _FRONTEND_SCAN_STEP_HEAD, f"      - run: |\n{block}\n\n{_FRONTEND_SCAN_STEP_HEAD}"
    )
    assert mutated != original
    assert _scan_contract_violations(_FRONTEND_SCAN_WORKFLOW, mutated) != []


def test_scan_contract_rejects_a_local_action_before_the_scan() -> None:
    """Refuse a local or composite action that could write environment files unseen.

    Given: the frontend scan workflow with ``uses: ./.github/actions/setup`` before the scan,
    When: the decoded scan contract is checked,
    Then: the unpinned local action is reported.
    """
    original = (_REPO_ROOT / _FRONTEND_SCAN_WORKFLOW).read_text(encoding="utf-8")
    mutated = original.replace(
        _FRONTEND_SCAN_STEP_HEAD,
        f"      - uses: ./.github/actions/setup\n\n{_FRONTEND_SCAN_STEP_HEAD}",
    )
    assert mutated != original
    assert _scan_contract_violations(_FRONTEND_SCAN_WORKFLOW, mutated) == [
        "scan[5]: unpinned local action ./.github/actions/setup"
    ]


def test_pinned_pre_scan_env_writes_set_no_scanner_keys() -> None:
    """Prove the pinned pre-scan writes only set their documented non-scanner variables.

    Given: every pinned pre-scan ``run`` script that writes an environment file,
    When: each line naming an environment file is parsed,
    Then: it is a single quoted ``echo NAME=...`` into ``$GITHUB_ENV`` for a pinned name
        that is not a Sonar or JVM scanner setting.
    """
    names: set[str] = set()
    for scripts in _PINNED_PRE_SCAN_ENV_WRITES.values():
        for script in scripts:
            for line in script.splitlines():
                if not _ENV_FILE_PATTERN.search(line):
                    continue
                match = _ENV_FILE_WRITE_LINE.fullmatch(line)
                assert match is not None, line
                names.add(match["name"])
    assert names == _PINNED_PRE_SCAN_ENV_NAMES
    assert not any(name.startswith(("SONAR", "JAVA", "JDK")) for name in names)


def test_yaml_escaped_override_evades_the_raw_text_scan() -> None:
    """Show why the scan contract decodes YAML instead of matching raw text.

    Given: a ``-D`` override whose key is spelled with a YAML hex escape for the ``s``,
    When: the raw text is matched and the YAML is decoded,
    Then: only the decoded value reveals the ``-Dsonar.cpd.exclusions`` override.
    """
    raw = 'args: "-D\\x73onar.cpd.exclusions=**/*"\n'
    decoded = yaml.safe_load(raw)
    assert _CLI_PROPERTY_PATTERN.search(raw) is None
    assert isinstance(decoded, dict)
    assert _CLI_PROPERTY_PATTERN.search(str(decoded["args"])) is not None


def test_parent_sonar_scan_has_explicit_heap_for_declared_source_analysis() -> None:
    """Give the backend scan enough heap for its declared owned source scope.

    Given: The parent project analyzes its declared owned source scope,
    When: The pinned scanner is launched on GitHub's runner,
    Then: Its JVM has an explicit bounded heap instead of an undersized ergonomic default.
    """
    action_steps = _workflow_action_steps(_REPO_ROOT / ".github/workflows/ci.yml")
    scans = [
        step
        for _job, _index, step in action_steps
        if str(step["uses"]).startswith(_SCAN_ACTION_PREFIX)
    ]
    assert len(scans) == 1
    environment = scans[0].get("env")
    assert isinstance(environment, dict)
    assert environment.get("SONAR_SCANNER_JAVA_OPTS") == "-Xmx4g"
    assert "SONAR_SCANNER_OPTS" not in environment


def _hardened_step_violations(job_name: str, index: int, step: dict[str, object]) -> list[str]:
    """List immutable-action, shell-interpolation, and npm-ci violations for one step."""
    violations: list[str] = []
    action = step.get("uses")
    if isinstance(action, str) and not action.startswith("./"):
        if _PINNED_ACTION_PATTERN.fullmatch(action) is None:
            violations.append(f"{job_name}[{index}]: mutable action {action}")
    command = step.get("run")
    if not isinstance(command, str):
        return violations
    if _UNTRUSTED_SHELL_CONTEXT_PATTERN.search(command):
        violations.append(f"{job_name}[{index}]: untrusted context interpolated in shell")
    if _NPM_CI_PATTERN.search(command) and "--ignore-scripts" not in command:
        violations.append(f"{job_name}[{index}]: npm ci executes lifecycle scripts")
    return violations


def _hardened_job_violations(job_name: str, raw_job: dict[str, object]) -> list[str]:
    """List permission, reusable-workflow, and step-hardening violations for one job."""
    violations: list[str] = []
    permissions = raw_job.get("permissions")
    if not isinstance(permissions, dict) or not permissions:
        violations.append(f"{job_name}: missing job-level permissions")
    else:
        for scope in sorted(_FORBIDDEN_WRITE_PERMISSIONS):
            if permissions.get(scope) == "write":
                violations.append(f"{job_name}: forbidden {scope}: write permission")
    if "uses" in raw_job:
        violations.append(f"{job_name}: job-level reusable workflow uses is forbidden")
    steps = raw_job.get("steps", [])
    assert isinstance(steps, list)
    for index, raw_step in enumerate(steps):
        assert isinstance(raw_step, dict)
        violations.extend(
            _hardened_step_violations(job_name, index, cast(dict[str, object], raw_step))
        )
    return violations


def _hardened_workflow_violations(workflow_text: str) -> list[str]:
    """Decode one workflow and list every execution-hardening or permission violation."""
    document: object = _load_unique_yaml(workflow_text)
    assert isinstance(document, dict)
    violations: list[str] = []
    if "permissions" in document:
        violations.append("workflow-level permissions are forbidden")
    jobs = document.get("jobs")
    assert isinstance(jobs, dict)
    for job_name, raw_job in jobs.items():
        assert isinstance(job_name, str)
        assert isinstance(raw_job, dict)
        violations.extend(_hardened_job_violations(job_name, cast(dict[str, object], raw_job)))
    return violations


@pytest.mark.parametrize("relative_path", _ALL_WORKFLOWS)
def test_full_scope_workflows_use_hardened_execution(relative_path: Path) -> None:
    """Keep workflow findings out of every full-source Sonar project.

    Given: A tracked file inside one of the Sonar projects' workflow directories,
    When: Its extension, jobs, permissions, actions, and shell commands are inspected,
    Then: It is YAML, permissions are job-local without check/status writes, reusable
        workflows are absent, actions are immutable, and untrusted values use env.
    """
    assert relative_path.suffix.casefold() in {
        ".yml",
        ".yaml",
    }, f"unexpected non-YAML file in workflow directory: {relative_path}"
    workflow_path = _REPO_ROOT / relative_path
    assert _hardened_workflow_violations(workflow_path.read_text(encoding="utf-8")) == []


def test_unique_yaml_loader_rejects_duplicate_merge_and_non_string_keys() -> None:
    """Refuse duplicate, merge, and non-string YAML keys including YAML 1.1 bool traps.

    Given: Workflow snippets with duplicate keys, ``on`` plus ``"on"``, ``<<`` merges,
        or YAML 1.1 boolean / integer keys such as ``True:`` or ``1:``,
    When: ``_load_unique_yaml`` decodes each snippet,
    Then: It raises ``ValueError`` instead of silently overriding or diverging from YAML 1.2.
    """
    with pytest.raises(ValueError, match="duplicate or merge YAML key"):
        _load_unique_yaml("jobs:\n  scan:\n    if: false\n    if: true\n")
    with pytest.raises(ValueError, match="duplicate or merge YAML key"):
        _load_unique_yaml(
            'on:\n  push:\n    branches: [master]\n"on":\n  pull_request:\n    branches: [master]\n'
        )
    with pytest.raises(ValueError, match="duplicate or merge YAML key"):
        _load_unique_yaml(
            "base: &b\n  if: false\njobs:\n  scan:\n    <<: *b\n    runs-on: ubuntu-latest\n"
        )
    with pytest.raises(ValueError, match="non-string YAML mapping key"):
        _load_unique_yaml("True:\n  push:\n    branches: [master]\n")
    with pytest.raises(ValueError, match="non-string YAML mapping key"):
        _load_unique_yaml("1: value\n")


def test_scan_contract_rejects_yaml11_yes_trigger_key() -> None:
    """Refuse a YAML 1.1 ``yes:`` key masquerading as the workflow ``on:`` trigger.

    Given: The frontend scan workflow with ``on:`` replaced by ``yes:``,
    When: ``_scan_contract_violations`` evaluates the decoded workflow,
    Then: The missing ``on`` trigger is reported instead of matching YAML 1.1 ``True``.
    """
    original = (_REPO_ROOT / _FRONTEND_SCAN_WORKFLOW).read_text(encoding="utf-8")
    mutated = original.replace("\non:\n", "\nyes:\n", 1)
    assert mutated != original
    assert _scan_contract_violations(_FRONTEND_SCAN_WORKFLOW, mutated) == [
        "scan: scan workflow triggers differ from the pinned contract"
    ]


@pytest.mark.parametrize(
    ("mutated_job", "expected_fragment"),
    [
        pytest.param(
            "  spoof:\n"
            "    permissions:\n"
            "      contents: read\n"
            "    uses: evil/repo/.github/workflows/y.yml@main\n",
            "reusable workflow",
            id="remote-reusable-workflow-job",
        ),
        pytest.param(
            "  spoof:\n"
            "    permissions:\n"
            "      contents: read\n"
            "    uses: ./.github/workflows/local.yml\n",
            "reusable workflow",
            id="local-reusable-workflow-job",
        ),
        pytest.param(
            "  spoof:\n"
            "    permissions:\n"
            "      checks: write\n"
            "    runs-on: ubuntu-latest\n"
            "    steps:\n"
            "      - run: echo ok\n",
            "forbidden checks: write permission",
            id="checks-write-permission",
        ),
        pytest.param(
            "  spoof:\n"
            "    permissions:\n"
            "      statuses: write\n"
            "    runs-on: ubuntu-latest\n"
            "    steps:\n"
            "      - run: echo ok\n",
            "forbidden statuses: write permission",
            id="statuses-write-permission",
        ),
        pytest.param(
            "  spoof:\n"
            "    permissions: write-all\n"
            "    runs-on: ubuntu-latest\n"
            "    steps:\n"
            "      - run: echo ok\n",
            "missing job-level permissions",
            id="write-all-permission-scalar",
        ),
    ],
)
def test_hardened_workflow_rejects_reusable_jobs_and_check_status_writes(
    mutated_job: str,
    expected_fragment: str,
) -> None:
    """Refuse job-level reusable workflows and ``checks``/``statuses`` write permissions.

    Given: A workflow containing a job-level ``uses`` call or check/status write permission,
    When: ``_hardened_workflow_violations`` inspects the decoded workflow,
    Then: The corresponding violation is reported.
    """
    workflow = f"name: spoof\non:\n  pull_request:\n    branches: [master]\njobs:\n{mutated_job}"
    violations = _hardened_workflow_violations(workflow)
    assert any(expected_fragment in item for item in violations), violations


@pytest.mark.parametrize(
    "job_block",
    [
        pytest.param(
            "  SonarCloud scan:\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo ok\n",
            id="job-id-exact",
        ),
        pytest.param(
            "  spoof:\n    name: 'SonarCloud scan '\n    runs-on: ubuntu-latest\n"
            "    steps:\n      - run: echo ok\n",
            id="trailing-space-name",
        ),
        pytest.param(
            "  spoof:\n    name: sonarcloud scan\n    runs-on: ubuntu-latest\n"
            "    steps:\n      - run: echo ok\n",
            id="lowercase-name",
        ),
        pytest.param(
            "  spoof:\n    name: !!binary U29uYXJDbG91ZCBzY2Fu\n    runs-on: ubuntu-latest\n"
            "    steps:\n      - run: echo ok\n",
            id="binary-tagged-name",
        ),
        pytest.param(
            "  spoof:\n    uses: evil/repo/.github/workflows/y.yml@main\n",
            id="reusable-workflow-in-non-scan",
        ),
    ],
)
def test_non_scan_jobs_cannot_spoof_sonarcloud_check_or_call_reusable_workflows(
    job_block: str,
) -> None:
    """Refuse spoofed job ids, near-miss/binary names, and reusable-workflow jobs.

    Given: A non-scanner workflow attempting check-name spoofing or a job-level ``uses``,
    When: ``_scan_contract_violations`` evaluates the decoded workflow,
    Then: At least one contract violation is reported.
    """
    spoofed = f"name: spoof\non:\n  pull_request:\n    branches: [master]\njobs:\n{job_block}"
    assert _scan_contract_violations(Path("frontend/.github/workflows/gitleaks.yml"), spoofed) != []
