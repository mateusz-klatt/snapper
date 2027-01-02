"""Smoke tests for the unified Dockerfile.

After the unified build merged the per-mode `docker/Dockerfile.egress` into
the root `Dockerfile`, these tests lock the structural invariants that
keep both monolith and sidecar modes working from one image:

- The old per-mode Dockerfile is GONE (guard against re-creation).
- The runtime stage installs every dep both modes need (the union).
- The runtime stage sets ``USER snapper`` as the default secure user.
- The runtime stage exports ``SERVER_HOST=0.0.0.0`` (without it,
  ``snapper server`` falls back to 127.0.0.1 and the compose port
  publish becomes unreachable from the host).
- The runtime stage's ENTRYPOINT is ``["snapper"]`` and CMD is
  ``["server"]`` so the default container runs the monolith;
  sidecar overrides CMD via compose to ``["egress"]``.
"""

import re
from pathlib import Path
from typing import Final

_REPO_ROOT: Final[Path] = Path(__file__).resolve().parent.parent.parent
_DOCKERFILE: Final[Path] = _REPO_ROOT / "Dockerfile"
_DOCKERIGNORE: Final[Path] = _REPO_ROOT / ".dockerignore"
_POETRY_LOCK: Final[Path] = _REPO_ROOT / "poetry.lock"
_DEVELOPMENT_DOC: Final[Path] = _REPO_ROOT / "docs" / "development.md"
_LEGACY_EGRESS_DOCKERFILE: Final[Path] = _REPO_ROOT / "docker" / "Dockerfile.egress"
_DELEGATE_SOURCE: Final[Path] = (
    _REPO_ROOT / "integrations" / "snapper-delegate" / "src" / "snapper_delegate"
)


def _runtime_stage_lines() -> list[str]:
    """Return the lines belonging to the ``runtime`` build stage.

    The unified Dockerfile carries multiple ``FROM ... AS <name>``
    stages: ``ui-build``, ``py-build``, ``runtime`` (the snapper Python
    runtime that serves the REST + WS surface, runs the egress
    sidecar, etc.), and ``web-runtime`` (the Caddy nginx image that
    serves the React dashboard as a separate container). Tests
    against the snapper runtime layer match the ``runtime`` stage
    explicitly by name so the harness keeps working when additional
    stages land at the end of the file.
    """
    text = _DOCKERFILE.read_text()
    runtime_marker = "FROM python:3.14-slim AS runtime"
    start = text.find(runtime_marker)
    assert start != -1, f"Dockerfile must contain `{runtime_marker}` stage"
    next_from = text.find("\nFROM ", start + len(runtime_marker))
    runtime_block = text[start:next_from] if next_from != -1 else text[start:]
    return runtime_block.splitlines()


def _py_build_stage_instructions() -> list[str]:
    """Return each instruction of the ``py-build`` stage on one line.

    The stage installs the locked dependencies and the project wheel into
    ``/opt/appenv``. Comment lines are dropped, continuation lines are
    joined and every run of whitespace becomes one space, so a test reads
    what the build executes: prose that mentions a command cannot satisfy
    it, and a different line break cannot fail it.
    """
    text = _DOCKERFILE.read_text(encoding="utf-8")
    build_marker = "FROM python:3.14-slim AS py-build"
    start = text.find(build_marker)
    assert start != -1, f"Dockerfile must contain `{build_marker}` stage"
    next_from = text.find("\nFROM ", start + len(build_marker))
    build_block = text[start:next_from] if next_from != -1 else text[start:]
    executed = [line for line in build_block.splitlines() if not line.lstrip().startswith("#")]
    joined = "\n".join(executed).replace("\\\n", " ")
    return [" ".join(line.split()) for line in joined.splitlines() if line.strip()]


def test_dockerfile_exists() -> None:
    """Spec — single Dockerfile at repo root.

    Given the unified Dockerfile,
    When inspecting the repo root,
    Then `Dockerfile` exists.
    """
    assert _DOCKERFILE.exists()
    assert _DOCKERFILE.is_file()


def test_legacy_egress_dockerfile_is_gone() -> None:
    """Spec — `docker/Dockerfile.egress` is removed.

    Given the unified Dockerfile replaces the per-mode sidecar Dockerfile,
    When inspecting the repo,
    Then `docker/Dockerfile.egress` does NOT exist. Guard against
        accidental re-creation that would re-introduce the Docker
        Hub 1-private-repo problem.
    """
    assert not _LEGACY_EGRESS_DOCKERFILE.exists(), (
        f"{_LEGACY_EGRESS_DOCKERFILE} must NOT exist under the unified Dockerfile; "
        "the unified Dockerfile at repo root replaces it."
    )


def test_runtime_stage_installs_iproute2_and_wireguard_tools() -> None:
    """Spec — runtime apt-install line includes sidecar's deps.

    Given the unified Dockerfile runtime stage,
    When scanning its package list,
    Then `iproute2` and `wireguard-tools` are present so the sidecar
        can configure policy routing and the operator can run
        `wg show` for diagnostics.
    """
    runtime = _runtime_stage_lines()
    blob = "\n".join(runtime)
    assert "iproute2" in blob, "runtime stage must install iproute2"
    assert "wireguard-tools" in blob, "runtime stage must install wireguard-tools"


def test_runtime_stage_installs_monolith_deps() -> None:
    """Spec — runtime stage keeps every monolith dep.

    Given the unified Dockerfile runtime stage,
    When scanning its package list,
    Then `ca-certificates` (TLS), `curl` (HEALTHCHECK), and
        `unixodbc` (ODBC drivers) all survive the merge from the
        pre-unification main Dockerfile.
    """
    runtime = _runtime_stage_lines()
    blob = "\n".join(runtime)
    assert "ca-certificates" in blob
    assert "curl" in blob
    assert "unixodbc" in blob


def test_runtime_stage_sets_server_host_zero_zero_zero_zero() -> None:
    """Spec — `SERVER_HOST=0.0.0.0` is in the runtime ENV block.

    Given the unified Dockerfile runtime stage,
    When inspecting the ENV directive,
    Then `SERVER_HOST=0.0.0.0` is present so `snapper server` binds
        0.0.0.0 (otherwise the compose `127.0.0.1:8000:8000` publish
        becomes unreachable from the host).
    """
    runtime = _runtime_stage_lines()
    blob = "\n".join(runtime)
    assert "SERVER_HOST=0.0.0.0" in blob, (
        "runtime stage ENV must export SERVER_HOST=0.0.0.0 so "
        "`snapper server` binds 0.0.0.0 (otherwise the compose port "
        "publish is unreachable)."
    )


def test_runtime_stage_default_user_is_snapper() -> None:
    """Spec — runtime stage USER directive is `snapper` (UID 888).

    Given the unified Dockerfile runtime stage,
    When inspecting the final USER directive,
    Then it is `USER snapper`. Monolith inherits this secure default;
        sidecar overrides via compose `user: "0:0"` because kernel WG
        syscalls need root.
    """
    runtime = _runtime_stage_lines()
    user_lines = [line for line in runtime if line.strip().startswith("USER ")]
    assert user_lines, "runtime stage must declare USER"
    assert (
        user_lines[-1].strip() == "USER snapper"
    ), f"runtime stage USER must be 'snapper', got {user_lines[-1].strip()!r}"


def test_runtime_stage_entrypoint_is_snapper() -> None:
    """Spec — ENTRYPOINT is `["snapper"]`.

    Given the unified Dockerfile runtime stage,
    When inspecting the ENTRYPOINT directive,
    Then it is `["snapper"]`. Combined with `CMD ["server"]` the
        default invocation is `snapper server` (monolith); sidecar
        overrides CMD via compose to `["egress"]` for `snapper egress`
        (the egress CLI subcommand).
    """
    runtime = _runtime_stage_lines()
    entrypoint_lines = [line for line in runtime if line.strip().startswith("ENTRYPOINT")]
    assert entrypoint_lines, "runtime stage must declare ENTRYPOINT"
    assert '["snapper"]' in entrypoint_lines[-1]


def test_runtime_stage_default_cmd_is_server() -> None:
    """Spec — CMD is `["server"]` (default monolith dispatch).

    Given the unified Dockerfile runtime stage,
    When inspecting the CMD directive,
    Then it is `["server"]`. Sidecar overrides via compose to
        `["egress"]`.
    """
    runtime = _runtime_stage_lines()
    cmd_lines = [line for line in runtime if line.strip().startswith("CMD") and "[" in line]
    assert cmd_lines, "runtime stage must declare CMD"
    assert '["server"]' in cmd_lines[-1]


def test_runtime_stage_exposes_both_ports() -> None:
    """Spec — runtime EXPOSE declares both 8000 (monolith) and 8081 (sidecar).

    Given the unified Dockerfile runtime stage,
    When inspecting the EXPOSE directive,
    Then both `8000` and `8081` are declared at the image level so
        either mode can bind without compose having to redeclare.
    """
    runtime = _runtime_stage_lines()
    expose_lines = [line for line in runtime if line.strip().startswith("EXPOSE")]
    assert expose_lines, "runtime stage must declare EXPOSE"
    expose_blob = " ".join(expose_lines)
    assert "8000" in expose_blob
    assert "8081" in expose_blob


def test_runtime_stage_bakes_delegate_integration_source() -> None:
    """Spec — the runner-only package is present in the unified runtime.

    Given: The local delegate integration and the runtime Docker stage,
    When: Build-context packaging is inspected,
    Then: The source package exists and is copied to its stable image path.
    """
    assert (_DELEGATE_SOURCE / "pid1.py").is_file()
    assert (_DELEGATE_SOURCE / "registration.py").is_file()
    assert (_DELEGATE_SOURCE / "runner.py").is_file()
    runtime = "\n".join(_runtime_stage_lines())
    assert "COPY integrations/snapper-delegate/src ./integrations/snapper-delegate/src" in runtime
    assert "mkdir -p /app/data/log/delegate/model" in runtime
    assert "chown -R snapper:snapper /app/data" in runtime


def test_runtime_public_files_are_readable_after_a_private_checkout() -> None:
    """Keep local checkout modes from breaking the non-root runtime.

    Given: The builder checked out files as 0600 and directories as 0700.
    When: The final stage copies public configuration, migrations and delegate code.
    Then: The image grants read and traversal permission before switching to snapper.
    """
    runtime = "\n".join(_runtime_stage_lines())
    copied = runtime.rindex("COPY ")
    user = runtime.index("USER snapper", copied)
    setup = runtime[copied:user]
    assert "chmod 0644 LICENSE NOTICE alembic.ini /etc/caddy/Caddyfile" in setup
    assert (
        "chmod -R u=rwX,go=rX /app/src/snapper/data/migrations /app/integrations/snapper-delegate/src"
        in setup
    )
    assert "chown -R snapper:snapper /app/data" in setup
    assert "test -r alembic.ini" in runtime[user:]
    assert "test -r /etc/caddy/Caddyfile" in runtime[user:]
    assert "test -r src/snapper/data/migrations/env.py" in runtime[user:]
    assert "test -r src/snapper/data/migrations/versions/0001_init.py" in runtime[user:]
    assert "test -r integrations/snapper-delegate/src/snapper_delegate/pid1.py" in runtime[user:]


def test_docker_build_context_does_not_exclude_delegate_source() -> None:
    """Spec — Docker ignore rules preserve the baked integration.

    Given: The root Docker build context and its ignore rules,
    When: Delegate-related exclusion patterns are inspected,
    Then: No active rule removes the integration directory from the context.
    """
    active_rules = [
        line.strip()
        for line in _DOCKERIGNORE.read_text(encoding="utf-8").splitlines()
        if line.strip() and not line.lstrip().startswith("#")
    ]
    forbidden_rules = {
        "integrations/",
        "integrations/*",
        "integrations/**",
        "integrations/snapper-delegate/",
        "integrations/snapper-delegate/**",
        "**/snapper-delegate/**",
    }
    assert forbidden_rules.isdisjoint(active_rules)


def test_docker_context_allows_only_public_build_inputs() -> None:
    """Spec — the Docker context starts with everything excluded.

    A build reads ``Dockerfile.dockerignore`` instead of ``.dockerignore``
    if that file exists, and a rule with ``!`` can bring files back.

    Given: The root context and Docker ignore files,
    When: Docker selects files to send to the builder,
    Then: Only build inputs can enter and local secrets inside them are still excluded.
    """
    rules = [
        line.strip()
        for line in _DOCKERIGNORE.read_text(encoding="utf-8").splitlines()
        if line.strip() and not line.lstrip().startswith("#")
    ]
    assert not _DOCKERFILE.with_name("Dockerfile.dockerignore").exists()
    assert rules[0] == "**"
    allowed = [
        "!README.md",
        "!LICENSE",
        "!NOTICE",
        "!alembic.ini",
        "!pyproject.toml",
        "!poetry.lock",
        "!docker/web/Caddyfile",
        "!frontend/",
        "!src/snapper/",
        "!integrations/snapper-delegate/src/",
    ]
    assert [rule for rule in rules if rule.startswith("!")] == allowed
    assert {
        "proprietary/",
        "data/",
        "**/.env",
        "**/.env.*",
        "**/prod.toml",
        "**/.secrets",
        "**/secrets",
        "**/.ssh",
        "**/*.key",
        "**/*.pem",
        "**/*.ppk",
        "**/*.p12",
        "**/*.pfx",
        "**/*.jks",
        "**/*.keystore",
        "**/id_rsa*",
        "**/id_ed25519*",
    }.issubset(rules[rules.index(allowed[-1]) + 1 :])


def test_dockerfile_transfers_only_reviewed_build_inputs() -> None:
    """Spec — every Docker stage copies only the reviewed inputs and artifacts.

    Given: All stages of the unified Dockerfile,
    When: File transfer instructions are inspected,
    Then: A new COPY or ADD requires review, even in an intermediate stage.
    """
    dockerfile = _DOCKERFILE.read_text(encoding="utf-8")
    assert all(
        "proprietary" not in line.lower()
        for line in dockerfile.splitlines()
        if not line.lstrip().startswith("#")
    )
    transfers = re.findall(
        r"^[ \t]*(?:COPY|ADD)\b[^\r\n]*",
        dockerfile,
        flags=re.IGNORECASE | re.MULTILINE,
    )
    assert transfers == [
        "COPY frontend/package.json frontend/pnpm-lock.yaml frontend/pnpm-workspace.yaml ./frontend/",
        "COPY frontend/patches/ ./frontend/patches/",
        "COPY frontend/ /app/frontend/",
        "COPY pyproject.toml poetry.lock README.md LICENSE NOTICE ./",
        "COPY src/ ./src/",
        "COPY --from=py-build /opt/appenv /opt/appenv",
        "COPY LICENSE NOTICE ./",
        "COPY --from=ui-build /app/frontend/dist ./frontend/dist",
        "COPY --from=ui-build /app/frontend/dist /srv/dist",
        "COPY --from=caddy-source /usr/bin/caddy /usr/bin/caddy",
        "COPY docker/web/Caddyfile /etc/caddy/Caddyfile",
        "COPY alembic.ini ./",
        "COPY src/snapper/data/migrations ./src/snapper/data/migrations",
        "COPY integrations/snapper-delegate/src ./integrations/snapper-delegate/src",
    ]


def _orjson_step(instructions: list[str]) -> str:
    """Return the one instruction of the build stage that names ``orjson``."""
    named = [item for item in instructions if "orjson" in item]
    assert len(named) == 1, "exactly one instruction of the build stage may name orjson"
    return named[0]


def _reviewed_kraken_sdk_version(step: str) -> str:
    """Return the ``python-kraken-sdk`` version that the ``orjson`` step was reviewed for."""
    versions: list[str] = re.findall(r"reviewed = '([^']*)'", step)
    assert len(versions) == 1, "the orjson step must name one reviewed python-kraken-sdk version"
    return versions[0]


def _locked_kraken_sdk_version() -> str:
    """Return the ``python-kraken-sdk`` version that ``poetry.lock`` pins."""
    versions: list[str] = re.findall(
        r'^\[\[package\]\]\nname = "python-kraken-sdk"\nversion = "([^"]+)"$',
        _POETRY_LOCK.read_text(encoding="utf-8"),
        re.MULTILINE,
    )
    assert len(versions) == 1, "poetry.lock must pin python-kraken-sdk exactly once"
    return versions[0]


def test_py_build_stage_removes_orjson_and_proves_nothing_else_is_missing() -> None:
    """Spec — the build stage removes ``orjson`` and proves that nothing else is missing.

    ``orjson`` has open security advisories and no fixed release (issue #906),
    and the image does not need it. Delete this test together with the build
    step when the first fixed release is locked.

    Given: The instructions of the ``py-build`` stage,
    When: The one instruction that names ``orjson`` is inspected,
    Then: It runs after the project install and before ``compileall``.
        ``pip check`` has to pass before ``orjson`` is uninstalled, and one
        interpreter then requires that ``orjson`` cannot be found, that the
        exchange libraries and the Snapper command line still import, and
        that the installed ``python-kraken-sdk`` is the reviewed version. A
        second ``pip check`` has to end with status 1 and to print exactly
        the one line about that version, on stdout and stderr together, so
        another status fails the build even when that line was printed.
        ``-I`` keeps ``PYTHONOPTIMIZE`` from switching those asserts off.
        ``-B`` keeps the imports from leaving bytecode that ``compileall``
        would skip instead of compiling it itself.
    """
    instructions = _py_build_stage_instructions()
    step = _orjson_step(instructions)
    position = instructions.index(step)
    before, after = instructions[:position], instructions[position + 1 :]
    installed_before = any("/opt/appenv/bin/pip install " in item for item in before)
    assert installed_before, "orjson must be removed after the project is installed"
    assert not any("compileall" in item for item in before), "compileall must not run earlier"
    assert any("compileall" in item for item in after), "compileall must run after the removal"
    shell, _, program = step.partition(' -c "')
    assert shell == (
        "RUN /opt/appenv/bin/pip check"
        " && /opt/appenv/bin/pip uninstall --yes orjson"
        " && /opt/appenv/bin/python -I -B"
    )
    reviewed = _reviewed_kraken_sdk_version(step)
    assert program.removesuffix('"').split("; ") == [
        "import importlib.metadata, importlib.util, subprocess",
        "assert importlib.util.find_spec('orjson') is None, 'orjson is still in /opt/appenv'",
        "import kraken.spot, kraken.futures, ccxt, ccxt.async_support, snapper.cli.app",
        f"reviewed = '{reviewed}'",
        "installed = importlib.metadata.version('python-kraken-sdk')",
        (
            "assert installed == reviewed, 'python-kraken-sdk ' + installed + ' is installed,"
            " but the build' + ' without orjson was reviewed for ' + reviewed + '. Read how the"
            " new version uses orjson,' + ' then change the version in this step (#906)'"
        ),
        "expected = 'python-kraken-sdk ' + reviewed + ' requires orjson, which is not installed.'",
        (
            "check = subprocess.run(['/opt/appenv/bin/pip', 'check'],"
            " stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)"
        ),
        (
            "assert check.returncode == 1, 'pip check must end with status 1, it ended with '"
            " + str(check.returncode) + '. A clean check means that python-kraken-sdk no longer"
            " requires' + ' orjson, so delete this step (#906). It reported: ' + check.stdout"
        ),
        (
            "assert check.stdout.splitlines() == [expected],"
            " 'pip check may report only: ' + expected + ' It reported: ' + check.stdout"
        ),
    ]


def test_orjson_step_is_reviewed_for_the_locked_kraken_sdk_version() -> None:
    """Spec — the build without ``orjson`` is reviewed for the locked Kraken SDK version.

    The build step accepts one missing requirement of ``python-kraken-sdk``
    because that version was read: it imports ``orjson`` only in its own
    ``kraken`` command line tool (issue #906). A later version may use it
    elsewhere, so the exception must not move to it unread. Delete this test
    together with the build step.

    Given: The version that ``poetry.lock`` pins, the version that the build
        step names, and the note in ``docs/development.md``,
    When: They are compared,
    Then: The two versions are equal and the note quotes the line of
        ``pip check`` for that version. After a lock update this fails
        until somebody has read how the new version uses ``orjson`` and has
        changed the version in the ``Dockerfile`` and in the note.
    """
    reviewed = _reviewed_kraken_sdk_version(_orjson_step(_py_build_stage_instructions()))
    locked = _locked_kraken_sdk_version()
    assert reviewed == locked, (
        f"poetry.lock pins python-kraken-sdk {locked}, but the build without orjson was "
        f"reviewed for {reviewed}. Read how {locked} uses orjson (only its own command line "
        "tool may import it), then change the version in the Dockerfile and in "
        "docs/development.md (#906)"
    )
    quoted = f"python-kraken-sdk {reviewed} requires orjson, which is not installed."
    assert quoted in _DEVELOPMENT_DOC.read_text(
        encoding="utf-8"
    ), f"docs/development.md must quote the line of pip check for {reviewed}: {quoted}"
