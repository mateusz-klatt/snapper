ARG CADDY_TAG=2-alpine
ARG BUILDKIT_SBOM_SCAN_STAGE=false
FROM caddy:${CADDY_TAG} AS caddy-source

FROM node:26-alpine AS ui-build
ARG COREPACK_VERSION=0.37.0
WORKDIR /app

RUN (corepack --version 2>/dev/null || \
        npm install -g --force --ignore-scripts "corepack@${COREPACK_VERSION}") \
    && corepack enable

COPY frontend/package.json frontend/pnpm-lock.yaml frontend/pnpm-workspace.yaml ./frontend/
COPY frontend/patches/ ./frontend/patches/
WORKDIR /app/frontend
RUN pnpm install --frozen-lockfile --ignore-scripts

COPY frontend/ /app/frontend/
RUN pnpm build \
    && chmod -R a+rX dist

FROM python:3.14-slim AS py-build
ARG POETRY_VERSION=2.5.3

ENV PIP_NO_CACHE_DIR=1
WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    unixodbc-dev \
    && rm -rf /var/lib/apt/lists/*

COPY pyproject.toml poetry.lock README.md LICENSE NOTICE ./
COPY src/ ./src/

RUN python -m venv /opt/poetry \
 && /opt/poetry/bin/pip install --only-binary :all: "poetry==${POETRY_VERSION}" \
 && python -m venv /opt/appenv \
 && /opt/poetry/bin/poetry config virtualenvs.create false \
 && /opt/poetry/bin/poetry config installer.only-binary :all: \
 && VIRTUAL_ENV=/opt/appenv PATH="/opt/appenv/bin:$PATH" /opt/poetry/bin/poetry install --only=main,cloud --no-root \
 && VIRTUAL_ENV=/opt/appenv PATH="/opt/appenv/bin:$PATH" /opt/appenv/bin/pip wheel --no-deps --wheel-dir /wheels . \
 && VIRTUAL_ENV=/opt/appenv PATH="/opt/appenv/bin:$PATH" /opt/appenv/bin/pip install \
    --no-index \
    --find-links=/wheels \
    --only-binary :all: \
    --no-deps \
    --no-compile \
    snapper==0.1.0

# orjson 3.13.0 has open security advisories and no fixed release (issue #906).
# The image does not need it: python-kraken-sdk uses it only in its own command
# line tool, and ccxt falls back to the standard json module. Remove it and
# fail the build unless pip check then ends with status 1 and reports that one
# requirement of the SDK and nothing else, on stdout and stderr together.
# The exception holds for the one SDK version that was read for its use of
# orjson. Another version stops the build until somebody has read it too.
# -I keeps the environment from switching the asserts off, and -B keeps the
# check from writing bytecode ahead of compileall.
# Delete this step with the first fixed orjson release.
RUN /opt/appenv/bin/pip check \
 && /opt/appenv/bin/pip uninstall --yes orjson \
 && /opt/appenv/bin/python -I -B -c "import importlib.metadata, importlib.util, subprocess; \
    assert importlib.util.find_spec('orjson') is None, 'orjson is still in /opt/appenv'; \
    import kraken.spot, kraken.futures, ccxt, ccxt.async_support, snapper.cli.app; \
    reviewed = '3.5.1'; \
    installed = importlib.metadata.version('python-kraken-sdk'); \
    assert installed == reviewed, 'python-kraken-sdk ' + installed + ' is installed, but the build' \
    + ' without orjson was reviewed for ' + reviewed + '. Read how the new version uses orjson,' \
    + ' then change the version in this step (#906)'; \
    expected = 'python-kraken-sdk ' + reviewed + ' requires orjson, which is not installed.'; \
    check = subprocess.run(['/opt/appenv/bin/pip', 'check'], \
    stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True); \
    assert check.returncode == 1, 'pip check must end with status 1, it ended with ' \
    + str(check.returncode) + '. A clean check means that python-kraken-sdk no longer requires' \
    + ' orjson, so delete this step (#906). It reported: ' + check.stdout; \
    assert check.stdout.splitlines() == [expected], \
    'pip check may report only: ' + expected + ' It reported: ' + check.stdout"

RUN /opt/appenv/bin/python -m compileall -q -j 0 --invalidation-mode unchecked-hash /opt/appenv

FROM python:3.14-slim AS runtime
LABEL org.opencontainers.image.title="snapper"
LABEL org.opencontainers.image.description="snapper — market data + execution platform. Modes selected at runtime via the snapper CLI: 'snapper server' (monolith) or 'snapper egress' (sidecar)."

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    SERVER_HOST=0.0.0.0 \
    PATH=/opt/appenv/bin:$PATH

WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    curl \
    iproute2 \
    unixodbc \
    wireguard-tools \
    && rm -rf /var/lib/apt/lists/*

ARG UID=888
RUN adduser --disabled-password --gecos '' --no-create-home --uid "$UID" snapper

COPY --from=py-build /opt/appenv /opt/appenv
COPY LICENSE NOTICE ./

COPY --from=ui-build /app/frontend/dist ./frontend/dist
COPY --from=ui-build /app/frontend/dist /srv/dist

COPY --from=caddy-source /usr/bin/caddy /usr/bin/caddy
COPY docker/web/Caddyfile /etc/caddy/Caddyfile

COPY alembic.ini ./
COPY src/snapper/data/migrations ./src/snapper/data/migrations
COPY integrations/snapper-delegate/src ./integrations/snapper-delegate/src

RUN chmod 0644 LICENSE NOTICE alembic.ini /etc/caddy/Caddyfile \
 && chmod -R u=rwX,go=rX /app/src/snapper/data/migrations /app/integrations/snapper-delegate/src \
 && mkdir -p /app/data/log/delegate/model \
 && chown -R snapper:snapper /app/data

# start-period must cover a legitimate slow boot: the DB readiness gate
# alone may wait up to 120s for Postgres after a host reboot, plus
# migrations and process spawning. Within the start period a SUCCESSFUL
# probe still flips the container healthy immediately, so fast boots are
# unaffected; only failure detection during startup is delayed.
HEALTHCHECK --interval=30s --timeout=3s --start-period=180s --retries=3 \
    CMD ["curl", "--fail", "--silent", "--show-error", "--connect-timeout", "1", "--max-time", "2", "http://localhost:8000/api/health"]

USER snapper

RUN test -r alembic.ini \
 && test -r /etc/caddy/Caddyfile \
 && test -r src/snapper/data/migrations/env.py \
 && test -r src/snapper/data/migrations/versions/0001_init.py \
 && test -r integrations/snapper-delegate/src/snapper_delegate/pid1.py

RUN python -c "from pathlib import Path; \
    assert all(Path(path).read_bytes()[:5] == b'%PDF-' for path in \
    ('/app/frontend/dist/snapper.pdf', '/srv/dist/snapper.pdf')), \
    'Documentation PDFs must be readable by the runtime user'"

EXPOSE 8000 8081
ENTRYPOINT ["snapper"]
CMD ["server"]
