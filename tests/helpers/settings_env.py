"""Keep exported settings variables out of tests that judge settings decisions.

:class:`~snapper.config.bootstrap.BootstrapSettingsLoader` matches environment
names case-insensitively, and retention reads its own variables from the
environment. A developer's shell may export any of them, for example
``SERVER_PORT``, ``SNAPPER_ENV=production`` or a lowercase ``retention_dry_run``,
and each one can change what the code under test decides. Tests clear all of
them, in every letter case, so they see only what they set themselves.
"""

import os

import pytest

from snapper.application.retention.policies import ENV_VARS as RETENTION_ENV_VARS
from snapper.config.env_contract import BOOTSTRAP_ENV_VARS

SETTINGS_ENV_KEYS: frozenset[str] = BOOTSTRAP_ENV_VARS | RETENTION_ENV_VARS
"""Upper-case names that the bootstrap loader or retention reads."""


def exported_settings_keys() -> list[str]:
    """Return the exported names that the settings would read, in any letter case.

    Returns:
        Every key in ``os.environ`` whose upper-case form is in
        :data:`SETTINGS_ENV_KEYS`.
    """
    return [key for key in os.environ if key.upper() in SETTINGS_ENV_KEYS]


def clear_settings_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """Delete every exported variable that the settings would read.

    Args:
        monkeypatch: The test's monkeypatch, which restores the variables afterwards.
    """
    for key in exported_settings_keys():
        monkeypatch.delenv(key, raising=False)
