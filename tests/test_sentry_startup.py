"""Sentry must initialize against the SDK Railway installs at build time.

sentry-sdk 3.0 removed ``transaction_style`` from FastApiIntegration (it now
raises TypeError on StarletteIntegration.__init__) and dropped the
``[fastapi]`` extra. An unpinned ``sentry-sdk[fastapi]>=2.0.0`` resolved to
3.x and crashed production import before /health could answer.
"""

from __future__ import annotations

import ast
from pathlib import Path

import sentry_sdk
from sentry_sdk.consts import ClientConstructor
from sentry_sdk.integrations.asyncpg import AsyncPGIntegration
from sentry_sdk.integrations.fastapi import FastApiIntegration
from sentry_sdk.transport import Transport

ROOT = Path(__file__).resolve().parents[1]
MAIN = ROOT / "main.py"
REQUIREMENTS = ROOT / "requirements.txt"


def _named_calls(func_name: str) -> list[dict]:
    tree = ast.parse(MAIN.read_text())
    found: list[dict] = []
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        func = node.func
        if not isinstance(func, ast.Name) or func.id != func_name:
            continue
        kwargs = {}
        for kw in node.keywords:
            if kw.arg is None:
                raise AssertionError(f"{func_name} uses **kwargs; cannot verify")
            kwargs[kw.arg] = ast.literal_eval(kw.value)
        found.append(kwargs)
    assert found, f"{func_name}(...) not found in main.py"
    return found


def test_fastapi_integration_call_is_accepted_by_installed_sdk():
    for kwargs in _named_calls("FastApiIntegration"):
        FastApiIntegration(**kwargs)


def test_asyncpg_integration_call_is_accepted_by_installed_sdk():
    for kwargs in _named_calls("AsyncPGIntegration"):
        AsyncPGIntegration(**kwargs)


def test_sentry_init_keywords_exist_on_installed_sdk():
    tree = ast.parse(MAIN.read_text())
    init_call = None
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        func = node.func
        if (
            isinstance(func, ast.Attribute)
            and func.attr == "init"
            and isinstance(func.value, ast.Name)
            and func.value.id == "_sentry_sdk"
        ):
            init_call = node
    assert init_call is not None, "_sentry_sdk.init(...) not found in main.py"

    accepted = set(ClientConstructor.__init__.__annotations__) - {"return"}
    # ClientConstructor annotates keyword-only params; `self` is not annotated.
    names = [kw.arg for kw in init_call.keywords]
    assert all(name is not None for name in names)
    unknown = [name for name in names if name not in accepted]
    assert unknown == [], f"sentry_sdk.init rejected keywords: {unknown}"

    sentry_sdk.init(
        dsn="https://public@o0.ingest.sentry.io/0",
        integrations=[FastApiIntegration(), AsyncPGIntegration()],
        traces_sample_rate=0.05,
        environment="test",
        before_send=lambda event, hint: event,
    )


def _sentry_init_data_collection() -> dict:
    tree = ast.parse(MAIN.read_text())
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        func = node.func
        if not (
            isinstance(func, ast.Attribute)
            and func.attr == "init"
            and isinstance(func.value, ast.Name)
            and func.value.id == "_sentry_sdk"
        ):
            continue
        for kw in node.keywords:
            if kw.arg == "data_collection":
                value = ast.literal_eval(kw.value)
                assert isinstance(value, dict)
                return value
    raise AssertionError("_sentry_sdk.init(...) does not set data_collection")


def test_sentry_init_scrubs_secret_stack_locals():
    """SDK 3 sends stack locals in cleartext unless denylist scrubbing is on.

    SDK 2 replaced values of locals named api_key, token and password with
    [Filtered]. The production init must keep that scrubbing, otherwise an
    unhandled error can ship those values to Sentry.
    """
    data_collection = _sentry_init_data_collection()
    assert data_collection.get("stack_frame_variables") == {"mode": "denylist"}

    events: list[dict] = []

    class Capture(Transport):
        def capture_envelope(self, envelope):
            for item in envelope.items:
                payload = item.payload.json
                if payload:
                    events.append(payload)

    sentry_sdk.init(
        dsn="https://public@o0.ingest.sentry.io/0",
        transport=Capture(),
        data_collection=data_collection,
    )

    secret = "super-secret-admin-key"

    def boom():
        api_key = secret
        password = "db-password"
        token = "telegram-token"
        raise RuntimeError("boom")

    try:
        boom()
    except RuntimeError:
        sentry_sdk.capture_exception()
    sentry_sdk.get_client().flush(timeout=2)

    assert events, "Sentry captured no event"
    frames = events[0]["exception"]["values"][0]["stacktrace"]["frames"]
    locs = next(fr.get("vars") or {} for fr in frames if fr.get("function") == "boom")
    # Source context can still show the literal assignment. The leak is the
    # captured local value, which SDK 2 replaced with [Filtered].
    assert locs.get("api_key") == "'[Filtered]'"
    assert locs.get("password") == "'[Filtered]'"
    assert locs.get("token") == "'[Filtered]'"
    assert secret not in str(locs)


def test_sentry_requirement_stays_on_sdk_3():
    line = next(
        raw.strip()
        for raw in REQUIREMENTS.read_text().splitlines()
        if raw.strip().startswith("sentry-sdk")
    )
    assert "[fastapi]" not in line
    assert ">=3.0.0" in line
    assert "<4" in line
