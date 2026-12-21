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


def test_sentry_requirement_stays_on_sdk_3():
    line = next(
        raw.strip()
        for raw in REQUIREMENTS.read_text().splitlines()
        if raw.strip().startswith("sentry-sdk")
    )
    assert "[fastapi]" not in line
    assert ">=3.0.0" in line
    assert "<4" in line
