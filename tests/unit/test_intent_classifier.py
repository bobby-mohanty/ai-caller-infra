"""Unit tests for the intent classifier (regex tier only — no model loaded)."""

from __future__ import annotations

import pytest

from shared.schemas.intent import IntentEnum


# We test the fast regex path directly without importing the NLI model
# by patching _get_nli_pipeline to return None
@pytest.mark.asyncio
async def test_yes_intent(monkeypatch):
    monkeypatch.setattr(
        "services.intent_detection.classifier._get_nli_pipeline", lambda: None
    )
    from services.intent_detection.classifier import classify_intent
    result = await classify_intent("Yes, that sounds great!")
    assert result.intent == IntentEnum.YES
    assert result.confidence >= 0.9


@pytest.mark.asyncio
async def test_no_intent(monkeypatch):
    monkeypatch.setattr(
        "services.intent_detection.classifier._get_nli_pipeline", lambda: None
    )
    from services.intent_detection.classifier import classify_intent
    result = await classify_intent("No, I'm not interested.")
    assert result.intent == IntentEnum.NO


@pytest.mark.asyncio
async def test_callback_intent(monkeypatch):
    monkeypatch.setattr(
        "services.intent_detection.classifier._get_nli_pipeline", lambda: None
    )
    from services.intent_detection.classifier import classify_intent
    result = await classify_intent("Can you call me back tomorrow?")
    assert result.intent == IntentEnum.CALLBACK


@pytest.mark.asyncio
async def test_escalation_intent(monkeypatch):
    monkeypatch.setattr(
        "services.intent_detection.classifier._get_nli_pipeline", lambda: None
    )
    from services.intent_detection.classifier import classify_intent
    result = await classify_intent("I want to speak to a manager right now.")
    assert result.intent == IntentEnum.ESCALATION


@pytest.mark.asyncio
async def test_question_intent(monkeypatch):
    monkeypatch.setattr(
        "services.intent_detection.classifier._get_nli_pipeline", lambda: None
    )
    from services.intent_detection.classifier import classify_intent
    result = await classify_intent("What is the interest rate on this account?")
    assert result.intent == IntentEnum.QUESTION


@pytest.mark.asyncio
async def test_silence_intent(monkeypatch):
    monkeypatch.setattr(
        "services.intent_detection.classifier._get_nli_pipeline", lambda: None
    )
    from services.intent_detection.classifier import classify_intent
    result = await classify_intent("   ")
    assert result.intent == IntentEnum.SILENCE
