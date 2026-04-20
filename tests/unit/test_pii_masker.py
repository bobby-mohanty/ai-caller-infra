"""Unit tests for PII masking utility."""

from __future__ import annotations

import pytest

from shared.utils.pii_masker import mask_pii, mask_dict


class TestMaskPII:
    def test_phone_us_format(self):
        result = mask_pii("Call me at 555-867-5309 tomorrow.")
        assert "555-867-5309" not in result
        assert "[MASKED_PHONE]" in result

    def test_phone_intl_format(self):
        result = mask_pii("+1 (800) 555-1234")
        assert "[MASKED_PHONE]" in result

    def test_email(self):
        result = mask_pii("Send to john.doe@example.com please.")
        assert "john.doe@example.com" not in result
        assert "[MASKED_EMAIL]" in result

    def test_ssn(self):
        result = mask_pii("My SSN is 123-45-6789.")
        assert "123-45-6789" not in result
        assert "[MASKED_SSN]" in result

    def test_credit_card(self):
        result = mask_pii("Card number 4111 1111 1111 1111")
        assert "4111" not in result
        assert "[MASKED_CARD]" in result

    def test_no_pii_unchanged(self):
        text = "The offer is a 5% interest rate on savings."
        assert mask_pii(text) == text

    def test_multiple_pii_types(self):
        text = "Contact 555-123-4567 or test@test.com"
        result = mask_pii(text)
        assert "555-123-4567" not in result
        assert "test@test.com" not in result


class TestMaskDict:
    def test_nested_dict(self):
        data = {
            "customer": "john@example.com",
            "detail": {
                "phone": "555-000-1111",
                "note": "No PII here",
            },
        }
        result = mask_dict(data)
        assert result["customer"] == "[MASKED_EMAIL]"
        assert result["detail"]["phone"] == "[MASKED_PHONE]"  # type: ignore[index]
        assert result["detail"]["note"] == "No PII here"  # type: ignore[index]

    def test_list_values_masked(self):
        data = {"texts": ["Call 555-111-2222", "No PII", "email@test.com"]}
        result = mask_dict(data)
        assert "[MASKED_PHONE]" in result["texts"][0]  # type: ignore[index]
        assert result["texts"][1] == "No PII"  # type: ignore[index]
        assert "[MASKED_EMAIL]" in result["texts"][2]  # type: ignore[index]
