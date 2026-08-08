"""Тесты data quality: предикаты проверок и поведение при провале."""

from __future__ import annotations

import pytest

from weather_elt.quality import CHECKS, CheckResult, DataQualityError, raise_on_failure

CHECKS_BY_NAME = {check.name: check for check in CHECKS}


def test_all_checks_have_unique_names():
    assert len(CHECKS_BY_NAME) == len(CHECKS)


@pytest.mark.parametrize(
    ("check_name", "observed", "expected"),
    [
        ("fct_not_empty", 0, False),
        ("fct_not_empty", 144, True),
        ("no_duplicate_grain", 0, True),
        ("no_duplicate_grain", 1, False),
        ("temperature_not_null", 0, True),
        ("temperature_not_null", 5, False),
        ("freshness_under_48h", 3.5, True),
        ("freshness_under_48h", 72, False),
    ],
)
def test_check_predicates(check_name, observed, expected):
    assert CHECKS_BY_NAME[check_name].predicate(observed) is expected


def test_raise_on_failure_is_silent_when_all_pass():
    results = [CheckResult("a", True, 0, "ok"), CheckResult("b", True, 10, "ok")]

    raise_on_failure(results)  # не должно бросить


def test_raise_on_failure_reports_every_failed_check():
    results = [
        CheckResult("ok_check", True, 0, "ok"),
        CheckResult("bad_check", False, 3, "не должно быть строк"),
        CheckResult("worse_check", False, 9, "тоже плохо"),
    ]

    with pytest.raises(DataQualityError) as exc_info:
        raise_on_failure(results)

    message = str(exc_info.value)
    assert "Провалено проверок: 2" in message
    assert "bad_check" in message
    assert "worse_check" in message
    assert "ok_check" not in message
