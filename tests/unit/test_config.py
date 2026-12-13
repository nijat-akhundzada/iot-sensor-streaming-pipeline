"""Unit tests for student-ID window parameter derivation."""

import pytest

from iot_pipeline.config import derive_window_config


def test_student_id_m2026200602_derives_mod_2():
    cfg = derive_window_config("M2026200602")
    assert cfg.numeric_id == 2026200602
    assert cfg.mod_3 == 2
    assert cfg.window_size_seconds == 120
    assert cfg.allowed_lateness_seconds == 60


@pytest.mark.parametrize(
    ("student_id", "expected_mod", "expected_window", "expected_lateness"),
    [
        ("M0000000000", 0, 30, 10),
        ("M0000000001", 1, 60, 30),
        ("M0000000002", 2, 120, 60),
        ("2026200602", 2, 120, 60),
    ],
)
def test_derive_window_config_all_branches(
    student_id: str,
    expected_mod: int,
    expected_window: int,
    expected_lateness: int,
):
    cfg = derive_window_config(student_id)
    assert cfg.mod_3 == expected_mod
    assert cfg.window_size_seconds == expected_window
    assert cfg.allowed_lateness_seconds == expected_lateness


def test_derive_window_config_rejects_non_numeric():
    with pytest.raises(ValueError, match="digits"):
        derive_window_config("ABC")
