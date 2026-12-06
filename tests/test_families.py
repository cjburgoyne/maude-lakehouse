"""Tests for maude_lakehouse.faimilies: FDA file names to dataset, role, and year."""

import pytest

from maude_lakehouse import families


@pytest.mark.parametrize(
    ("filename", "dataset", "role", "year"),
    [
        ("mdrfoithru2025.zip", "mdrfoi", "history", 2025),
        ("mdrfoi.zip", "mdrfoi", "current", None),
        ("mdrfoiadd.zip", "mdrfoi", "add", None),
        ("mdrfoichange.zip", "mdrfoi", "change", None),
        ("patientthru2025.zip", "patient", "history", 2025),
        ("patientchange.zip", "patient", "change", None),
        ("foidevthru1997.zip", "device", "history", 1997),
        ("foidev1998.zip", "device", "annual", 1998),
        ("device2025.zip", "device", "annual", 2025),
        ("device.zip", "device", "current", None),
        ("deviceadd.zip", "device", "add", None),
        ("foitextthru1995.zip", "foitext", "history", 1995),
        ("foitext2024.zip", "foitext", "annual", 2024),
        ("foitextchange.zip", "foitext", "change", None),
        ("foidevproblem_thru2025.zip", "device_problem", "history", 2025),
        ("foidevproblem.zip", "device_problem", "current", None),
        ("patientproblemcode_thru2025.zip", "patient_problem", "history", 2025),
        ("patientproblemcode.zip", "patient_problem", "current", None),
        ("deviceproblemcodes2025.zip", "device_problem_codes", "lookup", 2025),
        ("patientproblemcodes2026.zip", "patient_problem_codes", "lookup", 2026),
    ],
)
def test_classify(filename, dataset, role, year):
    family = families.classify(filename)
    assert (family.dataset, family.role, family.year) == (dataset, role, year)
    assert family.filename == filename


def test_classify_ignores_case():
    assert families.classify("DEVICEChange.zip").role == "change"


@pytest.mark.parametrize("filename", ["somethingelse.zip", "device.txt", "foitext2025.zip.tmp", "mdrfoiextra.zip"])
def test_unknown_names_raise(filename):
    with pytest.raises(ValueError, match="Unknown MAUDE file family"):
        families.classify(filename)


def test_monthly_set_is_current_add_and_change_for_the_core_families():
    monthly = families.file_set("monthly")
    assert len(monthly) == 9
    assert {(f.dataset, f.role) for f in map(families.classify, monthly)} == {
        (dataset, role) for dataset in families.CORE_DATASETS for role in ("current", "add", "change")
    }


def test_unknown_set_raises():
    with pytest.raises(ValueError, match="known sets: monthly"):
        families.file_set("weekly")
