"""FDA MAUDE file names: which dataset each file belongs to, its role, and its year.

One place for the naming rules that download, analysis, and silver all need (ADR 0005 treats each role
differently). Roles:

 - history: a cumulative file through a year (mdrfoithru2025.zip, foitextthru1995.zip)
 - annual: one year's records (device2025.zip, foitext2024.zip, foidev1998.zip)
 - current: the current year so far (mdrfoi.zip, device.zip)
 - add / change: the monthly Add and Change files (deviceadd.zip, mdrfoichange.zip)
 - lookup: a code table (deviceproblemcodes2025.zip)

The problem-code files follow the same naming, but how foidevproblem.zip relates to foidevproblem_thru2025.zip (and
the patient pair) is still an open question in the spike notes, so treat their roles as provisional.
"""

import re
from dataclasses import dataclass

CORE_DATASETS = ("mdrfoi", "device", "foitext")

# Checked in order; the first full match wins. A captured group is the year.
_RULES: list[tuple[re.Pattern[str], str, str]] = [
    (re.compile(pattern), dataset, role)
    for pattern, dataset, role in [
        (r"patientproblemcodes(\d{4})\.zip", "patient_problem_codes", "lookup"),
        (r"deviceproblemcodes(\d{4})\.zip", "device_problem_codes", "lookup"),
        (r"patientproblemcode_thru(\d{4})\.zip", "patient_problem", "history"),
        (r"patientproblemcode\.zip", "patient_problem", "current"),
        (r"foidevproblem_thru(\d{4})\.zip", "device_problem", "history"),
        (r"foidevproblem\.zip", "device_problem", "current"),
        (r"mdrfoithru(\d{4})\.zip", "mdrfoi", "history"),
        (r"mdrfoi\.zip", "mdrfoi", "current"),
        (r"mdrfoiadd\.zip", "mdrfoi", "add"),
        (r"mdrfoichange\.zip", "mdrfoi", "change"),
        (r"patientthru(\d{4})\.zip", "patient", "history"),
        (r"patient\.zip", "patient", "current"),
        (r"patientadd\.zip", "patient", "add"),
        (r"patientchange\.zip", "patient", "change"),
        (r"foidevthru(\d{4})\.zip", "device", "history"),
        (r"(?:foidev|device)(\d{4})\.zip", "device", "annual"),
        (r"device\.zip", "device", "current"),
        (r"deviceadd\.zip", "device", "add"),
        (r"devicechange\.zip", "device", "change"),
        (r"foitextthru(\d{4})\.zip", "foitext", "history"),
        (r"foitext(\d{4})\.zip", "foitext", "annual"),
        (r"foitext\.zip", "foitext", "current"),
        (r"foitextadd\.zip", "foitext", "add"),
        (r"foitextchange\.zip", "foitext", "change"),
    ]
]

# Named sets of files for commands like `download --set monthly`.
FILE_SETS: dict[str, list[str]] = {
    # What FDA republishes each month for the core families: the current year so far plus Add and Change.
    "monthly": [f"{dataset}{suffix}.zip" for dataset in CORE_DATASETS for suffix in ("", "add", "change")],
}


@dataclass(frozen=True)
class FileFamily:
    filename: str
    dataset: str
    role: str
    year: int | None = None


def classify(filename: str) -> FileFamily:
    """Dataset, role, and year for an FDA file name, e.g. device20205.zip -> (device, annual, 2025)."""
    name = filename.lower()
    for pattern, dataset, role in _RULES:
        match = pattern.fullmatch(name)
        if match:
            year = int(match.group(1)) if match.groups() else None
            return FileFamily(filename, dataset, role, year)
    raise ValueError(f"Unknown MAUDE file family: {filename!r} (pass a dataset explicitly)")


def file_set(name: str) -> list[str]:
    """The file names in a named set, e.g. "monthly"."""
    try:
        return list(FILE_SETS[name])
    except KeyError:
        raise ValueError(f"Unknown file set {name!r}; known sets: {', '.join(sorted(FILE_SETS))}") from None
