"""
utils.py -- small shared helpers: NPI check, distances, small-cell suppression, z-scores, HCO id ordering, and the
check recorder every task uses.
"""
from __future__ import annotations

import re
from dataclasses import dataclass, field

import numpy as np
import pandas as pd

PATIENT_COLUMNS = frozenset({"patient_id", "patient_token", "member_id", "birth_year"})


# ------------------------------------------------------------------------------------------------------- identifiers
def luhn_check_digit(first9: str) -> int:
    """Check digit of an NPI: put 80840 in front of the first 9 digits; from the right, double every 2nd digit
    (subtract 9 if over 9); the check digit brings the total up to the next multiple of 10."""
    digits = [int(c) for c in "80840" + first9]
    total = 0
    for i, d in enumerate(reversed(digits)):
        if i % 2 == 0:
            d *= 2
            if d > 9:
                d -= 9
        total += d
    return (10 - total % 10) % 10


def is_valid_npi(npi) -> bool:
    return (isinstance(npi, str) and len(npi) == 10 and npi.isdigit() and npi[0] in "12"
            and luhn_check_digit(npi[:9]) == int(npi[9]))


def make_npi(serial: int, first: str = "1") -> str:
    first9 = f"{first}{serial:08d}"
    return first9 + str(luhn_check_digit(first9))


def hco_sort_key(h: str):
    """Natural order for ids like H2 < H10 (BR-05 Rule 6: "lowest HCO ID")."""
    m = re.match(r"([A-Za-z_-]*)(\d+)$", str(h))
    return (m.group(1), int(m.group(2))) if m else (str(h), 0)


# ------------------------------------------------------------------------------------------------------- numbers
def haversine_km(lat1, lon1, lat2, lon2):
    lat1, lon1, lat2, lon2 = map(np.radians, (lat1, lon1, lat2, lon2))
    h = np.sin((lat2 - lat1) / 2) ** 2 + np.cos(lat1) * np.cos(lat2) * np.sin((lon2 - lon1) / 2) ** 2
    return 2 * 6371.0 * np.arcsin(np.sqrt(h))


def suppress(n, k: int) -> str:
    """Small-cell rule for anything shown outside the analytics team: 1..k-1 becomes '<k'. 0 stays 0."""
    n = int(n)
    return f"<{k}" if 0 < n < k else str(n)


def zscore(s: pd.Series) -> pd.Series:
    """(value - mean) / standard deviation. Population sd (ddof=0), as in the C3 worked example."""
    sd = s.std(ddof=0)
    return (s - s.mean()) / sd if sd > 0 else s * 0.0


def hhi(shares) -> float:
    """Herfindahl-Hirschman index: sum of squared shares (1 = everything in one place)."""
    return float(sum(s * s for s in shares))


# ------------------------------------------------------------------------------------------------------- checks
class CheckFailed(AssertionError):
    """A hard rule was broken: nothing more is written for this step."""


@dataclass
class Checks:
    """Collects PASS/FAIL checks of one task step. hard=True stops the step at once."""

    task: str
    step: str = ""
    rows: list = field(default_factory=list)

    def add(self, name: str, ok: bool, detail: str = "", hard: bool = False) -> bool:
        ok = bool(ok)
        self.rows.append({"task": self.task, "step": self.step, "check": name,
                          "result": "PASS" if ok else "FAIL", "detail": str(detail)})
        if hard and not ok:
            raise CheckFailed(f"[{self.task}/{self.step}] hard check failed: {name} {detail}")
        return ok

    @property
    def passed(self) -> bool:
        return all(r["result"] == "PASS" for r in self.rows)

    @property
    def failed(self) -> list[str]:
        return [r["check"] for r in self.rows if r["result"] != "PASS"]

    def frame(self) -> pd.DataFrame:
        return pd.DataFrame(self.rows, columns=["task", "step", "check", "result", "detail"])
