"""Month parsing and date-window helpers shared by the downloader and jobs."""

from __future__ import annotations

import re
from datetime import date

MONTH_RE = re.compile(r"^(\d{4})-(0[1-9]|1[0-2])$")


def parse_months(values: list[str]) -> list[str]:
    """Validate YYYY-MM arguments and return them in input order."""
    months = []
    for value in values:
        if not MONTH_RE.fullmatch(value):
            raise ValueError(f"invalid month '{value}': expected YYYY-MM (for example 2024-01)")
        months.append(value)
    return months


def month_bounds(months: list[str]) -> tuple[date, date]:
    """Return the inclusive first day and the exclusive day after the last month."""
    parsed = parse_months(list(months))
    if not parsed:
        raise ValueError("at least one month is required")
    ordered = sorted(set(parsed))
    first, last = ordered[0], ordered[-1]
    year, month = int(last[:4]), int(last[5:])
    end = date(year + 1, 1, 1) if month == 12 else date(year, month + 1, 1)
    return date(int(first[:4]), int(first[5:]), 1), end
