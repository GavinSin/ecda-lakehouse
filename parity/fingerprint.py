"""One fingerprint format for both pipelines, so their transforms can be compared exactly.

Pure Python on purpose: the production side (pandas) and the Databricks side
(PySpark, after collect) both pass plain dicts in, and the same code formats
and hashes them. Equal fingerprints mean equal rows, not just equal counts.
"""

from __future__ import annotations

import hashlib
import math


def _s(v) -> str:
    """One text form per value, whatever library produced it."""
    if v is None:
        return ""
    if isinstance(v, float):
        if math.isnan(v):
            return ""
        return f"{v:.2f}"
    if hasattr(v, "isoformat"):
        return v.isoformat()[:10]
    if isinstance(v, (int,)) and not isinstance(v, bool):
        return str(v)
    try:  # pandas NA / NaT
        if v != v:
            return ""
    except (TypeError, ValueError):
        return ""
    return str(v)


def _i(v) -> str:
    """An integer that pandas may hold as float (a NaN in the column turns int64 into float64)."""
    s = _s(v)
    return s[:-3] if s.endswith(".00") else s


def _digest(lines: list[str]) -> str:
    return hashlib.sha256("\n".join(sorted(lines)).encode()).hexdigest()[:16]


def fingerprint(centres: list[dict], fees: list[dict], vacancy: list[dict], unmapped: dict, stats: dict) -> dict:
    fee_cols = ["centre_key", "level_code", "service_type_code", "citizenship_code", "variant_rank",
                "fee_class", "selection_rule", "published_fee", "fee_is_unknown", "remarks", "ecda_last_updated"]
    return {
        "stats": {k: int(v) for k, v in sorted(stats.items())},
        "unmapped": {k: list(v) for k, v in sorted(unmapped.items())},
        "centre_keys": _digest([_s(r["centre_key"]) for r in centres]),
        "centre_row_hash": _digest([_s(r["row_hash"]) for r in centres]),
        "centre_scheme": _digest([f"{_s(r['centre_key'])}|{_s(r['scheme_code'])}|{_s(r['is_provisional'])}" for r in centres]),
        "centre_parent": _digest([f"{_s(r['centre_key'])}|{_s(r.get('parent_centre_code'))}" for r in centres]),
        "fees": _digest(["|".join(_i(r[c]) if c == "variant_rank" else _s(r[c]) for c in fee_cols) for r in fees]),
        "vacancy": _digest([f"{_s(r['centre_key'])}|{_s(r['level_code'])}|{_s(r['slot_index'])}|{_s(r['status_code'])}" for r in vacancy]),
    }
