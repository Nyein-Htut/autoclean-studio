"""Pure, deterministic scoring helpers used by the AutoClean methodology tests.

These scores are transparent engineering heuristics, not probabilities.
"""
from __future__ import annotations

SUITABILITY_WEIGHTS = {"type": 0.20, "role": 0.25, "statistical": 0.35, "business": 0.20}
IMPACT_WEIGHTS = {"criticality": 0.40, "affected_share": 0.35, "irreversibility": 0.25}


def _validate_factor(value: float, name: str) -> float:
    value = float(value)
    if not 0 <= value <= 100:
        raise ValueError(f"{name} must be between 0 and 100")
    return value


def suitability_index(type_score: float, role_score: float, statistical_score: float, business_score: float) -> float:
    factors = {
        "type": _validate_factor(type_score, "type_score"),
        "role": _validate_factor(role_score, "role_score"),
        "statistical": _validate_factor(statistical_score, "statistical_score"),
        "business": _validate_factor(business_score, "business_score"),
    }
    return round(sum(factors[k] * SUITABILITY_WEIGHTS[k] for k in factors), 2)


def impact_index(criticality: float, affected_share_percent: float, irreversibility: float) -> float:
    factors = {
        "criticality": _validate_factor(criticality, "criticality"),
        "affected_share": _validate_factor(affected_share_percent, "affected_share_percent"),
        "irreversibility": _validate_factor(irreversibility, "irreversibility"),
    }
    return round(sum(factors[k] * IMPACT_WEIGHTS[k] for k in factors), 2)


def route_action(issue_type: str, suitability: float, impact: float, protected_field: bool) -> str:
    """Conservative policy router. It never grants automatic destructive action."""
    if issue_type == "IQR_OUTLIERS":
        return "flag_for_review"
    if issue_type == "MISSING_VALUES" and protected_field:
        return "review"
    if issue_type == "WHITESPACE_VARIANTS" and suitability >= 80 and impact < 65:
        return "trim_whitespace"
    if issue_type == "EXACT_DUPLICATES" and suitability >= 80:
        return "review"
    return "review"
