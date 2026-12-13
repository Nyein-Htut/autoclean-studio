import pytest
from policy import suitability_index, impact_index, route_action


def test_suitability_weights_sum_and_boundaries():
    assert suitability_index(100, 100, 100, 100) == 100
    assert suitability_index(0, 0, 0, 0) == 0
    assert suitability_index(100, 0, 0, 0) == 20


def test_impact_uses_affected_share_as_percent():
    assert impact_index(100, 100, 100) == 100
    assert impact_index(0, 0, 0) == 0
    assert impact_index(50, 20, 80) == 47


def test_scores_reject_out_of_range_values():
    with pytest.raises(ValueError):
        suitability_index(101, 0, 0, 0)
    with pytest.raises(ValueError):
        impact_index(0, -1, 0)


def test_outliers_are_never_automatically_removed():
    assert route_action("IQR_OUTLIERS", 100, 5, False) == "flag_for_review"


def test_protected_missing_values_go_to_review():
    assert route_action("MISSING_VALUES", 100, 5, True) == "review"


def test_only_safe_whitespace_can_be_recommended_for_trim():
    assert route_action("WHITESPACE_VARIANTS", 90, 20, False) == "trim_whitespace"
    assert route_action("WHITESPACE_VARIANTS", 90, 80, False) == "review"
