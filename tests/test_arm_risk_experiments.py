import pytest
from bt.institutional.arm_risk_experiments import history

ROWS = [[1, -5, 2], [2, 4, 2], [3, 2, 2]]


def test_paired_window():
    result = history(ROWS, 0, 2, "max(-6,x-y)")
    assert result == dict(
        observations=2,
        minimum="-6.000000",
        maximum="2.000000",
        mean="-2.000000",
        lower_tail_mean="-6.000000",
        negative=1,
    )
    with pytest.raises(ValueError):
        history(ROWS, -1, 3, "x")


@pytest.mark.parametrize(
    "formula",
    [
        "1/0",
        "__import__('os')",
        "x.real",
        "x**99",
        "[x]",
        "x" * 161,
        "x+" * 30 + "y",
        "True",
        "open('/etc/hostname')",
    ],
)
def test_no_execution(formula):
    if len(formula) > 160:
        with pytest.raises(ValueError):
            history(ROWS, 0, 2, formula)
    else:
        assert history(ROWS, 0, 2, formula) == {"error": "invalid_expression"}
