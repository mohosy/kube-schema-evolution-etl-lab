from pathlib import Path

from quality.gate import evaluate_gate

RULES = Path(__file__).resolve().parents[2] / "src" / "quality" / "compatibility_rules.yaml"


def test_gate_passes_low_violation_ratios() -> None:
    checks, passed = evaluate_gate(
        run_id="r1",
        metrics={"invalid_record_ratio": 0.01, "required_field_violation_ratio": 0.02},
        rules_path=RULES,
    )
    assert passed is True
    assert all(check.status == "PASS" for check in checks)


def test_gate_blocks_high_violation_ratios() -> None:
    checks, passed = evaluate_gate(
        run_id="r2",
        metrics={"invalid_record_ratio": 0.3, "required_field_violation_ratio": 0.25},
        rules_path=RULES,
    )
    assert passed is False
    assert any(check.status == "FAIL" for check in checks)
