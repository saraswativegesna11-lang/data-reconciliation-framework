import pandas as pd
import pytest

from recon import ReconConfig, reconcile


def _src():
    return pd.DataFrame({"id": [1, 2, 3, 4], "amt": [10.0, 20.0, 30.0, 40.0], "st": ["A", "B", "A", "B"]})


CFG = ReconConfig("t", keys=["id"], measures=["amt"])


def _check(report, name):
    return next(c for c in report.checks if c.check == name)


def test_identical_datasets_pass():
    r = reconcile(_src(), _src(), CFG)
    assert r.passed, r.to_json()


def test_type_and_whitespace_noise_is_not_a_mismatch():
    tgt = _src().astype({"amt": "object"})
    tgt["amt"] = ["10.00", "20.0", "30", "40.000"]
    tgt["amt"] = tgt["amt"].astype(float)
    tgt["st"] = [" A", "B ", "A", "B"]
    assert reconcile(_src(), tgt, CFG).passed


def test_detects_each_defect_type():
    tgt = _src()
    tgt = tgt[tgt.id != 2]                                  # missing
    tgt = pd.concat([tgt, pd.DataFrame({"id": [9], "amt": [1.0], "st": ["A"]})])  # extra
    tgt.loc[tgt.id == 3, "amt"] = 31.0                      # value change
    tgt.loc[tgt.id == 4, "st"] = None                       # null introduced
    r = reconcile(_src(), tgt, CFG)
    assert not r.passed
    assert _check(r, "missing_in_target").details["sample"] == [["2"]]
    assert _check(r, "extra_in_target").details["sample"] == [["9"]]
    assert _check(r, "row_hash").details["mismatched"] == 2
    assert "st" in _check(r, "null_counts").details["mismatched_columns"]
    assert not _check(r, "column_totals").passed


def test_duplicate_keys_detected():
    tgt = pd.concat([_src(), _src().iloc[[0]]])
    r = reconcile(_src(), tgt, CFG)
    assert not _check(r, "duplicate_keys").passed
    assert not _check(r, "row_count").passed


def test_count_tolerance():
    tgt = _src().iloc[:3]
    cfg = ReconConfig("t", keys=["id"], count_tolerance_pct=30)
    assert _check(reconcile(_src(), tgt, cfg), "row_count").passed


def test_missing_key_column_raises():
    with pytest.raises(ValueError):
        reconcile(_src(), _src().drop(columns="id"), CFG)
