from cdr_billing.reconciliation.reconciler import (
    ReconciliationRecord,
    Reconciler,
    perturb_for_counterparty,
)


def rec(call_id, duration, charge):
    return ReconciliationRecord(call_id=call_id, duration_sec=duration, charge_micros=charge)


def test_exact_match():
    ours = [rec("a", 60, 10000)]
    theirs = [rec("a", 60, 10000)]
    result = Reconciler().reconcile(ours, theirs)
    assert result.matched_exact == 1
    assert result.matched_with_variance == 0
    assert result.missing_in_theirs == []
    assert result.missing_in_ours == []


def test_within_tolerance_counts_as_exact():
    ours = [rec("a", 60, 10000)]
    theirs = [rec("a", 61, 10500)]
    result = Reconciler(duration_tolerance_sec=2, charge_tolerance_micros=1000).reconcile(
        ours, theirs
    )
    assert result.matched_exact == 1


def test_beyond_tolerance_flagged_as_variance():
    ours = [rec("a", 60, 10000)]
    theirs = [rec("a", 90, 15000)]
    result = Reconciler(duration_tolerance_sec=1, charge_tolerance_micros=1000).reconcile(
        ours, theirs
    )
    assert result.matched_with_variance == 1
    assert result.matched_exact == 0
    detail = result.variance_details[0]
    assert detail["call_id"] == "a"
    assert detail["duration_diff_sec"] == 30


def test_missing_in_theirs():
    ours = [rec("a", 60, 10000), rec("b", 30, 5000)]
    theirs = [rec("a", 60, 10000)]
    result = Reconciler().reconcile(ours, theirs)
    assert result.missing_in_theirs == ["b"]
    assert result.missing_in_ours == []


def test_missing_in_ours():
    ours = [rec("a", 60, 10000)]
    theirs = [rec("a", 60, 10000), rec("c", 15, 2500)]
    result = Reconciler().reconcile(ours, theirs)
    assert result.missing_in_ours == ["c"]


def test_charge_totals_and_delta():
    ours = [rec("a", 60, 10000), rec("b", 30, 5000)]
    theirs = [rec("a", 60, 10000)]
    result = Reconciler().reconcile(ours, theirs)
    assert result.total_our_charge_micros == 15000
    assert result.total_their_charge_micros == 10000
    assert result.charge_delta_micros == 5000


def test_summary_shape():
    result = Reconciler().reconcile([rec("a", 1, 100)], [rec("a", 1, 100)])
    summary = result.summary()
    assert summary["matched_exact"] == 1
    assert "total_our_charge" in summary


def test_write_variance_csv(tmp_path):
    ours = [rec("a", 60, 10000)]
    theirs = [rec("a", 90, 15000)]
    result = Reconciler().reconcile(ours, theirs)
    path = tmp_path / "variance.csv"
    result.write_variance_csv(str(path))
    content = path.read_text()
    assert "call_id" in content.splitlines()[0]
    assert "a" in content


def test_perturb_for_counterparty_reproducible():
    records = [rec(f"c{i}", 60, 10000) for i in range(1000)]
    p1 = perturb_for_counterparty(records, seed=1)
    p2 = perturb_for_counterparty(records, seed=1)
    assert [r.call_id for r in p1] == [r.call_id for r in p2]


def test_perturb_produces_expected_discrepancy_shapes():
    records = [rec(f"c{i}", 60, 10000) for i in range(2000)]
    counterparty = perturb_for_counterparty(
        records, seed=2, drop_rate=0.05, extra_rate=0.02, variance_rate=0.1
    )
    result = Reconciler().reconcile(records, counterparty)
    assert len(result.missing_in_theirs) > 0  # dropped records
    assert len(result.missing_in_ours) > 0  # extra records
    assert result.matched_with_variance > 0  # perturbed durations/charges
