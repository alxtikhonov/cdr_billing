from datetime import datetime

import pytest

from cdr_billing.aggregation.aggregator import Aggregator, CountryLookup
from cdr_billing.models import CallDisposition, NormalizedCDR, RatedCDR, SwitchVendor


@pytest.fixture
def country_lookup():
    return CountryLookup({"1": "US/CA", "44": "UK", "44207": "UK-London"})


def _rated(orig="CARR-001", term="CARR-002", dest="447911123456", disposition="ANSWERED",
           billed_seconds=180, charge=0.06, cost=0.03, day=1):
    cdr = NormalizedCDR(
        call_id=f"c-{day}-{dest}-{billed_seconds}",
        vendor=SwitchVendor.MEDIO.value,
        orig_carrier=orig,
        term_carrier=term,
        source_number="14155550000",
        destination_number=dest,
        start_time=datetime(2026, 1, day, 10, 0, 0),
        answer_time=datetime(2026, 1, day, 10, 0, 3) if disposition == "ANSWERED" else None,
        end_time=datetime(2026, 1, day, 10, 3, 3),
        duration_sec=billed_seconds,
        disposition=disposition,
        orig_trunk_group="TG1",
        term_trunk_group="TG2",
        release_cause="16",
        source_file="f.cdr",
        source_line=1,
    )
    charge_micros = round(charge * 1_000_000)
    cost_micros = round(cost * 1_000_000)
    return RatedCDR(
        cdr=cdr,
        matched_prefix="44",
        rate_micros_per_min=20000,
        increment_sec=60,
        min_duration_sec=0,
        billed_seconds=billed_seconds if disposition == "ANSWERED" else 0,
        connect_fee_micros=0,
        charge_micros=charge_micros if disposition == "ANSWERED" else 0,
        currency="USD",
        term_peer=term,
        cost_micros_per_min=10000,
        cost_micros=cost_micros if disposition == "ANSWERED" else 0,
        margin_micros=(charge_micros - cost_micros) if disposition == "ANSWERED" else 0,
    )


def test_country_lookup_longest_prefix(country_lookup):
    assert country_lookup.lookup("442075551234") == "UK-London"
    assert country_lookup.lookup("447911123456") == "UK"
    assert country_lookup.lookup("14155550000") == "US/CA"
    assert country_lookup.lookup("999999999") == "UNKNOWN"


def test_aggregator_buckets_by_date_carrier_country(country_lookup):
    agg = Aggregator(country_lookup)
    agg.add(_rated(day=1))
    agg.add(_rated(day=1))
    agg.add(_rated(day=2))
    rows = list(agg.to_rows())
    assert len(rows) == 2
    day1 = next(r for r in rows if r["bucket_date"] == "2026-01-01")
    assert day1["total_calls"] == 2
    assert day1["answered_calls"] == 2
    assert day1["total_charge"] == pytest.approx(0.12)
    assert day1["total_margin"] == pytest.approx(0.06)


def test_aggregator_tracks_unanswered_calls_separately(country_lookup):
    agg = Aggregator(country_lookup)
    agg.add(_rated(disposition="ANSWERED"))
    agg.add(_rated(disposition="NO_ANSWER"))
    rows = list(agg.to_rows())
    assert rows[0]["total_calls"] == 2
    assert rows[0]["answered_calls"] == 1
    assert rows[0]["asr_pct"] == 50.0


def test_aggregator_merge(country_lookup):
    a = Aggregator(country_lookup)
    b = Aggregator(country_lookup)
    a.add(_rated(day=1))
    b.add(_rated(day=1))
    b.add(_rated(day=3))
    a.merge(b)
    rows = {r["bucket_date"]: r for r in a.to_rows()}
    assert rows["2026-01-01"]["total_calls"] == 2
    assert rows["2026-01-03"]["total_calls"] == 1


def test_write_csv(tmp_path, country_lookup):
    agg = Aggregator(country_lookup)
    agg.add(_rated())
    out = tmp_path / "agg.csv"
    agg.write_csv(str(out))
    content = out.read_text()
    assert "bucket_date" in content.splitlines()[0]
    assert len(content.splitlines()) == 2


def test_country_lookup_load_csv(tmp_path):
    path = tmp_path / "countries.csv"
    path.write_text("prefix,country\n1,US/CA\n44,UK\n")
    lookup = CountryLookup.load_csv(str(path))
    assert lookup.lookup("14155550000") == "US/CA"
