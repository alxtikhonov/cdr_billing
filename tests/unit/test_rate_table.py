from datetime import date

import pytest

from cdr_billing.rating.rate_table import WILDCARD_CARRIER, RateEntry, RateTable


def make_entry(prefix, carrier=WILDCARD_CARRIER, rate="0.01", increment=60, min_dur=0,
                connect_fee="0.00", currency="USD", effective_from=None):
    return RateEntry(
        prefix=prefix,
        carrier=carrier,
        rate_micros_per_min=round(float(rate) * 1_000_000),
        increment_sec=increment,
        min_duration_sec=min_dur,
        connect_fee_micros=round(float(connect_fee) * 1_000_000),
        currency=currency,
        effective_from=effective_from or date(2026, 1, 1),
    )


@pytest.fixture
def table():
    t = RateTable()
    t.add(make_entry("1", rate="0.01"))
    t.add(make_entry("1212", rate="0.05"))  # more specific than "1"
    t.add(make_entry("44", rate="0.02"))
    t.add(make_entry("44", carrier="CARR-001", rate="0.015"))  # carrier override
    return t


def test_exact_country_prefix_match(table):
    entry = table.match("447911123456", "CARR-999")
    assert entry.prefix == "44"
    assert entry.rate_micros_per_min == 20000


def test_longest_prefix_wins(table):
    entry = table.match("12125551234", "CARR-999")
    assert entry.prefix == "1212"
    assert entry.rate_micros_per_min == 50000


def test_shorter_prefix_used_when_longer_not_present(table):
    entry = table.match("13105551234", "CARR-999")  # 1310..., not 1212
    assert entry.prefix == "1"


def test_carrier_specific_overrides_wildcard_at_same_depth(table):
    entry = table.match("447911123456", "CARR-001")
    assert entry.carrier == "CARR-001"
    assert entry.rate_micros_per_min == 15000


def test_wildcard_used_for_unknown_carrier(table):
    entry = table.match("447911123456", "CARR-UNKNOWN")
    assert entry.carrier == WILDCARD_CARRIER


def test_no_match_returns_none(table):
    assert table.match("999999999", "CARR-001") is None


def test_len_counts_entries(table):
    assert len(table) == 4


def test_load_csv(tmp_path):
    csv_path = tmp_path / "rates.csv"
    csv_path.write_text(
        "prefix,carrier,rate_per_min,increment_sec,min_duration_sec,connect_fee,currency,effective_from\n"
        "1,*,0.010000,60,0,0.00,USD,2026-01-01\n"
        "44,*,0.020000,6,6,0.01,USD,2026-01-01\n"
    )
    table = RateTable.load_csv(str(csv_path))
    assert len(table) == 2
    entry = table.match("447911123456", "ANY")
    assert entry.increment_sec == 6
    assert entry.min_duration_sec == 6
    assert entry.connect_fee_micros == 10000


def test_load_csv_missing_column_raises(tmp_path):
    csv_path = tmp_path / "bad.csv"
    csv_path.write_text("prefix,rate_per_min\n1,0.01\n")
    with pytest.raises(ValueError):
        RateTable.load_csv(str(csv_path))


def test_load_csv_parses_decimal_amounts_exactly(tmp_path):
    csv_path = tmp_path / "rates.csv"
    csv_path.write_text(
        "prefix,carrier,rate_per_min,increment_sec,min_duration_sec,connect_fee,currency,effective_from\n"
        "44,*,0.009350,60,0,0.000001,USD,2026-01-01\n"
        "49,*,0.0000005,60,0,0.0000004,USD,2026-01-01\n"
    )
    table = RateTable.load_csv(str(csv_path))
    uk = table.match("447911123456", "ANY")
    assert uk.rate_micros_per_min == 9350
    assert uk.connect_fee_micros == 1
    # Half-up quantization to whole micros: 0.5 -> 1, 0.4 -> 0.
    germany = table.match("491234567890", "ANY")
    assert germany.rate_micros_per_min == 1
    assert germany.connect_fee_micros == 0


def test_effective_date_selects_latest_version_on_or_before_call():
    table = RateTable()
    table.add(make_entry("44", rate="0.01", effective_from=date(2025, 1, 1)))
    table.add(make_entry("44", rate="0.03", effective_from=date(2026, 6, 1)))

    assert table.match("447911123456", "ANY", date(2024, 12, 31)) is None
    assert table.match("447911123456", "ANY", date(2025, 6, 1)).rate_micros_per_min == 10000
    assert table.match("447911123456", "ANY", date(2026, 5, 31)).rate_micros_per_min == 10000
    # effective_from is inclusive: the new rate applies on that date.
    assert table.match("447911123456", "ANY", date(2026, 6, 1)).rate_micros_per_min == 30000
    # Without a date the latest version wins, as before.
    assert table.match("447911123456", "ANY").rate_micros_per_min == 30000


def test_effective_date_falls_back_to_shorter_active_prefix():
    table = RateTable()
    table.add(make_entry("1", rate="0.01", effective_from=date(2025, 1, 1)))
    table.add(make_entry("1212", rate="0.05", effective_from=date(2026, 6, 1)))

    assert table.match("12125551234", "ANY", date(2026, 1, 1)).prefix == "1"
    assert table.match("12125551234", "ANY", date(2026, 6, 1)).prefix == "1212"


def test_effective_date_carrier_override_and_wildcard():
    table = RateTable()
    table.add(make_entry("44", rate="0.02", effective_from=date(2025, 1, 1)))
    table.add(make_entry("44", carrier="CARR-001", rate="0.015", effective_from=date(2026, 6, 1)))

    assert table.match("447911123456", "CARR-001", date(2026, 1, 1)).carrier == WILDCARD_CARRIER
    assert table.match("447911123456", "CARR-001", date(2026, 6, 1)).carrier == "CARR-001"
