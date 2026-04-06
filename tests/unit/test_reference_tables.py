from cdr_billing.aggregation.aggregator import CountryLookup
from cdr_billing.generator.reference_data import CARRIERS, DESTINATION_PREFIXES
from cdr_billing.generator.reference_tables import (
    generate_country_prefix_rows,
    generate_rate_deck_rows,
    generate_routing_table_rows,
    write_all_reference_tables,
)
from cdr_billing.rating.rate_table import RateTable
from cdr_billing.routing.router import RoutingTable


def test_rate_deck_covers_every_destination_prefix():
    rows = generate_rate_deck_rows()
    prefixes_with_wildcard = {r["prefix"] for r in rows if r["carrier"] == "*"}
    expected = {p for p, _c, _w in DESTINATION_PREFIXES}
    assert prefixes_with_wildcard == expected


def test_routing_table_covers_every_carrier_for_every_prefix():
    rows = generate_routing_table_rows()
    by_prefix = {}
    for r in rows:
        by_prefix.setdefault(r["prefix"], set()).add(r["peer"])
    for prefix, _country, _weight in DESTINATION_PREFIXES:
        assert by_prefix[prefix] == set(CARRIERS)


def test_generated_tables_load_and_match(tmp_path):
    paths = write_all_reference_tables(str(tmp_path))
    rate_table = RateTable.load_csv(paths["rate_deck"])
    routing_table = RoutingTable.load_csv(paths["routing_table"])
    country_lookup = CountryLookup.load_csv(paths["country_prefixes"])

    assert rate_table.match("447911123456", "CARR-999") is not None
    assert routing_table.select_route("447911123456") is not None
    assert country_lookup.lookup("447911123456") == "UK"


def test_country_prefix_rows_match_reference_data():
    rows = generate_country_prefix_rows()
    assert len(rows) == len(DESTINATION_PREFIXES)
    assert {r["prefix"] for r in rows} == {p for p, _c, _w in DESTINATION_PREFIXES}
