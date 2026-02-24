import pytest

from cdr_billing.routing.router import RouteEntry, RoutingTable


def entry(prefix, peer, cost="0.01", priority=10, enabled=True):
    return RouteEntry(
        prefix=prefix,
        peer=peer,
        cost_micros_per_min=round(float(cost) * 1_000_000),
        priority=priority,
        enabled=enabled,
    )


@pytest.fixture
def table():
    t = RoutingTable()
    t.add(entry("44", "PEER-A", cost="0.015", priority=10))
    t.add(entry("44", "PEER-B", cost="0.012", priority=10))  # cheaper, same priority
    t.add(entry("44", "PEER-C", cost="0.020", priority=1))  # preferred tier, pricier
    t.add(entry("44207", "PEER-D", cost="0.025", priority=10))  # more specific prefix
    return t


def test_priority_tier_wins_over_cheaper_lower_priority(table):
    route = table.select_route("447911123456")
    assert route.peer == "PEER-C"  # priority=1 beats cheaper priority=10 peers


def test_cost_breaks_tie_within_priority(table):
    t = RoutingTable()
    t.add(entry("44", "EXPENSIVE", cost="0.02", priority=10))
    t.add(entry("44", "CHEAP", cost="0.01", priority=10))
    route = t.select_route("447911123456")
    assert route.peer == "CHEAP"


def test_more_specific_prefix_tried_first(table):
    route = table.select_route("442075551234")
    assert route.peer == "PEER-D"


def test_falls_back_to_less_specific_when_specific_excluded(table):
    route = table.select_route("442075551234", exclude_peers=frozenset(["PEER-D"]))
    assert route.peer == "PEER-C"  # falls back to the "44" level


def test_exclude_all_returns_none(table):
    route = table.select_route(
        "442075551234", exclude_peers=frozenset(["PEER-A", "PEER-B", "PEER-C", "PEER-D"])
    )
    assert route is None


def test_disabled_peer_is_skipped():
    t = RoutingTable()
    t.add(entry("44", "DISABLED", cost="0.001", priority=1, enabled=False))
    t.add(entry("44", "ACTIVE", cost="0.05", priority=10, enabled=True))
    route = t.select_route("447911123456")
    assert route.peer == "ACTIVE"


def test_no_match_returns_none(table):
    assert table.select_route("999999999") is None


def test_cost_for_specific_peer(table):
    route = table.cost_for_peer("447911123456", "PEER-A")
    assert route.peer == "PEER-A"
    assert route.cost_micros_per_min == 15000


def test_cost_for_unknown_peer_returns_none(table):
    assert table.cost_for_peer("447911123456", "PEER-NOPE") is None


def test_load_csv(tmp_path):
    csv_path = tmp_path / "routes.csv"
    csv_path.write_text(
        "prefix,peer,cost_per_min,priority,enabled\n"
        "44,PEER-A,0.015,10,true\n"
        "44,PEER-B,0.012,1,true\n"
    )
    table = RoutingTable.load_csv(str(csv_path))
    assert len(table) == 2
    route = table.select_route("447911123456")
    assert route.peer == "PEER-B"
