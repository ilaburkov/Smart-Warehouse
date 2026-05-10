import time
from uuid import uuid4
from datetime import datetime, timezone


def _ts():
    return int(datetime.now(timezone.utc).timestamp() * 1000)


def _make_event(event_type, **kw):
    base = {
        "event_id": str(uuid4()),
        "event_type": event_type,
        "timestamp": _ts(),
        "product_id": None, "zone_id": None,
        "from_zone_id": None, "to_zone_id": None,
        "quantity": None, "order_id": None,
        "order_items": None, "counted_quantity": None,
    }
    base.update(kw)
    return base


def _inv_pz(s, pid, zid):
    r = s.execute(
        "SELECT available_quantity, reserved_quantity "
        "FROM inventory_by_product_zone WHERE product_id=%s AND zone_id=%s", (pid, zid),
    ).one()
    return (r.available_quantity or 0, r.reserved_quantity or 0) if r else (0, 0)


def _inv_z(s, zid, pid):
    r = s.execute(
        "SELECT available_quantity, reserved_quantity "
        "FROM inventory_by_zone WHERE zone_id=%s AND product_id=%s", (zid, pid),
    ).one()
    return (r.available_quantity or 0, r.reserved_quantity or 0) if r else (0, 0)


def _inv_p(s, pid):
    r = s.execute(
        "SELECT total_available, total_reserved FROM inventory_by_product WHERE product_id=%s", (pid,),
    ).one()
    return (r.total_available or 0, r.total_reserved or 0) if r else (0, 0)


def _order(s, oid):
    return s.execute("SELECT status FROM orders WHERE order_id=%s", (oid,)).one()


def _order_items(s, oid):
    return list(s.execute("SELECT product_id, zone_id, quantity FROM order_items WHERE order_id=%s", (oid,)))


def _processed(s, eid):
    return s.execute("SELECT event_id FROM processed_events WHERE event_id=%s", (eid,)).one() is not None


class TestProductReceived:
    def test_adds_to_empty_zone(self, cassandra_session, processor):
        processor.process(_make_event("PRODUCT_RECEIVED", product_id="P1", zone_id="Z-A", quantity=50))
        assert _inv_pz(cassandra_session, "P1", "Z-A") == (50, 0)
        assert _inv_p(cassandra_session, "P1") == (50, 0)
        assert _inv_z(cassandra_session, "Z-A", "P1") == (50, 0)

    def test_adds_to_existing(self, cassandra_session, processor):
        processor.process(_make_event("PRODUCT_RECEIVED", product_id="P1", zone_id="Z-A", quantity=30))
        processor.process(_make_event("PRODUCT_RECEIVED", product_id="P1", zone_id="Z-A", quantity=20))
        assert _inv_pz(cassandra_session, "P1", "Z-A") == (50, 0)

    def test_multiple_zones(self, cassandra_session, processor):
        processor.process(_make_event("PRODUCT_RECEIVED", product_id="P1", zone_id="Z-A", quantity=30))
        processor.process(_make_event("PRODUCT_RECEIVED", product_id="P1", zone_id="Z-B", quantity=20))
        assert _inv_pz(cassandra_session, "P1", "Z-A") == (30, 0)
        assert _inv_pz(cassandra_session, "P1", "Z-B") == (20, 0)
        assert _inv_p(cassandra_session, "P1") == (50, 0)

    def test_writes_event_log(self, cassandra_session, processor):
        processor.process(_make_event("PRODUCT_RECEIVED", product_id="P1", zone_id="Z-A", quantity=10))
        rows = list(cassandra_session.execute("SELECT event_id FROM event_log WHERE product_id='P1'"))
        assert len(rows) == 1

    def test_marks_processed(self, cassandra_session, processor):
        ev = _make_event("PRODUCT_RECEIVED", product_id="P1", zone_id="Z-A", quantity=10)
        processor.process(ev)
        assert _processed(cassandra_session, ev["event_id"])


class TestProductShipped:
    def test_reduces_quantity(self, cassandra_session, processor):
        processor.process(_make_event("PRODUCT_RECEIVED", product_id="P2", zone_id="Z-A", quantity=100))
        processor.process(_make_event("PRODUCT_SHIPPED", product_id="P2", zone_id="Z-A", quantity=30))
        assert _inv_pz(cassandra_session, "P2", "Z-A") == (70, 0)
        assert _inv_p(cassandra_session, "P2") == (70, 0)

    def test_floor_at_zero(self, cassandra_session, processor):
        processor.process(_make_event("PRODUCT_RECEIVED", product_id="P2", zone_id="Z-A", quantity=10))
        processor.process(_make_event("PRODUCT_SHIPPED", product_id="P2", zone_id="Z-A", quantity=25))
        assert _inv_pz(cassandra_session, "P2", "Z-A") == (0, 0)

    def test_from_empty_zone(self, cassandra_session, processor):
        processor.process(_make_event("PRODUCT_SHIPPED", product_id="P2", zone_id="Z-C", quantity=5))
        assert _inv_pz(cassandra_session, "P2", "Z-C") == (0, 0)

    def test_preserves_reserved(self, cassandra_session, processor):
        processor.process(_make_event("PRODUCT_RECEIVED", product_id="P2", zone_id="Z-A", quantity=50))
        processor.process(_make_event("PRODUCT_RESERVED", product_id="P2", zone_id="Z-A", quantity=10))
        processor.process(_make_event("PRODUCT_SHIPPED", product_id="P2", zone_id="Z-A", quantity=5))
        assert _inv_pz(cassandra_session, "P2", "Z-A") == (35, 10)


class TestProductMoved:
    def test_between_zones(self, cassandra_session, processor):
        processor.process(_make_event("PRODUCT_RECEIVED", product_id="P3", zone_id="Z-A", quantity=80))
        processor.process(_make_event("PRODUCT_MOVED", product_id="P3", from_zone_id="Z-A", to_zone_id="Z-B", quantity=30))
        assert _inv_pz(cassandra_session, "P3", "Z-A") == (50, 0)
        assert _inv_pz(cassandra_session, "P3", "Z-B") == (30, 0)

    def test_total_unchanged(self, cassandra_session, processor):
        processor.process(_make_event("PRODUCT_RECEIVED", product_id="P3", zone_id="Z-A", quantity=80))
        before = _inv_p(cassandra_session, "P3")
        processor.process(_make_event("PRODUCT_MOVED", product_id="P3", from_zone_id="Z-A", to_zone_id="Z-B", quantity=30))
        assert _inv_p(cassandra_session, "P3") == before

    def test_from_empty_zone(self, cassandra_session, processor):
        processor.process(_make_event("PRODUCT_MOVED", product_id="P3", from_zone_id="Z-C", to_zone_id="Z-D", quantity=10))
        assert _inv_pz(cassandra_session, "P3", "Z-C") == (0, 0)
        assert _inv_pz(cassandra_session, "P3", "Z-D") == (10, 0)

    def test_preserves_reserved(self, cassandra_session, processor):
        processor.process(_make_event("PRODUCT_RECEIVED", product_id="P3", zone_id="Z-A", quantity=80))
        processor.process(_make_event("PRODUCT_RESERVED", product_id="P3", zone_id="Z-A", quantity=20))
        processor.process(_make_event("PRODUCT_MOVED", product_id="P3", from_zone_id="Z-A", to_zone_id="Z-B", quantity=10))
        assert _inv_pz(cassandra_session, "P3", "Z-A")[1] == 20
        assert _inv_pz(cassandra_session, "P3", "Z-B")[1] == 0


class TestProductReserved:
    def test_reserves(self, cassandra_session, processor):
        processor.process(_make_event("PRODUCT_RECEIVED", product_id="P4", zone_id="Z-A", quantity=100))
        processor.process(_make_event("PRODUCT_RESERVED", product_id="P4", zone_id="Z-A", quantity=25))
        assert _inv_pz(cassandra_session, "P4", "Z-A") == (75, 25)
        assert _inv_p(cassandra_session, "P4") == (75, 25)

    def test_multiple(self, cassandra_session, processor):
        processor.process(_make_event("PRODUCT_RECEIVED", product_id="P4", zone_id="Z-A", quantity=100))
        processor.process(_make_event("PRODUCT_RESERVED", product_id="P4", zone_id="Z-A", quantity=10))
        processor.process(_make_event("PRODUCT_RESERVED", product_id="P4", zone_id="Z-A", quantity=15))
        assert _inv_pz(cassandra_session, "P4", "Z-A") == (75, 25)

    def test_more_than_available(self, cassandra_session, processor):
        processor.process(_make_event("PRODUCT_RECEIVED", product_id="P4", zone_id="Z-A", quantity=5))
        processor.process(_make_event("PRODUCT_RESERVED", product_id="P4", zone_id="Z-A", quantity=10))
        assert _inv_pz(cassandra_session, "P4", "Z-A") == (0, 10)


class TestProductReleased:
    def test_releases(self, cassandra_session, processor):
        processor.process(_make_event("PRODUCT_RECEIVED", product_id="P5", zone_id="Z-A", quantity=100))
        processor.process(_make_event("PRODUCT_RESERVED", product_id="P5", zone_id="Z-A", quantity=30))
        processor.process(_make_event("PRODUCT_RELEASED", product_id="P5", zone_id="Z-A", quantity=20))
        assert _inv_pz(cassandra_session, "P5", "Z-A") == (90, 10)
        assert _inv_p(cassandra_session, "P5") == (90, 10)

    def test_release_all(self, cassandra_session, processor):
        processor.process(_make_event("PRODUCT_RECEIVED", product_id="P5", zone_id="Z-A", quantity=50))
        processor.process(_make_event("PRODUCT_RESERVED", product_id="P5", zone_id="Z-A", quantity=50))
        processor.process(_make_event("PRODUCT_RELEASED", product_id="P5", zone_id="Z-A", quantity=50))
        assert _inv_pz(cassandra_session, "P5", "Z-A") == (50, 0)

    def test_more_than_reserved(self, cassandra_session, processor):
        processor.process(_make_event("PRODUCT_RECEIVED", product_id="P5", zone_id="Z-A", quantity=50))
        processor.process(_make_event("PRODUCT_RESERVED", product_id="P5", zone_id="Z-A", quantity=10))
        processor.process(_make_event("PRODUCT_RELEASED", product_id="P5", zone_id="Z-A", quantity=20))
        assert _inv_pz(cassandra_session, "P5", "Z-A") == (60, 0)


class TestInventoryCounted:
    def test_sets_quantity(self, cassandra_session, processor):
        processor.process(_make_event("PRODUCT_RECEIVED", product_id="P6", zone_id="Z-A", quantity=100))
        processor.process(_make_event("INVENTORY_COUNTED", product_id="P6", zone_id="Z-A", counted_quantity=80))
        assert _inv_pz(cassandra_session, "P6", "Z-A") == (80, 0)

    def test_adjusts_totals(self, cassandra_session, processor):
        processor.process(_make_event("PRODUCT_RECEIVED", product_id="P6", zone_id="Z-A", quantity=100))
        processor.process(_make_event("PRODUCT_RECEIVED", product_id="P6", zone_id="Z-B", quantity=50))
        processor.process(_make_event("INVENTORY_COUNTED", product_id="P6", zone_id="Z-A", counted_quantity=60))
        assert _inv_pz(cassandra_session, "P6", "Z-A") == (60, 0)
        assert _inv_pz(cassandra_session, "P6", "Z-B") == (50, 0)
        assert _inv_p(cassandra_session, "P6") == (110, 0)

    def test_to_zero(self, cassandra_session, processor):
        processor.process(_make_event("PRODUCT_RECEIVED", product_id="P6", zone_id="Z-A", quantity=100))
        processor.process(_make_event("INVENTORY_COUNTED", product_id="P6", zone_id="Z-A", counted_quantity=0))
        assert _inv_pz(cassandra_session, "P6", "Z-A") == (0, 0)
        assert _inv_p(cassandra_session, "P6") == (0, 0)

    def test_increase(self, cassandra_session, processor):
        processor.process(_make_event("PRODUCT_RECEIVED", product_id="P6", zone_id="Z-A", quantity=50))
        processor.process(_make_event("INVENTORY_COUNTED", product_id="P6", zone_id="Z-A", counted_quantity=120))
        assert _inv_pz(cassandra_session, "P6", "Z-A") == (120, 0)
        assert _inv_p(cassandra_session, "P6") == (120, 0)

    def test_preserves_reserved(self, cassandra_session, processor):
        processor.process(_make_event("PRODUCT_RECEIVED", product_id="P6", zone_id="Z-A", quantity=100))
        processor.process(_make_event("PRODUCT_RESERVED", product_id="P6", zone_id="Z-A", quantity=30))
        processor.process(_make_event("INVENTORY_COUNTED", product_id="P6", zone_id="Z-A", counted_quantity=50))
        assert _inv_pz(cassandra_session, "P6", "Z-A") == (50, 30)

    def test_empty_zone(self, cassandra_session, processor):
        processor.process(_make_event("INVENTORY_COUNTED", product_id="P6", zone_id="Z-X", counted_quantity=42))
        assert _inv_pz(cassandra_session, "P6", "Z-X") == (42, 0)
        assert _inv_p(cassandra_session, "P6") == (42, 0)


class TestOrderCreated:
    def test_creates_order(self, cassandra_session, processor):
        processor.process(_make_event("PRODUCT_RECEIVED", product_id="P7", zone_id="Z-A", quantity=100))
        processor.process(_make_event("ORDER_CREATED", order_id="O-1",
                              order_items=[{"product_id": "P7", "zone_id": "Z-A", "quantity": 5}]))
        assert _order(cassandra_session, "O-1").status == "CREATED"

    def test_reserves_items(self, cassandra_session, processor):
        processor.process(_make_event("PRODUCT_RECEIVED", product_id="P7", zone_id="Z-A", quantity=100))
        processor.process(_make_event("ORDER_CREATED", order_id="O-2",
                              order_items=[{"product_id": "P7", "zone_id": "Z-A", "quantity": 15}]))
        assert _inv_pz(cassandra_session, "P7", "Z-A") == (85, 15)
        assert _inv_p(cassandra_session, "P7") == (85, 15)

    def test_saves_items(self, cassandra_session, processor):
        processor.process(_make_event("PRODUCT_RECEIVED", product_id="P7", zone_id="Z-A", quantity=100))
        processor.process(_make_event("PRODUCT_RECEIVED", product_id="P8", zone_id="Z-B", quantity=200))
        processor.process(_make_event("ORDER_CREATED", order_id="O-3", order_items=[
            {"product_id": "P7", "zone_id": "Z-A", "quantity": 3},
            {"product_id": "P8", "zone_id": "Z-B", "quantity": 7},
        ]))
        assert len(_order_items(cassandra_session, "O-3")) == 2

    def test_multi_item_reservation(self, cassandra_session, processor):
        processor.process(_make_event("PRODUCT_RECEIVED", product_id="P7", zone_id="Z-A", quantity=100))
        processor.process(_make_event("PRODUCT_RECEIVED", product_id="P8", zone_id="Z-B", quantity=200))
        processor.process(_make_event("ORDER_CREATED", order_id="O-4", order_items=[
            {"product_id": "P7", "zone_id": "Z-A", "quantity": 10},
            {"product_id": "P8", "zone_id": "Z-B", "quantity": 20},
        ]))
        assert _inv_pz(cassandra_session, "P7", "Z-A") == (90, 10)
        assert _inv_pz(cassandra_session, "P8", "Z-B") == (180, 20)


class TestOrderCompleted:
    def test_completes(self, cassandra_session, processor):
        processor.process(_make_event("PRODUCT_RECEIVED", product_id="P9", zone_id="Z-A", quantity=100))
        processor.process(_make_event("ORDER_CREATED", order_id="O-10",
                              order_items=[{"product_id": "P9", "zone_id": "Z-A", "quantity": 10}]))
        processor.process(_make_event("ORDER_COMPLETED", order_id="O-10"))
        assert _order(cassandra_session, "O-10").status == "COMPLETED"

    def test_releases_reserved(self, cassandra_session, processor):
        processor.process(_make_event("PRODUCT_RECEIVED", product_id="P9", zone_id="Z-A", quantity=100))
        processor.process(_make_event("ORDER_CREATED", order_id="O-11",
                              order_items=[{"product_id": "P9", "zone_id": "Z-A", "quantity": 15}]))
        assert _inv_pz(cassandra_session, "P9", "Z-A") == (85, 15)
        processor.process(_make_event("ORDER_COMPLETED", order_id="O-11"))
        assert _inv_pz(cassandra_session, "P9", "Z-A") == (85, 0)
        assert _inv_p(cassandra_session, "P9") == (85, 0)

    def test_unknown_order(self, cassandra_session, processor):
        ev = _make_event("ORDER_COMPLETED", order_id="O-NONE")
        processor.process(ev)
        assert _processed(cassandra_session, ev["event_id"])

    def test_full_lifecycle(self, cassandra_session, processor):
        processor.process(_make_event("PRODUCT_RECEIVED", product_id="P10", zone_id="Z-A", quantity=50))
        processor.process(_make_event("PRODUCT_RECEIVED", product_id="P10", zone_id="Z-B", quantity=30))
        assert _inv_p(cassandra_session, "P10") == (80, 0)

        processor.process(_make_event("ORDER_CREATED", order_id="O-LIFE", order_items=[
            {"product_id": "P10", "zone_id": "Z-A", "quantity": 5},
            {"product_id": "P10", "zone_id": "Z-B", "quantity": 3},
        ]))
        assert _inv_pz(cassandra_session, "P10", "Z-A") == (45, 5)
        assert _inv_pz(cassandra_session, "P10", "Z-B") == (27, 3)
        assert _inv_p(cassandra_session, "P10") == (72, 8)

        processor.process(_make_event("ORDER_COMPLETED", order_id="O-LIFE"))
        assert _inv_pz(cassandra_session, "P10", "Z-A") == (45, 0)
        assert _inv_pz(cassandra_session, "P10", "Z-B") == (27, 0)
        assert _inv_p(cassandra_session, "P10") == (72, 0)
        assert _order(cassandra_session, "O-LIFE").status == "COMPLETED"


class TestIdempotency:
    def test_duplicate_not_skipped_without_check(self, cassandra_session, processor):
        ev = _make_event("PRODUCT_RECEIVED", product_id="PI1", zone_id="Z-A", quantity=50)
        processor.process(ev)
        assert processor.is_processed(ev["event_id"])
        processor.process(ev)
        assert _inv_pz(cassandra_session, "PI1", "Z-A") == (100, 0)

    def test_check_prevents_double_apply(self, cassandra_session, processor):
        ev = _make_event("PRODUCT_RECEIVED", product_id="PI2", zone_id="Z-A", quantity=40)
        assert not processor.is_processed(ev["event_id"])
        processor.process(ev)
        assert processor.is_processed(ev["event_id"])
        if not processor.is_processed(ev["event_id"]):
            processor.process(ev)
        assert _inv_pz(cassandra_session, "PI2", "Z-A") == (40, 0)

    def test_different_events_applied(self, cassandra_session, processor):
        ev1 = _make_event("PRODUCT_RECEIVED", product_id="PI3", zone_id="Z-A", quantity=30)
        ev2 = _make_event("PRODUCT_RECEIVED", product_id="PI3", zone_id="Z-A", quantity=20)
        processor.process(ev1)
        processor.process(ev2)
        assert _inv_pz(cassandra_session, "PI3", "Z-A") == (50, 0)
        assert processor.is_processed(ev1["event_id"])
        assert processor.is_processed(ev2["event_id"])

    def test_idempotent_shipped(self, cassandra_session, processor):
        processor.process(_make_event("PRODUCT_RECEIVED", product_id="PI4", zone_id="Z-A", quantity=100))
        ev = _make_event("PRODUCT_SHIPPED", product_id="PI4", zone_id="Z-A", quantity=10)
        processor.process(ev)
        if not processor.is_processed(ev["event_id"]):
            processor.process(ev)
        assert _inv_pz(cassandra_session, "PI4", "Z-A") == (90, 0)

    def test_idempotent_order(self, cassandra_session, processor):
        processor.process(_make_event("PRODUCT_RECEIVED", product_id="PI5", zone_id="Z-A", quantity=100))
        ev = _make_event("ORDER_CREATED", order_id="O-IDP",
                 order_items=[{"product_id": "PI5", "zone_id": "Z-A", "quantity": 10}])
        processor.process(ev)
        if not processor.is_processed(ev["event_id"]):
            processor.process(ev)
        assert _inv_pz(cassandra_session, "PI5", "Z-A") == (90, 10)


class TestDenormalizationConsistency:
    def test_all_tables_in_sync(self, cassandra_session, processor):
        processor.process(_make_event("PRODUCT_RECEIVED", product_id="PS", zone_id="Z-A", quantity=100))
        processor.process(_make_event("PRODUCT_RECEIVED", product_id="PS", zone_id="Z-B", quantity=50))
        processor.process(_make_event("PRODUCT_RESERVED", product_id="PS", zone_id="Z-A", quantity=20))
        processor.process(_make_event("PRODUCT_SHIPPED", product_id="PS", zone_id="Z-B", quantity=10))

        pz_a, pz_b = _inv_pz(cassandra_session, "PS", "Z-A"), _inv_pz(cassandra_session, "PS", "Z-B")
        assert pz_a == _inv_z(cassandra_session, "Z-A", "PS")
        assert pz_b == _inv_z(cassandra_session, "Z-B", "PS")
        totals = _inv_p(cassandra_session, "PS")
        assert totals == (pz_a[0] + pz_b[0], pz_a[1] + pz_b[1])

    def test_after_move(self, cassandra_session, processor):
        processor.process(_make_event("PRODUCT_RECEIVED", product_id="PM", zone_id="Z-A", quantity=100))
        processor.process(_make_event("PRODUCT_MOVED", product_id="PM", from_zone_id="Z-A", to_zone_id="Z-C", quantity=40))
        assert _inv_pz(cassandra_session, "PM", "Z-A") == _inv_z(cassandra_session, "Z-A", "PM") == (60, 0)
        assert _inv_pz(cassandra_session, "PM", "Z-C") == _inv_z(cassandra_session, "Z-C", "PM") == (40, 0)

    def test_after_count(self, cassandra_session, processor):
        processor.process(_make_event("PRODUCT_RECEIVED", product_id="PC", zone_id="Z-A", quantity=100))
        processor.process(_make_event("PRODUCT_RECEIVED", product_id="PC", zone_id="Z-B", quantity=50))
        processor.process(_make_event("INVENTORY_COUNTED", product_id="PC", zone_id="Z-A", counted_quantity=75))
        assert _inv_pz(cassandra_session, "PC", "Z-A") == _inv_z(cassandra_session, "Z-A", "PC") == (75, 0)
        assert _inv_p(cassandra_session, "PC") == (125, 0)


class TestComplexScenarios:
    def test_receive_reserve_ship(self, cassandra_session, processor):
        processor.process(_make_event("PRODUCT_RECEIVED", product_id="PQ", zone_id="Z-A", quantity=100))
        processor.process(_make_event("PRODUCT_RESERVED", product_id="PQ", zone_id="Z-A", quantity=30))
        processor.process(_make_event("PRODUCT_SHIPPED", product_id="PQ", zone_id="Z-A", quantity=20))
        assert _inv_pz(cassandra_session, "PQ", "Z-A") == (50, 30)

    def test_multiple_products_in_zone(self, cassandra_session, processor):
        for i in range(1, 4):
            processor.process(_make_event("PRODUCT_RECEIVED", product_id=f"M{i}", zone_id="Z-A", quantity=i * 10))
        rows = list(cassandra_session.execute("SELECT product_id FROM inventory_by_zone WHERE zone_id='Z-A'"))
        assert {r.product_id for r in rows} == {"M1", "M2", "M3"}

    def test_reserve_release_cycle(self, cassandra_session, processor):
        processor.process(_make_event("PRODUCT_RECEIVED", product_id="CY", zone_id="Z-A", quantity=100))
        for _ in range(5):
            processor.process(_make_event("PRODUCT_RESERVED", product_id="CY", zone_id="Z-A", quantity=10))
            processor.process(_make_event("PRODUCT_RELEASED", product_id="CY", zone_id="Z-A", quantity=10))
        assert _inv_pz(cassandra_session, "CY", "Z-A") == (100, 0)
        assert _inv_p(cassandra_session, "CY") == (100, 0)

    def test_event_log_ordering(self, cassandra_session, processor):
        for i in range(5):
            processor.process(_make_event("PRODUCT_RECEIVED", product_id="LG", zone_id="Z-A", quantity=10 + i))
            time.sleep(0.01)
        rows = list(cassandra_session.execute("SELECT event_time FROM event_log WHERE product_id='LG'"))
        assert len(rows) == 5
        times = [r.event_time for r in rows]
        assert times == sorted(times, reverse=True)

    def test_two_orders_same_product(self, cassandra_session, processor):
        processor.process(_make_event("PRODUCT_RECEIVED", product_id="PD", zone_id="Z-A", quantity=100))
        processor.process(_make_event("ORDER_CREATED", order_id="OA",
                              order_items=[{"product_id": "PD", "zone_id": "Z-A", "quantity": 10}]))
        processor.process(_make_event("ORDER_CREATED", order_id="OB",
                              order_items=[{"product_id": "PD", "zone_id": "Z-A", "quantity": 20}]))
        assert _inv_pz(cassandra_session, "PD", "Z-A") == (70, 30)
        processor.process(_make_event("ORDER_COMPLETED", order_id="OA"))
        assert _inv_pz(cassandra_session, "PD", "Z-A") == (70, 20)
        processor.process(_make_event("ORDER_COMPLETED", order_id="OB"))
        assert _inv_pz(cassandra_session, "PD", "Z-A") == (70, 0)

    def test_unknown_event_type(self, cassandra_session, processor):
        processor.process(_make_event("UNKNOWN_TYPE", product_id="PU", zone_id="Z-A", quantity=10))
        assert _inv_pz(cassandra_session, "PU", "Z-A") == (0, 0)
