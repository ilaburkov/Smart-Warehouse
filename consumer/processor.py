import json
import logging
from datetime import datetime, timezone

from cassandra.query import BatchStatement

import queries

log = logging.getLogger("warehouse-consumer")


class WarehouseProcessor:
    def __init__(self, session):
        self.session = session
        self._prepare_statements()

    def _prepare_statements(self):
        self.check_processed = self.session.prepare(queries.CHECK_PROCESSED)
        self.insert_processed = self.session.prepare(queries.INSERT_PROCESSED)
        self.select_inv_pz = self.session.prepare(queries.SELECT_INV_PZ)
        self.update_inv_pz = self.session.prepare(queries.UPDATE_INV_PZ)
        self.update_inv_z = self.session.prepare(queries.UPDATE_INV_Z)
        self.select_inv_p = self.session.prepare(queries.SELECT_INV_P)
        self.update_inv_p = self.session.prepare(queries.UPDATE_INV_P)
        self.insert_order = self.session.prepare(queries.INSERT_ORDER)
        self.update_order_status = self.session.prepare(queries.UPDATE_ORDER_STATUS)
        self.insert_order_item = self.session.prepare(queries.INSERT_ORDER_ITEM)
        self.select_order = self.session.prepare(queries.SELECT_ORDER)
        self.select_order_items = self.session.prepare(queries.SELECT_ORDER_ITEMS)
        self.insert_event_log = self.session.prepare(queries.INSERT_EVENT_LOG)

    def _get_inventory(self, product_id, zone_id):
        row = self.session.execute(self.select_inv_pz, (product_id, zone_id)).one()
        if row:
            return row.available_quantity or 0, row.reserved_quantity or 0
        return 0, 0

    def _get_product_totals(self, product_id):
        row = self.session.execute(self.select_inv_p, (product_id,)).one()
        if row:
            return row.total_available or 0, row.total_reserved or 0
        return 0, 0

    def _add_inventory(self, batch, pid, zid, avail, reserved):
        batch.add(self.update_inv_pz, (pid, zid, avail, reserved))
        batch.add(self.update_inv_z, (zid, pid, avail, reserved))

    def _add_totals(self, batch, pid, total_avail, total_reserved):
        batch.add(self.update_inv_p, (pid, total_avail, total_reserved))

    def _add_log(self, batch, pid, event):
        batch.add(
            self.insert_event_log,
            (
                pid,
                datetime.fromtimestamp(event["timestamp"] / 1000, tz=timezone.utc),
                event["event_id"],
                event["event_type"],
                json.dumps({k: v for k, v in event.items() if k not in ("event_id", "event_type", "timestamp")}),
            ),
        )

    def _commit_batch(self, batch, event_id):
        batch.add(self.insert_processed, (event_id, datetime.now(timezone.utc)))
        self.session.execute(batch)

    def is_processed(self, event_id):
        return self.session.execute(self.check_processed, (event_id,)).one() is not None

    def process(self, event):
        handler = {
            "PRODUCT_RECEIVED": self._handle_simple,
            "PRODUCT_SHIPPED": self._handle_simple,
            "PRODUCT_RESERVED": self._handle_simple,
            "PRODUCT_RELEASED": self._handle_simple,
            "PRODUCT_MOVED": self._handle_moved,
            "INVENTORY_COUNTED": self._handle_counted,
            "ORDER_CREATED": self._handle_order_created,
            "ORDER_COMPLETED": self._handle_order_completed,
        }.get(event["event_type"])

        if handler is None:
            log.warning("Unknown event type: %s", event["event_type"])
            return

        handler(event)

    def _handle_simple(self, event):
        avail_d, reserved_d = {
            "PRODUCT_RECEIVED": (1, 0),
            "PRODUCT_SHIPPED":  (-1, 0),
            "PRODUCT_RESERVED": (-1, 1),
            "PRODUCT_RELEASED": (1, -1),
        }[event["event_type"]]

        pid, zid, qty = event["product_id"], event["zone_id"], event["quantity"]
        avail, reserved = self._get_inventory(pid, zid)
        total_avail, total_reserved = self._get_product_totals(pid)

        batch = BatchStatement()
        self._add_inventory(batch, pid, zid,
                            max(avail + avail_d * qty, 0),
                            max(reserved + reserved_d * qty, 0))
        self._add_totals(batch, pid,
                         max(total_avail + avail_d * qty, 0),
                         max(total_reserved + reserved_d * qty, 0))
        self._add_log(batch, pid, event)
        self._commit_batch(batch, event["event_id"])

    def _handle_moved(self, event):
        pid = event["product_id"]
        from_z, to_z = event["from_zone_id"], event["to_zone_id"]
        qty = event["quantity"]

        avail_from, res_from = self._get_inventory(pid, from_z)
        avail_to, res_to = self._get_inventory(pid, to_z)

        batch = BatchStatement()
        self._add_inventory(batch, pid, from_z, max(avail_from - qty, 0), res_from)
        self._add_inventory(batch, pid, to_z, avail_to + qty, res_to)
        self._add_log(batch, pid, event)
        self._commit_batch(batch, event["event_id"])

    def _handle_counted(self, event):
        pid, zid = event["product_id"], event["zone_id"]
        counted = event["counted_quantity"]
        avail, reserved = self._get_inventory(pid, zid)
        total_avail, total_reserved = self._get_product_totals(pid)

        batch = BatchStatement()
        self._add_inventory(batch, pid, zid, counted, reserved)
        self._add_totals(batch, pid, total_avail + (counted - avail), total_reserved)
        self._add_log(batch, pid, event)
        self._commit_batch(batch, event["event_id"])

    def _handle_order_created(self, event):
        order_id = event["order_id"]
        now = datetime.now(timezone.utc)

        batch = BatchStatement()
        batch.add(self.insert_order, (order_id, "CREATED", now, now))

        product_deltas = {}
        for item in event["order_items"]:
            pid, zid, qty = item["product_id"], item["zone_id"], item["quantity"]
            batch.add(self.insert_order_item, (order_id, pid, zid, qty))
            avail, reserved = self._get_inventory(pid, zid)
            self._add_inventory(batch, pid, zid, max(avail - qty, 0), reserved + qty)
            self._add_log(batch, pid, event)
            product_deltas[pid] = product_deltas.get(pid, 0) + qty

        for pid, total_qty in product_deltas.items():
            ta, tr = self._get_product_totals(pid)
            self._add_totals(batch, pid, max(ta - total_qty, 0), tr + total_qty)

        self._commit_batch(batch, event["event_id"])

    def _handle_order_completed(self, event):
        order_id = event["order_id"]
        now = datetime.now(timezone.utc)

        if not self.session.execute(self.select_order, (order_id,)).one():
            log.warning("ORDER_COMPLETED for unknown order %s", order_id)
            batch = BatchStatement()
            self._commit_batch(batch, event["event_id"])
            return

        items = self.session.execute(self.select_order_items, (order_id,))

        batch = BatchStatement()
        batch.add(self.update_order_status, ("COMPLETED", now, order_id))

        product_deltas = {}
        for item in items:
            pid, zid, qty = item.product_id, item.zone_id, item.quantity
            avail, reserved = self._get_inventory(pid, zid)
            self._add_inventory(batch, pid, zid, avail, max(reserved - qty, 0))
            self._add_log(batch, pid, event)
            product_deltas[pid] = product_deltas.get(pid, 0) + qty

        for pid, total_qty in product_deltas.items():
            ta, tr = self._get_product_totals(pid)
            self._add_totals(batch, pid, ta, max(tr - total_qty, 0))

        self._commit_batch(batch, event["event_id"])
