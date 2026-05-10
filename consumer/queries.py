CHECK_PROCESSED = "SELECT event_id FROM processed_events WHERE event_id = ?"
INSERT_PROCESSED = "INSERT INTO processed_events (event_id, processed_at) VALUES (?, ?)"

SELECT_INV_PZ = (
    "SELECT available_quantity, reserved_quantity "
    "FROM inventory_by_product_zone WHERE product_id = ? AND zone_id = ?"
)
UPDATE_INV_PZ = (
    "INSERT INTO inventory_by_product_zone "
    "(product_id, zone_id, available_quantity, reserved_quantity) VALUES (?, ?, ?, ?)"
)
UPDATE_INV_Z = (
    "INSERT INTO inventory_by_zone "
    "(zone_id, product_id, available_quantity, reserved_quantity) VALUES (?, ?, ?, ?)"
)
SELECT_INV_P = "SELECT total_available, total_reserved FROM inventory_by_product WHERE product_id = ?"
UPDATE_INV_P = (
    "INSERT INTO inventory_by_product "
    "(product_id, total_available, total_reserved) VALUES (?, ?, ?)"
)

INSERT_ORDER = "INSERT INTO orders (order_id, status, created_at, updated_at) VALUES (?, ?, ?, ?)"
UPDATE_ORDER_STATUS = "UPDATE orders SET status = ?, updated_at = ? WHERE order_id = ?"
INSERT_ORDER_ITEM = "INSERT INTO order_items (order_id, product_id, zone_id, quantity) VALUES (?, ?, ?, ?)"
SELECT_ORDER = "SELECT status FROM orders WHERE order_id = ?"
SELECT_ORDER_ITEMS = "SELECT product_id, zone_id, quantity FROM order_items WHERE order_id = ?"

INSERT_EVENT_LOG = (
    "INSERT INTO event_log "
    "(product_id, event_time, event_id, event_type, details) VALUES (?, ?, ?, ?, ?)"
)
