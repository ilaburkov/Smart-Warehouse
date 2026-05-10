CQL_CREATE_KEYSPACE = """
CREATE KEYSPACE IF NOT EXISTS {keyspace}
WITH replication = {{'class': 'SimpleStrategy', 'replication_factor': 1}}
"""

CQL_TABLES = [
    """
    CREATE TABLE IF NOT EXISTS inventory_by_product_zone (
        product_id text,
        zone_id text,
        available_quantity int,
        reserved_quantity int,
        PRIMARY KEY (product_id, zone_id)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS inventory_by_product (
        product_id text,
        total_available int,
        total_reserved int,
        PRIMARY KEY (product_id)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS inventory_by_zone (
        zone_id text,
        product_id text,
        available_quantity int,
        reserved_quantity int,
        PRIMARY KEY (zone_id, product_id)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS orders (
        order_id text,
        status text,
        created_at timestamp,
        updated_at timestamp,
        PRIMARY KEY (order_id)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS order_items (
        order_id text,
        product_id text,
        zone_id text,
        quantity int,
        PRIMARY KEY (order_id, product_id, zone_id)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS processed_events (
        event_id text,
        processed_at timestamp,
        PRIMARY KEY (event_id)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS event_log (
        product_id text,
        event_time timestamp,
        event_id text,
        event_type text,
        details text,
        PRIMARY KEY (product_id, event_time, event_id)
    ) WITH CLUSTERING ORDER BY (event_time DESC, event_id ASC)
    """,
]
