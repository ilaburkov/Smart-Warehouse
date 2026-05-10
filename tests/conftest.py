import sys
import os
import pytest
from cassandra.cluster import Cluster

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "consumer"))

from schema import CQL_CREATE_KEYSPACE, CQL_TABLES
from processor import WarehouseProcessor

TEST_KEYSPACE = "warehouse_test"

TRUNCATE_TABLES = [
    "inventory_by_product_zone",
    "inventory_by_product",
    "inventory_by_zone",
    "orders",
    "order_items",
    "processed_events",
    "event_log",
]


@pytest.fixture(scope="session")
def cassandra_session():
    cluster = Cluster(["127.0.0.1"])
    session = cluster.connect()
    session.execute(CQL_CREATE_KEYSPACE.format(keyspace=TEST_KEYSPACE))
    session.set_keyspace(TEST_KEYSPACE)
    for cql in CQL_TABLES:
        session.execute(cql)
    yield session
    cluster.shutdown()


@pytest.fixture(autouse=True)
def clean_tables(cassandra_session):
    for table in TRUNCATE_TABLES:
        cassandra_session.execute(f"TRUNCATE {table}")
    yield


@pytest.fixture
def processor(cassandra_session):
    return WarehouseProcessor(cassandra_session)
