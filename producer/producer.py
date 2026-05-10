import os
import sys
import time
import random
import logging
from uuid import uuid4
from datetime import datetime, timezone

from confluent_kafka import Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import SerializationContext, MessageField, StringSerializer

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
log = logging.getLogger("warehouse-producer")

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
SCHEMA_REGISTRY_URL = os.getenv("SCHEMA_REGISTRY_URL", "http://schema-registry:8081")
TOPIC = "warehouse-events"

ZONES = [f"ZONE-{chr(c)}" for c in range(ord("A"), ord("H") + 1)]

SCHEMA_STR = open("/app/schemas/warehouse_event.avsc").read()

_product_counter = 0
known_products = []


def _next_product_id():
    global _product_counter
    _product_counter += 1
    return f"PRODUCT-{_product_counter}"


def _random_product():
    if not known_products or random.random() < 0.15:
        pid = _next_product_id()
        known_products.append(pid)
        return pid
    return random.choice(known_products)


def _event(event_type, **kw):
    base = {
        "event_id": str(uuid4()),
        "event_type": event_type,
        "timestamp": int(datetime.now(timezone.utc).timestamp() * 1000),
        "product_id": None,
        "zone_id": None,
        "from_zone_id": None,
        "to_zone_id": None,
        "quantity": None,
        "order_id": None,
        "order_items": None,
        "counted_quantity": None,
    }
    base.update(kw)
    return base


def make_received():
    return _event("PRODUCT_RECEIVED",
                  product_id=_random_product(),
                  zone_id=random.choice(ZONES),
                  quantity=random.randint(5, 500))


def make_shipped():
    return _event("PRODUCT_SHIPPED",
                  product_id=_random_product(),
                  zone_id=random.choice(ZONES),
                  quantity=random.randint(1, 50))


def make_moved():
    zones = random.sample(ZONES, 2)
    return _event("PRODUCT_MOVED",
                  product_id=_random_product(),
                  from_zone_id=zones[0],
                  to_zone_id=zones[1],
                  quantity=random.randint(1, 100))


def make_reserved():
    return _event("PRODUCT_RESERVED",
                  product_id=_random_product(),
                  zone_id=random.choice(ZONES),
                  quantity=random.randint(1, 30))


def make_released():
    return _event("PRODUCT_RELEASED",
                  product_id=_random_product(),
                  zone_id=random.choice(ZONES),
                  quantity=random.randint(1, 30))


def make_counted():
    return _event("INVENTORY_COUNTED",
                  product_id=_random_product(),
                  zone_id=random.choice(ZONES),
                  counted_quantity=random.randint(0, 500))


def make_order_created():
    items = [
        {"product_id": _random_product(),
         "zone_id": random.choice(ZONES),
         "quantity": random.randint(1, 15)}
        for _ in range(random.randint(1, 5))
    ]
    return _event("ORDER_CREATED",
                  order_id=f"ORD-{uuid4().hex[:8].upper()}",
                  order_items=items)


def make_order_completed(order_id):
    return _event("ORDER_COMPLETED", order_id=order_id)


def wait_for_kafka():
    from confluent_kafka.admin import AdminClient
    for attempt in range(60):
        try:
            admin = AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP})
            if admin.list_topics(timeout=5).topics is not None:
                log.info("Kafka ready")
                return
        except Exception:
            pass
        log.warning("Kafka not ready (attempt %d)", attempt + 1)
        time.sleep(3)
    log.error("Could not connect to Kafka")
    sys.exit(1)


def wait_for_schema_registry():
    import requests
    for attempt in range(60):
        try:
            if requests.get(f"{SCHEMA_REGISTRY_URL}/subjects", timeout=5).status_code == 200:
                log.info("Schema Registry ready")
                return
        except Exception:
            pass
        log.warning("Schema Registry not ready (attempt %d)", attempt + 1)
        time.sleep(3)
    log.error("Could not connect to Schema Registry")
    sys.exit(1)


def build_producer():
    sr = SchemaRegistryClient({"url": SCHEMA_REGISTRY_URL})
    serializer = AvroSerializer(sr, SCHEMA_STR, lambda e, ctx: e)
    return Producer({"bootstrap.servers": KAFKA_BOOTSTRAP}), serializer


def main():
    wait_for_kafka()
    wait_for_schema_registry()
    producer, serializer = build_producer()
    key_ser = StringSerializer("utf_8")

    def send(event):
        key = event.get("product_id") or event.get("order_id") or str(uuid4())
        producer.produce(
            topic=TOPIC,
            key=key_ser(key),
            value=serializer(event, SerializationContext(TOPIC, MessageField.VALUE)),
            on_delivery=lambda err, msg: (
                log.error("Delivery failed: %s", err) if err
                else log.info("Delivered to %s [%d] @ %d", msg.topic(), msg.partition(), msg.offset())
            ),
        )

    initial_count = random.randint(30, 50)
    log.info("Generating %d initial products", initial_count)
    for _ in range(initial_count):
        sku = _next_product_id()
        known_products.append(sku)
        for zone in random.sample(ZONES, random.randint(1, 4)):
            send(_event("PRODUCT_RECEIVED", product_id=sku, zone_id=zone, quantity=random.randint(20, 500)))
    producer.flush()
    log.info("Initial stock loaded: %d products", len(known_products))

    pending_orders = []
    generators = [
        (make_received, 3),
        (make_shipped, 2),
        (make_moved, 2),
        (make_reserved, 2),
        (make_released, 1),
        (make_counted, 1),
        (make_order_created, 2),
    ]
    fns, weights = zip(*generators)

    while True:
        event = random.choices(fns, weights=weights, k=1)[0]()
        if event["event_type"] == "ORDER_CREATED":
            pending_orders.append(event["order_id"])
        send(event)
        producer.flush()

        if pending_orders and random.random() < 0.3:
            send(make_order_completed(pending_orders.pop(0)))
            producer.flush()

        time.sleep(random.uniform(0.5, 2))


if __name__ == "__main__":
    main()
