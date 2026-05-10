import sys
import time
import logging

from confluent_kafka import Consumer, KafkaError
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import SerializationContext, MessageField
from cassandra.cluster import Cluster

from config import (
    KAFKA_BOOTSTRAP, SCHEMA_REGISTRY_URL,
    CASSANDRA_HOSTS, CASSANDRA_KEYSPACE,
    TOPIC, GROUP_ID,
)
from schema import CQL_CREATE_KEYSPACE, CQL_TABLES
from processor import WarehouseProcessor

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
log = logging.getLogger("warehouse-consumer")


def wait_for_cassandra():
    for attempt in range(60):
        try:
            cluster = Cluster(CASSANDRA_HOSTS)
            session = cluster.connect()
            session.execute(CQL_CREATE_KEYSPACE.format(keyspace=CASSANDRA_KEYSPACE))
            session.set_keyspace(CASSANDRA_KEYSPACE)
            for cql in CQL_TABLES:
                session.execute(cql)
            log.info("Cassandra ready, keyspace and tables created")
            return cluster, session
        except Exception as e:
            log.warning("Cassandra not ready (attempt %d): %s", attempt + 1, e)
            time.sleep(5)
    log.error("Could not connect to Cassandra")
    sys.exit(1)


def wait_for_schema_registry():
    import requests
    for attempt in range(60):
        try:
            r = requests.get(f"{SCHEMA_REGISTRY_URL}/subjects", timeout=5)
            if r.status_code == 200:
                log.info("Schema Registry ready")
                return
        except Exception:
            pass
        log.warning("Schema Registry not ready (attempt %d)", attempt + 1)
        time.sleep(3)
    log.error("Could not connect to Schema Registry")
    sys.exit(1)


def build_consumer():
    schema_registry_client = SchemaRegistryClient({"url": SCHEMA_REGISTRY_URL})
    avro_deserializer = AvroDeserializer(schema_registry_client)

    consumer = Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "group.id": GROUP_ID,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    consumer.subscribe([TOPIC])
    log.info("Kafka consumer subscribed to %s (group=%s)", TOPIC, GROUP_ID)
    return consumer, avro_deserializer


def main():
    wait_for_schema_registry()
    cluster, session = wait_for_cassandra()
    consumer, avro_deserializer = build_consumer()
    processor = WarehouseProcessor(session)

    log.info("Starting event processing loop")
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                log.error("Kafka error: %s", msg.error())
                continue

            try:
                event = avro_deserializer(
                    msg.value(),
                    SerializationContext(TOPIC, MessageField.VALUE),
                )
            except Exception:
                log.exception("Failed to deserialize message at offset %s", msg.offset())
                consumer.commit(message=msg)
                continue

            event_id = event["event_id"]
            event_type = event["event_type"]

            if processor.is_processed(event_id):
                log.info(
                    "Skipping duplicate event_id=%s type=%s offset=%s partition=%s",
                    event_id, event_type, msg.offset(), msg.partition(),
                )
                consumer.commit(message=msg)
                continue

            try:
                processor.process(event)
                consumer.commit(message=msg)
                log.info(
                    "Processed event_id=%s type=%s offset=%s partition=%s",
                    event_id, event_type, msg.offset(), msg.partition(),
                )
            except Exception:
                log.exception(
                    "Failed to process event_id=%s type=%s offset=%s partition=%s",
                    event_id, event_type, msg.offset(), msg.partition(),
                )

    except KeyboardInterrupt:
        log.info("Shutting down")
    finally:
        consumer.close()
        cluster.shutdown()


if __name__ == "__main__":
    main()
