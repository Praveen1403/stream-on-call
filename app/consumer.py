"""Reads order changes from Kafka. A message it cannot handle crashes it, like a real service."""
import json
import logging
import os
import signal
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed

from confluent_kafka import Consumer, KafkaException

WORKERS = 3  # one per partition
ORDER_SECONDS = float(os.environ.get("ORDER_SECONDS", "0.05"))  # work done for each order

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
stop = threading.Event()


def work():
    next_offset = {}
    consumer = Consumer({
        "bootstrap.servers": "kafka:19092",
        "group.id": "order-consumer",
        "auto.offset.reset": "earliest",
        "enable.auto.offset.store": False,  # store only after the order is handled
        "auto.commit.interval.ms": 1000,
        # orders take time to handle, so do not hoard them in memory
        "queued.min.messages": 50,
        "fetch.message.max.bytes": 16384,
    })
    consumer.subscribe(["shop.public.orders"], on_revoke=lambda *_: next_offset.clear())
    handled = 0
    try:
        while not stop.is_set():
            message = consumer.poll(1.0)
            if message is None:
                continue
            if message.error():
                if message.error().retriable() or not message.error().fatal():
                    logging.warning("kafka: %s", message.error())
                    continue
                raise KafkaException(message.error())
            partition, offset = message.partition(), message.offset()
            if offset > next_offset.get(partition, offset):
                logging.warning("partition %d: offsets %d to %d are gone, %d orders not handled",
                                partition, next_offset[partition], offset - 1, offset - next_offset[partition])
            next_offset[partition] = offset + 1
            if message.value() is not None:  # deletes leave empty tombstones
                try:
                    order = json.loads(message.value())
                    int(order["amount_cents"])
                except Exception:
                    logging.error("cannot handle partition %d offset %d", partition, offset)
                    raise
                time.sleep(ORDER_SECONDS)
                handled += 1
                if handled % 100 == 0:
                    logging.info("handled %d orders from partition %d", handled, partition)
            consumer.store_offsets(message)
    finally:
        stop.set()  # one worker failing takes the whole service down
        consumer.close()


signal.signal(signal.SIGTERM, lambda *_: stop.set())
logging.info("started")
with ThreadPoolExecutor(WORKERS) as pool:
    for future in as_completed([pool.submit(work) for _ in range(WORKERS)]):
        future.result()
logging.info("stopped")
