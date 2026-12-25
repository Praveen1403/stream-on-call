"""Writes a steady stream of orders into Postgres."""
import logging
import os
import random
import time

import psycopg

RATE = float(os.environ.get("ORDERS_PER_SECOND", "5"))
BATCH = int(os.environ.get("ORDERS_PER_BATCH", "1"))
CUSTOMERS = [int(c) for c in os.environ.get("CUSTOMERS", "").split(",") if c] or range(1, 501)

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logging.info("started")
with psycopg.connect(os.environ["DATABASE_URL"], autocommit=True) as db:
    written, since = 0, time.monotonic()
    while True:
        with db.cursor() as cursor:
            cursor.executemany(
                "INSERT INTO orders (customer_id, amount_cents) VALUES (%s, %s)",
                [(random.choice(CUSTOMERS), random.randint(100, 50_000)) for _ in range(BATCH)],
            )
        written += BATCH
        if time.monotonic() - since >= 60:
            logging.info("wrote %d orders in the last %d s", written, time.monotonic() - since)
            written, since = 0, time.monotonic()
        time.sleep(BATCH / RATE)
