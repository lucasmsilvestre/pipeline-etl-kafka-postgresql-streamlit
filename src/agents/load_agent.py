import json
import logging
import os
import time

import psycopg2
from kafka import KafkaConsumer
from prometheus_client import Counter

from src.db.connection import get_connection, run_migrations

logger = logging.getLogger(__name__)

load_events_total = Counter(
    "load_events_total",
    "Eventos carregados no PostgreSQL",
    ["ticker"],
)

INSERT_SQL = """
INSERT INTO stock_quotes (symbol, price, currency, timestamp_epoch)
VALUES (%(symbol)s, %(price)s, %(currency)s, %(timestamp_epoch)s)
ON CONFLICT (symbol, timestamp_epoch) DO NOTHING
"""


def _get_conn_with_retry():
    for attempt in range(3):
        try:
            conn = get_connection()
            run_migrations(conn)
            return conn
        except Exception as exc:
            logger.warning("db_connect_retry", extra={"attempt": attempt + 1, "error": str(exc)})
            if attempt < 2:
                time.sleep(2 ** attempt)
    raise RuntimeError("PostgreSQL unreachable after 3 attempts")


def run():
    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")

    conn = _get_conn_with_retry()
    consumer = KafkaConsumer(
        "stocks.curated",
        bootstrap_servers=bootstrap,
        group_id="load-group",
        value_deserializer=lambda b: json.loads(b.decode()),
        auto_offset_reset="earliest",
    )

    for message in consumer:
        record = message.value
        ticker = record.get("symbol", "unknown")
        try:
            with conn.cursor() as cur:
                cur.execute(INSERT_SQL, record)
            conn.commit()
            load_events_total.labels(ticker=ticker).inc()
            logger.info("load_inserted", extra={"ticker": ticker, "price": record.get("price")})
        except psycopg2.OperationalError:
            conn = _get_conn_with_retry()
        except Exception as exc:
            conn.rollback()
            logger.error("load_error", extra={"ticker": ticker, "error": str(exc)})
