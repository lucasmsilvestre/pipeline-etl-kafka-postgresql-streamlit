import json
import logging
import os
import time

from kafka import KafkaProducer
from prometheus_client import Counter

from src.connectors.brapi_client import BrapiClient

logger = logging.getLogger(__name__)

ingest_events_total = Counter(
    "ingest_events_total",
    "Total de eventos ingeridos",
    ["ticker"],
)


def run():
    token = os.environ["BRAPI_TOKEN"]
    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    tickers = os.getenv("TICKERS", "PETR4,VALE3,ITUB4").split(",")

    client = BrapiClient(token=token)
    producer = KafkaProducer(
        bootstrap_servers=bootstrap,
        value_serializer=lambda v: json.dumps(v).encode(),
    )

    while True:
        try:
            quotes = client.get_quotes(tickers)
            for quote in quotes:
                producer.send("stocks.raw", value=quote)
                ticker = quote.get("symbol", "unknown")
                ingest_events_total.labels(ticker=ticker).inc()
                logger.info("ingest_published", extra={"ticker": ticker})
            producer.flush()
        except Exception as exc:
            logger.error("ingest_error", extra={"error": str(exc)})

        time.sleep(60)
