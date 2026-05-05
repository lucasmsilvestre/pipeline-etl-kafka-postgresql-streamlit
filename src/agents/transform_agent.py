import json
import logging
import os
from datetime import datetime, timezone
from typing import Union

from kafka import KafkaConsumer, KafkaProducer
from prometheus_client import Counter
from pydantic import BaseModel, ValidationError, field_validator

logger = logging.getLogger(__name__)

transform_valid_total = Counter(
    "transform_valid_total",
    "Eventos transformados com sucesso",
    ["ticker"],
)
transform_invalid_total = Counter(
    "transform_invalid_total",
    "Eventos inválidos enviados para DLQ",
    ["ticker"],
)


class RawQuote(BaseModel):
    symbol: str
    regularMarketPrice: float
    regularMarketTime: Union[int, str]
    currency: str

    @field_validator("regularMarketPrice")
    @classmethod
    def price_positive(cls, v: float) -> float:
        if v <= 0:
            raise ValueError("price must be positive")
        return v

    def timestamp_as_epoch(self) -> int:
        t = self.regularMarketTime
        if isinstance(t, int):
            return t
        return int(datetime.fromisoformat(t.replace("Z", "+00:00")).timestamp())


def run():
    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")

    consumer = KafkaConsumer(
        "stocks.raw",
        bootstrap_servers=bootstrap,
        group_id="transform-group",
        value_deserializer=lambda b: json.loads(b.decode()),
        auto_offset_reset="earliest",
    )
    producer = KafkaProducer(
        bootstrap_servers=bootstrap,
        value_serializer=lambda v: json.dumps(v).encode(),
    )

    for message in consumer:
        payload = message.value
        ticker = payload.get("symbol", "unknown")
        try:
            quote = RawQuote(**payload)
            curated = {
                "symbol": quote.symbol,
                "price": quote.regularMarketPrice,
                "timestamp_epoch": quote.timestamp_as_epoch(),
                "currency": quote.currency,
            }
            producer.send("stocks.curated", value=curated)
            transform_valid_total.labels(ticker=ticker).inc()
            logger.info("transform_valid", extra={"ticker": ticker})
        except (ValidationError, Exception) as exc:
            dlq_payload = {**payload, "error": str(exc)}
            producer.send("stocks.dlq", value=dlq_payload)
            transform_invalid_total.labels(ticker=ticker).inc()
            logger.warning("transform_invalid", extra={"ticker": ticker, "error": str(exc)})
