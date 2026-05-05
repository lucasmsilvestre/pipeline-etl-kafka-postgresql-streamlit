import logging
import time

import requests
from dotenv import load_dotenv

load_dotenv()

logger = logging.getLogger(__name__)


class BrapiClient:
    def __init__(self, token: str, base_url: str = "https://brapi.dev"):
        self.token = token
        self.base_url = base_url

    def get_quotes(self, tickers: list[str]) -> list[dict]:
        symbols = ",".join(tickers)
        url = f"{self.base_url}/api/quote/{symbols}"
        params = {"token": self.token}

        for attempt in range(3):
            try:
                response = requests.get(url, params=params, timeout=10)
                logger.info(
                    "brapi_request",
                    extra={"tickers": symbols, "status_code": response.status_code},
                )
                response.raise_for_status()
                return response.json().get("results", [])
            except requests.RequestException as exc:
                logger.warning(
                    "brapi_retry",
                    extra={"attempt": attempt + 1, "error": str(exc)},
                )
                if attempt < 2:
                    time.sleep(2 ** attempt)

        raise RuntimeError(f"Brapi unreachable after 3 attempts for tickers: {symbols}")
