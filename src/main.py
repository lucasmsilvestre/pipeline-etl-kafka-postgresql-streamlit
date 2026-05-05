import logging
import os
import threading

from prometheus_client import start_http_server

from src.agents import ingest_agent, transform_agent, load_agent

logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s %(message)s")


def main():
    port = int(os.getenv("PROMETHEUS_PORT", "8000"))
    start_http_server(port)

    threads = [
        threading.Thread(target=ingest_agent.run, daemon=True, name="ingest"),
        threading.Thread(target=transform_agent.run, daemon=True, name="transform"),
        threading.Thread(target=load_agent.run, daemon=True, name="load"),
    ]
    for t in threads:
        t.start()

    threading.Event().wait()


if __name__ == "__main__":
    main()
