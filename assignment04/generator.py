#!/usr/bin/env python3
"""Generate timestamped search queries and send them as JSON lines over TCP."""

import argparse
import json
import random
import signal
import socket
import string
import time
from datetime import datetime, timezone


POPULAR_QUERIES = ("a", "go", "cat", "big dat", "map sql", "red fox")
RUNNING = True


def random_word(rng: random.Random) -> str:
    return "".join(rng.choice(string.ascii_lowercase) for _ in range(rng.randint(1, 3)))


def generate_query(rng: random.Random) -> str:
    """Return a valid query; the small popular set deliberately creates duplicates."""
    if rng.random() < 0.8:
        query = rng.choice(POPULAR_QUERIES)
        words = query.split()
        if len(words) == 2 and rng.random() < 0.5:
            words.reverse()
        return " ".join(words)
    return " ".join(random_word(rng) for _ in range(rng.randint(1, 2)))


def event(query: str) -> str:
    return json.dumps(
        {"timestamp": datetime.now(timezone.utc).isoformat(), "query": query},
        separators=(",", ":"),
    ) + "\n"


def stop(_signum: int, _frame: object) -> None:
    global RUNNING
    RUNNING = False


def serve(host: str, port: int, interval: float, seed: int | None) -> None:
    rng = random.Random(seed)
    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as server:
        server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        server.bind((host, port))
        server.listen(1)
        server.settimeout(1.0)
        print(f"Generator listening on {host}:{port}; start streaming.py now.", flush=True)
        while RUNNING:
            try:
                connection, address = server.accept()
            except socket.timeout:
                continue
            print(f"Spark connected from {address[0]}:{address[1]}", flush=True)
            with connection:
                while RUNNING:
                    query = generate_query(rng)
                    try:
                        connection.sendall(event(query).encode("utf-8"))
                    except (BrokenPipeError, ConnectionResetError):
                        print("Client disconnected; waiting for another connection.", flush=True)
                        break
                    time.sleep(interval)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=9999)
    parser.add_argument("--interval", type=float, default=0.25, help="seconds between events")
    parser.add_argument("--seed", type=int, help="optional deterministic random seed")
    args = parser.parse_args()
    if not 0 < args.port < 65536 or args.interval <= 0:
        parser.error("port must be 1..65535 and interval must be positive")
    return args


if __name__ == "__main__":
    arguments = parse_args()
    serve(arguments.host, arguments.port, arguments.interval, arguments.seed)
