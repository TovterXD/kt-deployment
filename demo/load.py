import argparse
import threading
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor

from cluster.httpkit import ApiError, request


def main():
    parser = argparse.ArgumentParser(description="Send concurrent requests to the cluster")
    parser.add_argument("url", nargs="?", default="http://127.0.0.1:8080")
    parser.add_argument("--seconds", type=int, default=15)
    parser.add_argument("--clients", type=int, default=16)
    args = parser.parse_args()
    if not 1 <= args.seconds <= 300 or not 1 <= args.clients <= 64:
        parser.error("seconds must be in 1..300 and clients in 1..64")
    complete = threading.Event()

    def send():
        counts = Counter()
        while not complete.is_set():
            try:
                result = request(args.url.rstrip("/") + "/work?ms=600", timeout=8)
                counts[result["node"]] += 1
            except (ApiError, OSError):
                counts["errors"] += 1
                complete.wait(0.1)
        return counts

    with ThreadPoolExecutor(max_workers=args.clients) as pool:
        tasks = [pool.submit(send) for _ in range(args.clients)]
        try:
            time.sleep(args.seconds)
        finally:
            complete.set()
        totals = Counter()
        for task in tasks:
            totals.update(task.result())
    print(dict(totals))


if __name__ == "__main__":
    main()
