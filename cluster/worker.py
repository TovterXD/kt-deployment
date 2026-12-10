import argparse
import time
from urllib.parse import parse_qs

from .httpkit import ApiError, integer, serve


class Worker:
    def __init__(self, replica_id, node, default_work_ms):
        self.replica_id = replica_id
        self.node = node
        self.default_work_ms = default_work_ms
        self.started = time.monotonic()

    def route(self, _handler, method, path, query):
        if method != "GET" or path not in ("/health", "/work"):
            raise ApiError(404, "route not found")
        result = {
            "id": self.replica_id,
            "node": self.node,
            "uptime_seconds": round(time.monotonic() - self.started, 2),
        }
        if path == "/work":
            work_ms = integer(int(parse_qs(query).get("ms", [self.default_work_ms])[0]), "ms", 1, 3000)
            time.sleep(work_ms / 1000)
            result.update(work_ms=work_ms, result="completed")
        return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Worker replica")
    parser.add_argument("--id", required=True)
    parser.add_argument("--node", required=True)
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--work-ms", type=int, required=True)
    args = parser.parse_args()
    serve(Worker(args.id, args.node, args.work_ms), "127.0.0.1", args.port)
