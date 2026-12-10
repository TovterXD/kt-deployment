import argparse
import os
import re
import socket
import subprocess
import sys
import threading
import time

from .httpkit import ApiError, integer, request, secret, serve


class Agent:
    def __init__(self, name, token, capacity):
        self.name = name
        self.token = token
        self.capacity = capacity
        self.lock = threading.Lock()
        self.replicas = {}

    def inventory(self):
        result = []
        for replica in list(self.replicas.values()):
            process = replica["process"]
            item = {key: replica[key] for key in ("id", "pid", "port")}
            item.update(uptime_seconds=0, state="down")
            if process.poll() is None:
                try:
                    health = request(f"http://127.0.0.1:{replica['port']}/health", timeout=0.2)
                    if health["id"] == replica["id"] and health["node"] == self.name:
                        item.update(uptime_seconds=health["uptime_seconds"], state="ready")
                except (OSError, ApiError, KeyError, ValueError):
                    pass
                if item["state"] != "ready" and time.monotonic() - replica["started"] < 4:
                    item["state"] = "starting"
            result.append(item)
        return result

    def launch(self, replica_id, config):
        if replica_id in self.replicas:
            return {"id": replica_id}
        if len(self.replicas) >= self.capacity:
            raise ApiError(409, "node capacity reached")
        duration = integer(config.get("work_ms"), "work_ms", 1, 3000)
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
        child_env = os.environ.copy()
        child_env.pop("CLUSTER_TOKEN", None)
        child_env.pop("ADMIN_TOKEN", None)
        try:
            process = subprocess.Popen(
                [sys.executable, "-m", "cluster.worker", "--id", replica_id,
                 "--node", self.name, "--port", str(port), "--work-ms", str(duration)],
                env=child_env,
            )
        except OSError as error:
            raise ApiError(503, "could not start worker") from error
        self.replicas[replica_id] = {
            "id": replica_id, "port": port, "pid": process.pid,
            "process": process, "started": time.monotonic(),
        }
        return {"id": replica_id}

    def stop(self, replica_id):
        replica = self.replicas[replica_id]
        process = replica["process"]
        if process.poll() is None:
            try:
                process.terminate()
                process.wait(timeout=1)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=1)
            except ProcessLookupError:
                process.wait(timeout=1)
        del self.replicas[replica_id]

    def route(self, handler, method, path, query):
        handler.require(self.token)
        if path == "/replicas" and method == "GET":
            with self.lock:
                return {"node": self.name, "capacity": self.capacity, "replicas": self.inventory()}
        match = re.fullmatch(r"/replicas/([0-9a-f]{32})(/work)?", path)
        if not match:
            raise ApiError(404, "route not found")
        replica_id, work = match.groups()
        with self.lock:
            if method == "PUT" and not work:
                return self.launch(replica_id, handler.body())
            replica = self.replicas.get(replica_id)
            if method == "DELETE" and not work:
                if replica:
                    self.stop(replica_id)
                return {"id": replica_id, "state": "removed"}
            if method != "GET" or not work:
                raise ApiError(404, "route not found")
            if not replica or replica["process"].poll() is not None:
                raise ApiError(503, "replica unavailable")
            port = replica["port"]
        try:
            result = request(f"http://127.0.0.1:{port}/work?{query}", timeout=4)
            if result["id"] == replica_id:
                return result
        except ApiError as error:
            if error.status == 400:
                raise error
        except (OSError, KeyError, ValueError):
            pass
        raise ApiError(503, "replica unavailable")

    def close(self):
        with self.lock:
            for replica_id in list(self.replicas):
                self.stop(replica_id)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Private node agent")
    parser.add_argument("--name", required=True)
    parser.add_argument("--bind", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=9101)
    parser.add_argument("--capacity", type=int, choices=range(1, 17), default=6)
    args = parser.parse_args()
    if not re.fullmatch(r"[a-zA-Z0-9_-]{1,32}", args.name):
        parser.error("invalid node name")
    agent = Agent(args.name, secret("CLUSTER_TOKEN"), args.capacity)
    try:
        serve(agent, args.bind, args.port)
    finally:
        agent.close()
