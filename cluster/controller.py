import argparse
import ipaddress
import json
import threading
import time
import uuid
from collections import Counter, deque
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

from .httpkit import ApiError, integer, request, secret, serve


def agent_url(value):
    try:
        url = urlsplit(value)
        host = ipaddress.IPv4Address(url.hostname)
        if (url.scheme != "http" or not host.is_private or host.is_unspecified
                or host.is_link_local or not url.port or url.username is not None
                or url.path not in ("", "/") or url.query or url.fragment):
            raise ValueError
        return f"http://{host}:{url.port}"
    except (TypeError, ValueError, AttributeError) as error:
        raise ApiError(400, "agent must be http://PRIVATE_IPV4:PORT") from error


class Controller:
    def __init__(self, config, token, admin_token):
        self.token = token
        self.admin_token = admin_token
        self.maximum = integer(config.get("max_replicas", 8), "max_replicas", 1, 32)
        self.work_ms = integer(config.get("work_ms", 250), "work_ms", 1, 3000)
        self.state_file = Path(config["state_file"]) if config.get("state_file") else None
        settings = config
        if self.state_file and self.state_file.exists():
            settings = json.loads(self.state_file.read_text(encoding="utf-8"))
        self.manual = integer(settings.get("replicas", 2), "replicas", 1, self.maximum)
        self.target = self.manual
        self.hosts = list(dict.fromkeys(agent_url(url) for url in settings.get("agents", [])))
        if len(self.hosts) > 16:
            raise ApiError(400, "at most 16 agents")
        self.lock = threading.Lock()
        self.stopping = threading.Event()
        self.nodes = {}
        self.replicas = {}
        self.events = deque(maxlen=80)
        self.inflight = Counter()
        self.draining = set()
        self.cursor = 0
        self.high = 0
        self.idle = 0
        self.next_scale = 0.0

    def persist(self, manual, hosts):
        if not self.state_file:
            return
        temporary = self.state_file.with_suffix(".tmp")
        try:
            temporary.write_text(json.dumps({"replicas": manual, "agents": hosts}), encoding="utf-8")
            temporary.replace(self.state_file)
        except OSError as error:
            raise ApiError(500, "could not save cluster configuration") from error

    def event(self, action, **details):
        self.events.append({"time": datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
                            "event": action, **details})

    def status(self):
        with self.lock:
            by_node = Counter(row["agent"] for row in self.replicas.values() if row["state"] == "ready")
            return {
                "desired_replicas": self.target,
                "manual_replicas": self.manual,
                "ready_replicas": sum(by_node.values()),
                "in_flight": sum(self.inflight.values()),
                "nodes": [{"name": row["name"], "state": row["state"], "ready": by_node[url]}
                          for url, row in self.nodes.items()],
                "replicas": [dict(id=rid, node=row["node"], state=row["state"],
                                  uptime_seconds=row["uptime_seconds"], in_flight=self.inflight[rid])
                             for rid, row in self.replicas.items()],
                "events": list(self.events),
            }

    def route(self, handler, method, path, query):
        if method == "GET" and path == "/status":
            return self.status()
        if method == "GET" and path == "/work":
            ms = integer(int(parse_qs(query).get("ms", [self.work_ms])[0]), "ms", 1, 3000)
            return self.proxy(ms)
        if method != "PUT" or path not in ("/replicas", "/nodes"):
            raise ApiError(404, "route not found")
        handler.require(self.admin_token)
        body = handler.body()
        with self.lock:
            if path == "/replicas":
                count = integer(body.get("count"), "count", 1, self.maximum)
                self.persist(count, self.hosts)
                self.manual = self.target = count
                self.high = self.idle = 0
                self.next_scale = time.monotonic() + 5
                self.event("manual_target", desired=count)
                return {"desired_replicas": count}
            url = agent_url(body.get("url"))
            if url not in self.hosts:
                if len(self.hosts) >= 16:
                    raise ApiError(409, "agent limit reached")
                hosts = [*self.hosts, url]
                self.persist(self.manual, hosts)
                self.hosts = hosts
                self.event("node_registered")
            return {"url": url, "registered": True}

    def proxy(self, ms):
        attempted = set()
        for _ in range(3):
            with self.lock:
                choices = [(rid, row["agent"]) for rid, row in self.replicas.items()
                           if row["state"] == "ready" and rid not in attempted and rid not in self.draining]
                if not choices:
                    raise ApiError(503, "no available replicas")
                if sum(self.inflight.values()) >= 128:
                    raise ApiError(503, "controller is busy")
                minimum = min(self.inflight[rid] for rid, _ in choices)
                least_busy = [(rid, url) for rid, url in choices if self.inflight[rid] == minimum]
                rid, url = least_busy[self.cursor % len(least_busy)]
                self.cursor += 1
                self.inflight[rid] += 1
            attempted.add(rid)
            try:
                return request(f"{url}/replicas/{rid}/work?ms={ms}", token=self.token, timeout=4.5)
            except (OSError, ApiError, ValueError):
                pass
            finally:
                with self.lock:
                    self.inflight[rid] -= 1
                    if self.inflight[rid] == 0:
                        del self.inflight[rid]
        raise ApiError(503, "no available replicas")

    def poll(self, url):
        try:
            report = request(f"{url}/replicas", token=self.token, timeout=1.2)
            if not isinstance(report["node"], str) or not isinstance(report["replicas"], list):
                return None
            integer(report["capacity"], "capacity", 1, 16)
            for row in report["replicas"]:
                if row["state"] not in ("ready", "starting", "down") or not isinstance(row["id"], str):
                    return None
                if not isinstance(row["uptime_seconds"], (int, float)):
                    return None
            return report
        except (OSError, ApiError, ValueError, TypeError, KeyError):
            return None

    def observe(self, urls, reports):
        nodes, replicas = {}, {}
        names = set()
        for url, report in zip(urls, reports):
            old = self.nodes.get(url, {})
            if report and report["node"] not in names:
                name = report["node"]
                names.add(name)
                nodes[url] = {"name": name, "state": "online", "capacity": report["capacity"]}
                for row in report["replicas"]:
                    replicas[row["id"]] = dict(row, agent=url, node=name)
            else:
                nodes[url] = {"name": old.get("name", urlsplit(url).netloc), "state": "offline", "capacity": 0}
            if old.get("state") != nodes[url]["state"]:
                self.event("node_" + nodes[url]["state"], node=nodes[url]["name"])
        for rid, row in self.replicas.items():
            if rid not in replicas:
                self.event("replica_down", id=rid, node=row["node"], reason="unreachable_or_missing")
        for rid, row in replicas.items():
            if self.replicas.get(rid, {}).get("state") != row["state"]:
                self.event("replica_" + row["state"], id=rid, node=row["node"])
        self.nodes, self.replicas = nodes, replicas

    def autoscale(self, ready):
        active = sum(self.inflight.values())
        self.high = self.high + 1 if ready and active >= ready * 2 else 0
        self.idle = self.idle + 1 if active == 0 else 0
        now = time.monotonic()
        if now < self.next_scale or ready != self.target:
            return
        if self.high >= 2 and self.target < self.maximum:
            capacity = sum(node["capacity"] for node in self.nodes.values())
            if self.target < capacity:
                self.target += 1
                self.event("autoscale_up", desired=self.target, in_flight=active)
                self.high = 0
                self.next_scale = now + 3
        elif self.idle >= 6 and self.target > self.manual:
            self.target -= 1
            self.event("autoscale_down", desired=self.target, in_flight=active)
            self.idle = 0
            self.next_scale = now + 3

    def action(self, url, rid, method, reason):
        try:
            data = {"work_ms": self.work_ms} if method == "PUT" else None
            request(f"{url}/replicas/{rid}", token=self.token, method=method, data=data, timeout=2.5)
        except (OSError, ApiError, ValueError):
            with self.lock:
                self.event("agent_action_failed", node=self.nodes[url]["name"], id=rid, reason=reason)
            return False
        with self.lock:
            self.event(reason, node=self.nodes[url]["name"], id=rid)
            if method == "DELETE":
                self.replicas.pop(rid, None)
        return True

    def remove_surplus(self, live, counts, capacity, surplus):
        for _ in range(surplus):
            with self.lock:
                candidates = [(rid, row) for rid, row in live.items()
                              if not self.inflight[rid] and row["agent"] in capacity]
                if not candidates:
                    return
                rid, row = max(candidates, key=lambda item: counts[item[1]["agent"]])
                self.draining.add(rid)
            try:
                if self.action(row["agent"], rid, "DELETE", "replica_scaled_down"):
                    counts[row["agent"]] -= 1
                    del live[rid]
                else:
                    capacity.pop(row["agent"], None)
            finally:
                with self.lock:
                    self.draining.discard(rid)

    def reconcile(self):
        with self.lock:
            rows = dict(self.replicas)
            live = {rid: row for rid, row in rows.items() if row["state"] != "down"}
            counts = Counter(row["agent"] for row in live.values())
            self.autoscale(sum(row["state"] == "ready" for row in live.values()))
            target = self.target
            capacity = {url: node["capacity"] for url, node in self.nodes.items() if node["state"] == "online"}
        for rid, row in rows.items():
            if row["state"] == "down" and not self.action(row["agent"], rid, "DELETE", "failed_replica_removed"):
                capacity.pop(row["agent"], None)
        if len(live) < target:
            for _ in range(target - len(live)):
                eligible = [url for url in capacity if counts[url] < capacity[url]]
                while eligible:
                    url = min(eligible, key=lambda item: counts[item])
                    if self.action(url, uuid.uuid4().hex, "PUT", "replica_start_requested"):
                        counts[url] += 1
                        break
                    capacity.pop(url, None)
                    eligible.remove(url)
                else:
                    break
        elif len(live) > target:
            self.remove_surplus(live, counts, capacity, len(live) - target)
        elif capacity and all(row["state"] == "ready" for row in live.values()):
            eligible = [url for url in capacity if counts[url] < capacity[url]]
            if eligible:
                low = min(eligible, key=lambda url: counts[url])
                if max(counts.values(), default=0) - counts[low] >= 2:
                    self.action(low, uuid.uuid4().hex, "PUT", "replica_rebalance_requested")

    def loop(self):
        with ThreadPoolExecutor(max_workers=16) as executor:
            while not self.stopping.is_set():
                with self.lock:
                    urls = list(self.hosts)
                reports = list(executor.map(self.poll, urls))
                with self.lock:
                    self.observe(urls, reports)
                self.reconcile()
                self.stopping.wait(1)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Cluster controller and HTTP proxy")
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--bind", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8080)
    args = parser.parse_args()
    config = json.loads(args.config.read_text(encoding="utf-8-sig"))
    controller = Controller(config, secret("CLUSTER_TOKEN"), secret("ADMIN_TOKEN"))
    background = threading.Thread(target=controller.loop, daemon=True)
    background.start()
    try:
        serve(controller, args.bind, args.port)
    finally:
        controller.stopping.set()
        background.join(timeout=4)
