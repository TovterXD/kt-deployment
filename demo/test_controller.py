import unittest
from collections import Counter
from unittest.mock import Mock, patch
from urllib.parse import urlsplit

from cluster.controller import Controller, agent_url
from cluster.httpkit import ApiError


class ClusterTest(unittest.TestCase):
    def setUp(self):
        self.alpha = "http://127.0.0.1:9101"
        self.beta = "http://127.0.0.1:9102"
        self.gamma = "http://127.0.0.1:9103"
        self.nodes = {url: {"node": name, "capacity": 6, "replicas": {}}
                      for url, name in [(self.alpha, "alpha"), (self.beta, "beta"), (self.gamma, "gamma")]}
        self.offline = set()
        self.controller = Controller({"agents": [self.alpha, self.beta], "max_replicas": 5}, "agent", "admin")
        mock = patch("cluster.controller.request", side_effect=self.rpc)
        mock.start()
        self.addCleanup(mock.stop)

    def rpc(self, url, *, token, method="GET", data=None, timeout=None):
        self.assertEqual(token, "agent")
        route = urlsplit(url)
        agent = f"{route.scheme}://{route.netloc}"
        if agent in self.offline:
            raise ConnectionRefusedError
        node = self.nodes[agent]
        replicas = node["replicas"]
        if route.path == "/replicas":
            return dict(node, replicas=[dict(row) for row in replicas.values()])
        rid = route.path.split("/")[2]
        if method == "PUT":
            self.assertEqual(data, {"work_ms": 250})
            replicas[rid] = {"id": rid, "state": "ready", "uptime_seconds": 0.2}
            return {"id": rid}
        if method == "DELETE":
            replicas.pop(rid, None)
            return {"id": rid}
        self.assertEqual(route.path, f"/replicas/{rid}/work")
        if rid not in replicas or replicas[rid]["state"] != "ready":
            raise ApiError(503, "replica unavailable")
        return {"id": rid, "node": node["node"]}

    def step(self, passes=2):
        for _ in range(passes):
            urls = self.controller.hosts
            self.controller.observe(urls, [self.controller.poll(url) for url in urls])
            self.controller.reconcile()
        return self.controller.status()

    def update(self, path, body):
        handler = Mock()
        handler.body.return_value = body
        result = self.controller.route(handler, "PUT", path, "")
        handler.require.assert_called_once_with("admin")
        return result

    def assert_distribution(self, state, expected):
        self.assertEqual(state["ready_replicas"], sum(expected.values()))
        self.assertEqual(Counter(row["node"] for row in state["replicas"] if row["state"] == "ready"), expected)

    def test_start_manual_scaling_and_routing(self):
        self.assert_distribution(self.step(), {"alpha": 1, "beta": 1})
        self.assertEqual(Counter(self.controller.proxy(50)["node"] for _ in range(4)), {"alpha": 2, "beta": 2})
        self.update("/replicas", {"count": 4})
        self.assert_distribution(self.step(), {"alpha": 2, "beta": 2})
        self.update("/replicas", {"count": 2})
        self.assert_distribution(self.step(), {"alpha": 1, "beta": 1})

    def test_process_and_node_failure_and_expansion(self):
        self.step()
        replicas = self.nodes[self.alpha]["replicas"]
        victim = next(iter(replicas))
        replicas[victim]["state"] = "down"
        recovered = self.step()
        self.assert_distribution(recovered, {"alpha": 1, "beta": 1})
        self.assertTrue(any(event["event"] == "replica_down" and event["id"] == victim for event in recovered["events"]))
        self.assertNotIn(victim, replicas)
        self.offline.add(self.beta)
        self.assert_distribution(self.step(), {"alpha": 2})
        self.update("/nodes", {"url": self.gamma})
        self.update("/nodes", {"url": self.gamma + "/"})
        self.assertEqual(self.controller.hosts.count(self.gamma), 1)
        self.update("/replicas", {"count": 4})
        self.assert_distribution(self.step(), {"alpha": 2, "gamma": 2})

    def test_automatic_rebalance_without_changing_target(self):
        self.controller.hosts = [self.alpha]
        self.assert_distribution(self.step(), {"alpha": 2})
        self.update("/nodes", {"url": self.gamma})
        self.assert_distribution(self.step(4), {"alpha": 1, "gamma": 1})

    def test_scale_down_while_low_traffic_continues(self):
        self.step()
        first = next(iter(self.nodes[self.alpha]["replicas"]))
        self.controller.inflight[first] = 5
        self.assert_distribution(self.step(3), {"alpha": 2, "beta": 1})
        self.controller.inflight[first] = 1
        self.controller.next_scale = 0
        self.assert_distribution(self.step(8), {"alpha": 1, "beta": 1})
        events = self.controller.status()["events"]
        self.assertTrue(any(event["event"] == "autoscale_down" and event["in_flight"] == 1
                            for event in events))

    def test_input_validation(self):
        for value in ("https://10.0.0.1:9101", "http://8.8.8.8:9101", "http://localhost:9101", "http://10.0.0.1:9101/work"):
            with self.subTest(value=value), self.assertRaises(ApiError):
                agent_url(value)
        with self.assertRaises(ApiError):
            self.update("/replicas", {"count": True})


if __name__ == "__main__":
    unittest.main()
