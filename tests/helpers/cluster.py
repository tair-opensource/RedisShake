import time

import pybbt as p
import redis
from redis.cluster import ClusterNode

from helpers.constant import CLUSTER_BUS_PORT_PROTECTED_MODE_DEFAULT
from helpers.redis import Redis


class Cluster:
    def __init__(self):
        self.num = 2
        self.nodes = []
        for i in range(self.num):
            args = ["--cluster-enabled", "yes"]
            if CLUSTER_BUS_PORT_PROTECTED_MODE_DEFAULT:
                args.extend(["--cluster-bus-port-protected-mode", "no"])
            self.nodes.append(Redis(args=args))
        p.ASSERT_EQ(self.nodes[0].do("cluster", "addslots", *range(0, 8192)), b"OK")
        p.ASSERT_EQ(self.nodes[1].do("cluster", "addslots", *range(8192, 16384)), b"OK")
        p.ASSERT_EQ(self.nodes[0].do("cluster", "meet", self.nodes[1].host, self.nodes[1].port), b"OK")
        p.ASSERT_EQ(self.nodes[1].do("cluster", "meet", self.nodes[0].host, self.nodes[0].port), b"OK")
        for node in self.nodes:
            p.ASSERT_EQ_TIMEOUT(lambda n=node: n.client.cluster("info")["cluster_state"], "ok", 10)
        self.client = redis.RedisCluster(startup_nodes=[
            ClusterNode(self.nodes[0].host, self.nodes[0].port),
            ClusterNode(self.nodes[1].host, self.nodes[1].port)
        ], require_full_coverage=True, protocol=2)

        # Wait for all nodes to be connected and cluster is truly ready
        self._wait_cluster_ready()

        p.log(f"cluster started at {self.nodes[0].get_address()}")
        p.log(self.client.cluster_nodes())

    def _wait_cluster_ready(self, timeout=10):
        """Wait for cluster to be fully ready by verifying writes work on all nodes."""
        start = time.time()
        # Hash tags {b} -> slot 3300 (node 0: 0..8191), {a} -> slot 15495 (node 1: 8192..16383)
        probe_keys = ("__cluster_ready_test_{b}__", "__cluster_ready_test_{a}__")
        while time.time() - start < timeout:
            try:
                for key in probe_keys:
                    self.client.set(key, "ok")
                    self.client.delete(key)
                return  # Success - cluster is ready
            except Exception as e:
                p.log(f"Cluster not ready yet: {e}")
                time.sleep(0.1)
        raise TimeoutError(f"Cluster not ready after {timeout} seconds")

    def do(self, *args):
        try:
            ret = self.client.execute_command(*args)
        except redis.exceptions.ResponseError as e:
            return f"-{str(e)}"
        return ret

    def pipeline(self):
        return self.client.pipeline(transaction=False)

    def get_address(self):
        return self.nodes[0].get_address()

    def dbsize(self):
        size = 0
        for node in self.nodes:
            size += node.dbsize()
        return size

    @staticmethod
    def is_cluster():
        return True
