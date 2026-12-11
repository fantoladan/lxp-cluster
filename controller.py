import argparse
import json
import os
import tempfile
import threading
import time
import uuid
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from urllib.parse import urlsplit

from common import APIError, Handler, call, integer, read_json, secret, serve


def save_desired(path, replicas):
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(mode="w", dir=path.parent, delete=False) as file:
        temporary = Path(file.name)
        json.dump({"replicas": replicas}, file)
        file.flush()
        os.fsync(file.fileno())
    try:
        temporary.replace(path)
    finally:
        temporary.unlink(missing_ok=True)


def read_nodes(path):
    nodes = read_json(path)
    if not isinstance(nodes, dict) or not 1 <= len(nodes) <= 32:
        raise ValueError("nodes must map 1..32 agent names to URLs")
    for name, url in nodes.items():
        address = urlsplit(url)
        if (not name or address.scheme != "http" or not address.hostname
                or address.port is None or address.path or address.query
                or address.fragment or address.username is not None):
            raise ValueError(f"invalid address for {name!r}")
    if len(set(nodes.values())) != len(nodes):
        raise ValueError("agent URLs must be unique")
    return nodes


class Controller:
    def __init__(self, args, cluster_token):
        self.args = args
        self.cluster_token = cluster_token
        self.nodes = read_nodes(args.nodes)
        self.floor = args.initial
        if args.state.exists():
            self.floor = integer(read_json(args.state)["replicas"], "replicas", 0, args.maximum)
        self.target = self.floor
        self.lock = threading.Lock()
        self.view = {}
        self.events = deque(maxlen=100)
        self.next_replica = 0
        self.active = 0
        self.peak = 0
        self.quiet_periods = 0
        self.last_peak = 0
        self.config_error = None

    def event(self, kind, **fields):
        self.events.append({"at": time.time(), "kind": kind, **fields})

    def set_floor(self, replicas):
        with self.lock:
            save_desired(self.args.state, replicas)
            self.floor = self.target = replicas
            self.quiet_periods = self.peak = 0
            self.event("requested_scale", target=replicas)

    def probe(self, node):
        name, url = node
        try:
            data = call(url, "/inventory", token=self.cluster_token)
            if data["node"] != name:
                raise ValueError("agent name does not match configuration")
            return name, {"url": url, "state": "online", **data}
        except (APIError, ValueError, KeyError) as exc:
            return name, {"url": url, "state": "offline", "error": str(exc)}

    def observe(self, new_view):
        with self.lock:
            for name, node in new_view.items():
                old = self.view.get(name, {})
                if node["state"] == "offline":
                    node["replicas"] = [
                        {**replica, "state": "unreachable"} for replica in old.get("replicas", [])
                    ]
                if old.get("state") != node["state"]:
                    self.event("node_state", node=name, state=node["state"])
                before = {replica["id"]: replica["state"] for replica in old.get("replicas", [])}
                for replica in node["replicas"]:
                    previous = before.pop(replica["id"], None)
                    if previous != replica["state"]:
                        self.event("replica_state", node=name, id=replica["id"],
                                   state=replica["state"])
                for replica in before:
                    self.event("replica_state", node=name, id=replica, state="removed")
            for name in self.view.keys() - new_view.keys():
                self.event("node_state", node=name, state="removed")
            self.view = new_view

    def autoscale(self):
        with self.lock:
            self.last_peak = self.peak
            self.peak = self.active
            old = self.target
            if self.target and self.last_peak >= 2 * self.target:
                self.target = min(self.args.maximum, self.target + 1)
                self.quiet_periods = 0
            elif self.last_peak <= max(1, self.target - 2):
                self.quiet_periods += 1
                if self.quiet_periods >= self.args.quiet_periods and self.target > self.floor:
                    self.target -= 1
                    self.quiet_periods = 0
            else:
                self.quiet_periods = 0
            if old != self.target:
                self.event("autoscale", target=self.target, peak=self.last_peak)
            return self.target

    def change(self, name, node, method, replica):
        body = {"work_ms": self.args.work_ms} if method == "PUT" else None
        try:
            call(node["url"], f"/replicas/{replica}", method=method,
                 body=body, token=self.cluster_token)
            return True
        except APIError as exc:
            with self.lock:
                self.event("agent_error", node=name, operation=method, detail=str(exc))
            return False

    def reconcile(self, view, target):
        online = {name: node for name, node in view.items() if node["state"] == "online"}
        if not online:
            return
        running = {}
        for name, node in online.items():
            running[name] = []
            for replica in node["replicas"]:
                if replica["state"] == "failed":
                    if not self.change(name, node, "DELETE", replica["id"]):
                        return
                else:
                    running[name].append(replica)

        # Allocate one slot at a time so different node capacities are respected.
        desired = dict.fromkeys(online, 0)
        for _ in range(min(target, sum(node["capacity"] for node in online.values()))):
            name = min((name for name, node in online.items()
                        if desired[name] < node["capacity"]),
                       key=lambda name: (desired[name], desired[name] >= len(running[name]), name))
            desired[name] += 1

        # When relocating, bring the replacement up before removing the old copy.
        started = False
        for name, replicas in running.items():
            for _ in range(desired[name] - len(replicas)):
                if not self.change(name, online[name], "PUT", uuid.uuid4().hex):
                    return  # Re-read inventory before retrying an ambiguous request.
                started = True
        if started or any(replica["state"] == "starting"
                          for replicas in running.values() for replica in replicas):
            return
        for name, replicas in running.items():
            for replica in replicas[desired[name]:]:
                if not self.change(name, online[name], "DELETE", replica["id"]):
                    return

    def run(self):
        with ThreadPoolExecutor(max_workers=16) as pool:
            while True:
                started = time.monotonic()
                try:
                    nodes = read_nodes(self.args.nodes)
                    removed = self.nodes.keys() - nodes.keys()
                    changed = {name for name in self.nodes.keys() & nodes.keys()
                               if self.nodes[name] != nodes[name]}
                    if removed or changed:
                        raise ValueError("live configuration only supports adding agents")
                    self.nodes = nodes
                    error = None
                except (OSError, ValueError, TypeError) as exc:
                    error = str(exc)
                with self.lock:
                    self.config_error = error
                view = dict(pool.map(self.probe, sorted(self.nodes.items())))
                self.observe(view)
                self.reconcile(view, self.autoscale())
                time.sleep(max(0, self.args.interval - (time.monotonic() - started)))

    def status(self):
        with self.lock:
            nodes = {name: {key: value for key, value in node.items()
                            if key not in ("url", "instance")}
                     for name, node in self.view.items()}
            ready = sum(replica["state"] == "ready"
                        for node in nodes.values() for replica in node["replicas"])
            return {"desired": self.target, "minimum": self.floor, "ready": ready,
                    "in_flight": self.active, "last_peak": self.last_peak,
                    "nodes": nodes, "events": list(self.events),
                    "config_error": self.config_error}

    def work(self):
        with self.lock:
            routes = [(name, node["url"], replica["id"])
                      for name, node in self.view.items() for replica in node["replicas"]
                      if node["state"] == "online" and replica["state"] == "ready"]
            if not routes:
                raise APIError(503, "no ready replicas")
            if self.active >= 128:
                raise APIError(503, "controller workload limit reached")
            offset = self.next_replica % len(routes)
            self.next_replica += 1
            self.active += 1
            self.peak = max(self.peak, self.active)
        try:
            for name, url, replica in routes[offset:] + routes[:offset]:
                try:
                    result = call(url, f"/replicas/{replica}/work",
                                  token=self.cluster_token, timeout=3.5)
                    return {"node": name, **result}
                except APIError:
                    continue
            raise APIError(503, "all eligible replicas unavailable")
        finally:
            with self.lock:
                self.active -= 1


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--bind", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8080)
    parser.add_argument("--nodes", type=Path, required=True)
    parser.add_argument("--state", type=Path, default=Path("state/desired.json"))
    parser.add_argument("--initial", type=int, default=2)
    parser.add_argument("--maximum", type=int, default=8)
    parser.add_argument("--work-ms", type=int, default=70)
    parser.add_argument("--interval", type=float, default=2)
    parser.add_argument("--quiet-periods", type=int, default=5)
    args = parser.parse_args()
    if (not 0 <= args.initial <= args.maximum <= 64 or args.maximum < 1
            or not 1 <= args.work_ms <= 200 or not args.interval >= 0.5
            or args.quiet_periods < 2):
        parser.error("invalid limits")
    controller = Controller(args, secret("CLUSTER_TOKEN"))
    admin_token = secret("ADMIN_TOKEN")

    class ControllerHandler(Handler):
        def route(self):
            if self.command == "GET" and self.path == "/work":
                return 200, controller.work()
            self.require(admin_token)
            if self.command == "GET" and self.path == "/status":
                return 200, controller.status()
            if self.command == "PUT" and self.path == "/scale":
                replicas = integer(self.body().get("replicas"), "replicas", 0, args.maximum)
                controller.set_floor(replicas)
                return 202, {"desired": replicas}
            raise APIError(404, "route not found")

    threading.Thread(target=controller.run, daemon=True).start()
    serve(ControllerHandler, args.bind, args.port)


if __name__ == "__main__":
    main()
