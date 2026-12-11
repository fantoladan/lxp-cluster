import argparse
import os
import re
import signal
import subprocess
import sys
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from common import APIError, Handler, call, integer, secret, serve


class Agent:
    def __init__(self, name, port_start, capacity, token):
        self.name = name
        self.instance = uuid.uuid4().hex
        self.ports = range(port_start, port_start + capacity)
        self.capacity = capacity
        self.token = token
        self.replicas = {}
        self.lock = threading.Lock()

    def start(self, replica, body):
        if not re.fullmatch(r"[a-f0-9]{32}", replica):
            raise APIError(400, "invalid replica identifier")
        work_ms = integer(body.get("work_ms"), "work_ms", 1, 200)
        with self.lock:
            if replica in self.replicas:
                return
            occupied = {record["port"] for record in self.replicas.values()}
            port = next((port for port in self.ports if port not in occupied), None)
            if port is None:
                raise APIError(409, "agent capacity exhausted")
            process = subprocess.Popen(
                [sys.executable, "-B", str(Path(__file__).with_name("worker.py")),
                 "--id", replica, "--port", str(port), "--work-ms", str(work_ms)],
                stdin=subprocess.DEVNULL,
                env={key: value for key, value in os.environ.items()
                     if key != "CLUSTER_TOKEN"},
            )
            self.replicas[replica] = {"process": process, "port": port,
                                      "created": time.time(), "started": time.monotonic()}

    def stop(self, replica):
        with self.lock:
            record = self.replicas.get(replica)
            if record is None:
                return
            process = record["process"]
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=1)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=1)
            del self.replicas[replica]

    def stop_all(self):
        for replica in list(self.replicas):
            self.stop(replica)

    def status(self, item):
        replica, record = item
        process = record["process"]
        uptime = round(time.monotonic() - record["started"], 2)
        state = "failed"
        if process.poll() is None:
            try:
                health = call(f"http://127.0.0.1:{record['port']}", "/health", timeout=0.25)
                if health.get("id") == replica and health.get("ok"):
                    state = "ready"
            except APIError:
                if uptime < 2:
                    state = "starting"
        return {"id": replica, "state": state, "pid": process.pid,
                "started_at": record["created"], "uptime_seconds": uptime}

    def inventory(self):
        with self.lock:
            records = list(self.replicas.items())
        with ThreadPoolExecutor(max_workers=8) as pool:
            replicas = list(pool.map(self.status, records))
        return {"node": self.name, "instance": self.instance,
                "capacity": self.capacity, "replicas": replicas}

    def work(self, replica):
        with self.lock:
            record = self.replicas.get(replica)
            if record is None or record["process"].poll() is not None:
                raise APIError(503, "replica unavailable")
        result = call(f"http://127.0.0.1:{record['port']}", "/work", timeout=3)
        if result.get("id") != replica:
            raise APIError(503, "replica has changed")
        return result


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--name", required=True)
    parser.add_argument("--bind", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=9100)
    parser.add_argument("--worker-port", type=int, default=9200)
    parser.add_argument("--capacity", type=int, default=8, choices=range(1, 33))
    args = parser.parse_args()
    if not 1024 <= args.worker_port <= 65536 - args.capacity:
        parser.error("invalid worker port range")
    if args.worker_port <= args.port < args.worker_port + args.capacity:
        parser.error("worker port range overlaps agent port")
    agent = Agent(args.name, args.worker_port, args.capacity, secret("CLUSTER_TOKEN"))

    class AgentHandler(Handler):
        def route(self):
            self.require(agent.token)
            if self.command == "GET" and self.path == "/inventory":
                return 200, agent.inventory()
            match = re.fullmatch(r"/replicas/([a-f0-9]{32})(/work)?", self.path)
            if match:
                replica, work = match.groups()
                if self.command == "GET" and work:
                    return 200, agent.work(replica)
                if self.command == "PUT" and not work:
                    agent.start(replica, self.body())
                    return 200, {"id": replica}
                if self.command == "DELETE" and not work:
                    agent.stop(replica)
                    return 200, {"id": replica}
            raise APIError(404, "route not found")

    def interrupt(*_):
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, interrupt)
    serve(AgentHandler, args.bind, args.port, agent.stop_all)


if __name__ == "__main__":
    main()
