"""Integration demo using independent local processes and HTTP sockets."""
import json
import os
import secrets
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from pathlib import Path

from common import APIError, call


ROOT = Path(__file__).resolve().parent


def available_range(width):
    for _ in range(100):
        first = 20000 + secrets.randbelow(38000)
        try:
            with ExitStack() as stack:
                for port in range(first, first + width):
                    sock = stack.enter_context(socket.socket())
                    sock.bind(("127.0.0.1", port))
            return first
        except OSError:
            continue
    raise RuntimeError("no available port range")


def stop(process):
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(3)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(3)


def kill_worker(pid):
    os.kill(pid, signal.SIGTERM)


def main():
    admin = secrets.token_hex(24)
    cluster = secrets.token_hex(24)
    env = {**os.environ, "CLUSTER_TOKEN": cluster, "ADMIN_TOKEN": admin}
    first = available_range(21)
    base = f"http://127.0.0.1:{first}"
    agents = {name: (first + 1 + index, first + 5 + 5 * index)
              for index, name in enumerate(("node-a", "node-b", "node-c"))}

    def api_status():
        return call(base, "/status", token=admin)

    def scale(count):
        call(base, "/scale", method="PUT", token=admin, body={"replicas": count})

    def wait(label, condition, timeout=30):
        deadline = time.monotonic() + timeout
        status = {}
        while time.monotonic() < deadline:
            try:
                status = api_status()
            except APIError:
                time.sleep(0.15)
                continue
            if condition(status):
                counts = {name: sum(replica["state"] == "ready" for replica in node["replicas"])
                          for name, node in status["nodes"].items()}
                print(f"PASS {label}: desired={status['desired']}, ready={status['ready']}, {counts}",
                      flush=True)
                return status
            time.sleep(0.15)
        raise AssertionError(f"{label}: {json.dumps(status)}")

    with tempfile.TemporaryDirectory() as directory, ExitStack() as cleanup:
        folder = Path(directory)
        nodes_file = folder / "nodes.json"

        def declare(*names):
            staged = nodes_file.with_suffix(".tmp")
            staged.write_text(json.dumps({name: f"http://127.0.0.1:{agents[name][0]}"
                                          for name in names}), encoding="utf-8")
            staged.replace(nodes_file)

        def launch(file, *args, environment=env):
            process = subprocess.Popen([sys.executable, "-B", str(ROOT / file), *map(str, args)],
                                       env=environment)
            cleanup.callback(stop, process)
            return process

        def launch_agent(name):
            port, worker_port = agents[name]
            process = launch("agent.py", "--name", name, "--port", port, "--worker-port",
                             worker_port, "--capacity", 5,
                             environment={key: value for key, value in env.items()
                                          if key != "ADMIN_TOKEN"})

            def cleanup_workers():
                try:
                    inventory = call(f"http://127.0.0.1:{port}", "/inventory", token=cluster)
                    for worker in inventory["replicas"]:
                        call(f"http://127.0.0.1:{port}", f"/replicas/{worker['id']}",
                             method="DELETE", token=cluster)
                except APIError:
                    pass

            cleanup.callback(cleanup_workers)
            return process, cleanup_workers

        def launch_controller():
            return launch("controller.py", "--port", first, "--nodes", nodes_file,
                          "--state", folder / "desired.json", "--initial", 2, "--maximum", 6,
                          "--interval", 0.75, "--quiet-periods", 3, "--work-ms", 100)

        declare("node-a", "node-b")
        launch_agent("node-a")
        node_b, stop_b_workers = launch_agent("node-b")
        controller = launch_controller()
        wait("startup", lambda status: status["ready"] == 2)
        replies = [call(base, "/work", timeout=5) for _ in range(2)]
        assert {reply["node"] for reply in replies} == {"node-a", "node-b"}
        print("PASS round robin and workload", flush=True)
        for endpoint, path in [(base, "/status"),
                               (f"http://127.0.0.1:{agents['node-a'][0]}", "/inventory")]:
            try:
                call(endpoint, path)
                raise AssertionError("unauthorized endpoint allowed access")
            except APIError as exc:
                assert exc.status == 401
        print("PASS protected management endpoints", flush=True)
        scale(4)
        wait("manual scale up", lambda status: status["ready"] == status["desired"] == 4)
        scale(2)
        status = wait("manual scale down",
                      lambda status: status["ready"] == status["desired"] == 2)
        worker = status["nodes"]["node-a"]["replicas"][0]
        assert isinstance(worker["uptime_seconds"], (int, float))
        kill_worker(worker["pid"])
        wait("worker failure and replacement", lambda status: status["ready"] == 2
             and any(event.get("id") == worker["id"] and event["state"] == "failed"
                     for event in status["events"])
             and all(replica["id"] != worker["id"]
                     for replica in status["nodes"]["node-a"]["replicas"]))
        stop_b_workers()
        stop(node_b)
        wait("agent failure", lambda status: status["ready"] == 2
             and status["nodes"]["node-b"]["state"] == "offline"
             and len(status["nodes"]["node-a"]["replicas"]) == 2)
        launch_agent("node-c")
        declare("node-a", "node-b", "node-c")
        scale(3)
        wait("new agent with balanced placement", lambda status: status["ready"] == 3
             and sum(replica["state"] == "ready"
                     for replica in status["nodes"].get("node-c", {}).get("replicas", [])) >= 1)
        scale(2)
        wait("baseline restored", lambda status: status["ready"] == status["desired"] == 2
             and sum(replica["state"] == "ready"
                     for replica in status["nodes"]["node-c"]["replicas"]) == 1)

        finish = threading.Event()

        def load():
            while not finish.is_set():
                try:
                    call(base, "/work", timeout=8)
                except APIError:
                    pass

        with ThreadPoolExecutor(max_workers=10) as pool:
            loads = [pool.submit(load) for _ in range(10)]
            try:
                wait("automatic scale up", lambda status: status["ready"] >= 3)
            finally:
                finish.set()
            for future in loads:
                future.result()
        wait("automatic scale down", lambda status: status["ready"] == status["desired"] == 2)
        scale(1)
        wait("target before restart", lambda status: status["ready"] == 1)
        stop(controller)
        launch_controller()
        wait("controller restart discovers existing replicas and retains target",
             lambda status: status["ready"] == status["desired"] == status["minimum"] == 1)


if __name__ == "__main__":
    main()
