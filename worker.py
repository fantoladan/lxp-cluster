import argparse
import hashlib
import os
import time

from common import APIError, Handler, serve


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--id", required=True)
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--work-ms", type=int, required=True)
    args = parser.parse_args()

    class WorkerHandler(Handler):
        def route(self):
            if self.command == "GET" and self.path == "/health":
                return 200, {"ok": True, "id": args.id}
            if self.command == "GET" and self.path == "/work":
                started = time.thread_time()
                digest = args.id.encode()
                while (time.thread_time() - started) * 1000 < args.work_ms:
                    digest = hashlib.sha256(digest).digest()
                return 200, {"id": args.id, "pid": os.getpid(),
                             "digest": digest.hex(), "work_ms": args.work_ms}
            raise APIError(404, "route not found")

    serve(WorkerHandler, "127.0.0.1", args.port)


if __name__ == "__main__":
    main()
