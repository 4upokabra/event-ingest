"""gunicorn as a process manager for uvicorn workers.

One Python process uses one core, so on a 4-core box we run 4 event loops.
gunicorn restarts a worker that dies and lets in-flight requests finish on
SIGTERM (graceful_timeout) before exiting.
"""

import multiprocessing
import os
import shutil
from typing import Any

bind = "0.0.0.0:8000"
workers = int(os.getenv("WEB_CONCURRENCY", multiprocessing.cpu_count()))
worker_class = "uvicorn_worker.UvicornWorker"
backlog = 4096
keepalive = 75  # longer than nginx's upstream keepalive_timeout (60s)
timeout = 30
graceful_timeout = 20
accesslog = None  # nginx keeps the access log; one per hop is enough at 5k RPS


def on_starting(server: Any) -> None:
    # prometheus_client multiprocess files from a previous run would skew counters.
    path = os.environ.get("PROMETHEUS_MULTIPROC_DIR")
    if path:
        shutil.rmtree(path, ignore_errors=True)
        os.makedirs(path, exist_ok=True)


def child_exit(server: Any, worker: Any) -> None:
    from prometheus_client import multiprocess

    multiprocess.mark_process_dead(worker.pid)
