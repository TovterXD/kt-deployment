"""Run the coursework scenarios against real processes on one computer."""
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
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from cluster.httpkit import ApiError, request


def until(description, predicate, timeout=20):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            result = predicate()
            if result:
                print(f"PASS  {description}", flush=True)
                return result
        except (OSError, ApiError):
            pass
        time.sleep(0.15)
    raise RuntimeError(f"Timed out: {description}")


def available_ports(count):
    sockets = [socket.socket() for _ in range(count)]
    try:
        for sock in sockets:
            sock.bind(("127.0.0.1", 0))
        return [sock.getsockname()[1] for sock in sockets]
    finally:
        for sock in sockets:
            sock.close()


def windows_job(process):
    import ctypes
    from ctypes import wintypes

    kernel = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel.CreateJobObjectW.argtypes = (ctypes.c_void_p, wintypes.LPCWSTR)
    kernel.CreateJobObjectW.restype = wintypes.HANDLE
    kernel.AssignProcessToJobObject.argtypes = (wintypes.HANDLE, wintypes.HANDLE)
    kernel.TerminateJobObject.argtypes = (wintypes.HANDLE, wintypes.UINT)
    kernel.CloseHandle.argtypes = (wintypes.HANDLE,)
    job = kernel.CreateJobObjectW(None, None)
    if not job:
        raise ctypes.WinError(ctypes.get_last_error())
    if not kernel.AssignProcessToJobObject(job, int(process._handle)):
        error = ctypes.WinError(ctypes.get_last_error())
        kernel.CloseHandle(job)
        raise error

    def stop():
        try:
            if not kernel.TerminateJobObject(job, 1):
                raise ctypes.WinError(ctypes.get_last_error())
        finally:
            kernel.CloseHandle(job)

    return stop


def stop_tree(process, stop_job):
    if stop_job is not None:
        stop_job()
    elif process.poll() is None:
        os.killpg(process.pid, signal.SIGTERM)
    process.wait(timeout=8)


def main():
    controller_port, alpha_port, beta_port, gamma_port = available_ports(4)
    base = f"http://127.0.0.1:{controller_port}"
    alpha = f"http://127.0.0.1:{alpha_port}"
    beta = f"http://127.0.0.1:{beta_port}"
    gamma = f"http://127.0.0.1:{gamma_port}"
    cluster_token, admin_token = secrets.token_hex(24), secrets.token_hex(24)
    env = dict(os.environ, CLUSTER_TOKEN=cluster_token, ADMIN_TOKEN=admin_token, PYTHONIOENCODING="utf-8")
    processes = []

    def start(module, log, *args):
        process = subprocess.Popen([sys.executable, "-m", f"cluster.{module}", *args],
                                   env=env, stdout=log, stderr=subprocess.STDOUT,
                                   start_new_session=os.name != "nt")
        try:
            stop_job = windows_job(process) if os.name == "nt" else None
        except OSError:
            process.kill()
            process.wait(timeout=8)
            raise
        service = (process, stop_job)
        processes.append(service)
        return service

    def status():
        return request(base + "/status")

    def at(count):
        value = status()
        if value["ready_replicas"] == value["desired_replicas"] == count:
            return value
        return None

    def event(state, name, **fields):
        return any(item["event"] == name and all(item.get(k) == v for k, v in fields.items())
                   for item in state["events"])

    def set_count(count):
        request(base + "/replicas", token=admin_token, method="PUT", data={"count": count})

    with tempfile.TemporaryDirectory(prefix="kt-deployment-") as directory:
        config = Path(directory) / "controller.json"
        config.write_text(json.dumps({"agents": [alpha, beta], "replicas": 2, "max_replicas": 5,
                                      "state_file": str(Path(directory) / "state.json")}), encoding="utf-8")
        log_file = Path(directory) / "run.log"
        with log_file.open("w+", encoding="utf-8") as log:
            try:
                start("agent", log, "--name", "alpha", "--port", str(alpha_port))
                beta_service = start("agent", log, "--name", "beta", "--port", str(beta_port))
                start("agent", log, "--name", "gamma", "--port", str(gamma_port))
                start("controller", log, "--config", str(config), "--port", str(controller_port))
                initial = until("default startup with two healthy replicas", lambda: at(2))
                assert all(row["id"] and row["uptime_seconds"] >= 0 for row in initial["replicas"])
                assert {reply["node"] for reply in (request(base + "/work?ms=20") for _ in range(4))} == {"alpha", "beta"}
                print("PASS  proxy distributes sequential requests", flush=True)
                for url, method, data in ((alpha + "/replicas", "GET", None),
                                          (base + "/replicas", "PUT", {"count": 3})):
                    try:
                        request(url, method=method, data=data)
                    except ApiError as error:
                        assert error.status == 401
                    else:
                        raise AssertionError("unauthenticated access succeeded")
                print("PASS  internal and administrative APIs reject unauthenticated requests", flush=True)

                set_count(4)
                scaled = until("manual scaling from two to four", lambda: at(4))
                assert Counter(row["node"] for row in scaled["replicas"]) == {"alpha": 2, "beta": 2}
                set_count(2)
                until("manual scaling from four to two", lambda: at(2))

                victim = request(alpha + "/replicas", token=cluster_token)["replicas"][0]
                os.kill(victim["pid"], signal.SIGTERM)
                until("worker failure appears in /status", lambda: event(status(), "replica_down", id=victim["id"]))
                repaired = until("worker replaced with a different ID", lambda: at(2))
                assert victim["id"] not in {row["id"] for row in repaired["replicas"]}

                processes.remove(beta_service)
                stop_tree(*beta_service)
                until("agent failure appears in /status", lambda: any(
                    row["name"] == "beta" and row["state"] == "offline" for row in status()["nodes"]))

                def relocated():
                    state = at(2)
                    return state and all(row["node"] == "alpha" for row in state["replicas"])

                until("both workloads recover on the remaining node", relocated)

                until("new agent is ready for registration", lambda: request(gamma + "/replicas", token=cluster_token))
                request(base + "/nodes", token=admin_token, method="PUT", data={"url": gamma})
                set_count(4)

                def redistributed():
                    state = at(4)
                    return state and Counter(row["node"] for row in state["replicas"]) == {"alpha": 2, "gamma": 2}

                until("new agent discovered and receives workloads", redistributed)

                stopped = threading.Event()

                def load():
                    while not stopped.is_set():
                        result = request(base + "/work?ms=600", timeout=8)
                        assert result["result"] == "completed"

                with ThreadPoolExecutor(max_workers=12) as clients:
                    tasks = [clients.submit(load) for _ in range(12)]
                    try:
                        until("sustained load triggers autoscaling to five", lambda: at(5))
                    finally:
                        stopped.set()
                    for task in tasks:
                        task.result()
                final = until("idle cluster returns to manual target", lambda: at(4), timeout=40)
                assert event(final, "autoscale_up") and event(final, "autoscale_down")
                assert json.loads((Path(directory) / "state.json").read_text())["replicas"] == 4
                print("All cluster scenarios passed.", flush=True)
            except Exception:
                try:
                    print(json.dumps(status(), indent=2))
                except (OSError, ApiError) as error:
                    print(f"Controller unreachable: {error}")
                log.seek(0)
                print(log.read())
                raise
            finally:
                for process in reversed(processes):
                    stop_tree(*process)


if __name__ == "__main__":
    main()
