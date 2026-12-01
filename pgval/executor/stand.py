"""Fresh, single-partition Compose stand and Flink checkpoint evidence."""
import json
import os
import socket
import subprocess
import time
from pathlib import Path
from urllib.error import URLError
from urllib.request import Request, urlopen


def wait_for(description, probe, timeout):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        try:
            value = probe()
            if value:
                return value
        except (URLError, TimeoutError, ConnectionError) as error:
            last = error
        time.sleep(0.25)
    raise TimeoutError(f"{description} timed out after {timeout}s" + (f": {last}" if last else ""))


def available_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


class Flink:
    def __init__(self, base, window_name, timeout):
        self.base = base
        self.window_name = window_name
        self.timeout = timeout
        self.job = None
        self.vertex = None

    def get(self, path):
        with urlopen(self.base + path, timeout=5) as response:
            return json.load(response)

    def running(self):
        jobs = self.get("/jobs/overview")["jobs"]
        if any(job["state"] in {"FAILED", "CANCELED", "FINISHED"} for job in jobs):
            raise RuntimeError(f"Unexpected terminal Flink job: {jobs}")
        active = [job for job in jobs if job["state"] == "RUNNING"]
        if len(active) != 1:
            return False
        self.job = active[0]["jid"]
        details = self.get(f"/jobs/{self.job}")
        vertices = details["vertices"]
        if not vertices or not all(v["status"] == "RUNNING" for v in vertices):
            return False
        windows = [v for v in vertices if self.window_name.lower() in v["name"].lower()]
        if len(windows) != 1:
            raise RuntimeError(f"Expected one '{self.window_name}' vertex; found {[v['name'] for v in vertices]}")
        self.vertex = windows[0]["id"]
        return {"job_id": self.job, "name": details["name"], "window_vertex": self.vertex,
                "operator": windows[0]["name"], "parallelism": windows[0]["parallelism"]}

    def checkpoints(self):
        return self.get(f"/jobs/{self.job}/checkpoints")

    def attempt(self):
        state = self.get(f"/jobs/{self.job}/vertices/{self.vertex}/subtasks/0")
        return {key: state.get(key) for key in ("attempt", "status", "start-time", "taskmanager-id")}

    def ready(self):
        job = wait_for("running Flink window", self.running, self.timeout)
        cp = wait_for("initial completed checkpoint",
                      lambda: self.checkpoints()["latest"]["completed"], self.timeout)
        return {**job, "initial_checkpoint": cp["id"], "initial_attempt": self.attempt()}

    def watermark(self, threshold):
        url = f"/jobs/{self.job}/vertices/{self.vertex}/watermarks"
        samples = self.get(url)
        if samples and min(int(s["value"]) for s in samples) >= threshold:
            return {"required": threshold, "subtasks": samples, "vertex_id": self.vertex,
                    "job_id": self.job, "observed_unix_ns": time.time_ns()}

    def finalization(self, threshold):
        attempt = self.attempt()
        wm = wait_for("window watermark", lambda: self.watermark(threshold), self.timeout)
        checkpoint_state = self.checkpoints()
        boundary = max((cp["id"] for cp in checkpoint_state["history"]), default=-1)

        def completed_after_watermark():
            cp = self.checkpoints()["latest"]["completed"]
            if cp and cp["id"] > boundary:
                return {k: cp.get(k) for k in ("id", "status", "trigger_timestamp",
                                                "latest_ack_timestamp", "end_to_end_duration")}
        cp = wait_for("checkpoint started after watermark observation", completed_after_watermark, self.timeout)
        final_attempt = self.attempt()
        if attempt != final_attempt or final_attempt["status"] != "RUNNING":
            raise RuntimeError("Window attempt changed during finalization")
        return {"watermark": wm, "last_triggered_at_observation": boundary, "completed_checkpoint": cp,
                "final_attempt": final_attempt}


class Stand:
    def __init__(self, project, out, env, overlays, timeout):
        self.out = out
        self.timeout = timeout
        self.port = available_port()
        self.project = project
        self.env = {**os.environ, **env, "PGVAL_PORT": str(self.port),
                    "PGVAL_GATE_DIR": (out / "gate").resolve().as_posix(), "PGVAL_RUN_ID": project}
        root = Path(__file__).resolve().parents[1]
        self.command = ["docker", "compose", "-p", project]
        for file in [root / "app/compose.yaml", root / "executor/stand.yaml", *overlays]:
            self.command.extend(["-f", str(file)])

    def docker(self, *args, timeout=None):
        proc = subprocess.run(args, capture_output=True, text=True, encoding="utf-8", errors="replace",
                              env=self.env, timeout=timeout or self.timeout)
        if proc.returncode:
            raise RuntimeError(f"{' '.join(args)} returned {proc.returncode}: {proc.stderr[-2000:]}")
        return proc.stdout.strip()

    def compose(self, *args):
        return self.docker(*self.command, *args)

    def start(self):
        config = self.compose("config")
        (self.out / "compose.yaml").write_text(config + "\n", encoding="utf-8")
        self.compose("up", "-d")

    def flink(self, service, window_name):
        binding = self.compose("port", service, "8081")
        return Flink("http://" + binding, window_name, self.timeout)

    def state(self, container):
        return json.loads(self.docker("docker", "inspect", "--format", "{{json .State}}", container))

    def restart(self, target, duration, log, release):
        container = self.compose("ps", "-q", target)
        if not container:
            raise RuntimeError(f"No running {target} in {self.project}")
        before = self.state(container)
        if not before["Running"]:
            raise RuntimeError(f"{target} was already stopped")
        log("kill_requested", container=container, started_at=before["StartedAt"])
        self.compose("kill", "-s", "SIGKILL", target)
        stopped = self.state(container)
        if stopped["Running"] or stopped["ExitCode"] != 137:
            raise RuntimeError(f"Unconfirmed SIGKILL: {stopped}")
        log("fault_applied", container=container, exit_code=137, finished_at=stopped["FinishedAt"])
        try:
            time.sleep(duration / 1000)
        finally:
            release()
            self.compose("start", target)
        after = self.state(container)
        if not after["Running"] or after["StartedAt"] == before["StartedAt"]:
            raise RuntimeError(f"Unconfirmed restart: {after}")
        log("fault_removed", container=container, started_at=after["StartedAt"])

    def network_delay(self, duration, latency, log):
        base = "http://" + self.compose("port", "kafka-proxy", "8474")
        route = base + "/proxies/minute-kafka/toxics"
        def request(method, url, body=None):
            payload = None if body is None else json.dumps(body).encode()
            req = Request(url, data=payload, method=method, headers={"Content-Type": "application/json"})
            with urlopen(req, timeout=5) as response:
                data = response.read()
                return json.loads(data) if data else None
        spec = {"name": "kt2-delay", "type": "latency", "stream": "downstream", "toxicity": 1.0,
                "attributes": {"latency": latency, "jitter": 0}}
        if request("GET", route):
            raise RuntimeError("The new experiment link already has an active rule")
        request("POST", route, spec)
        try:
            active = request("GET", route + "/kt2-delay")
            if any(active.get(k) != v for k, v in spec.items()):
                raise RuntimeError(f"Unconfirmed latency rule: {active}")
            log("fault_applied", link="minute-kafka", rule=active)
            time.sleep(duration / 1000)
        finally:
            request("DELETE", route + "/kt2-delay")
        if request("GET", route):
            raise RuntimeError("Latency rule was not removed")
        log("fault_removed", link="minute-kafka", active_rules=[])

    def close(self):
        try:
            logs = self.compose("logs", "--no-color", "--timestamps")
            (self.out / "stand.log").write_text(logs + "\n", encoding="utf-8")
        finally:
            # This UUID belongs only to the current invocation. No external volumes.
            self.compose("down", "--volumes", "--timeout", "8")
