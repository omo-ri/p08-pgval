"""Execute plan v2 against a fresh local Kafka/Flink stand and retain its evidence."""
import hashlib
import json
import subprocess
import sys
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

from pgval.plan import TWO_LEVEL_TOPOLOGY, input_key_field, planned_events
from pgval.validator.period_alert import PeriodAlert
from pgval.validator.records import timestamp

from .kafka_io import Broker, clocks, line
from .stand import Stand, wait_for


def read(path):
    return json.loads(path.read_text(encoding="utf-8"))


def save(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


class Journal:
    def __init__(self, path):
        self.file = path.open("x", encoding="utf-8")
        self.lock = threading.Lock()

    def log(self, phase, **fields):
        with self.lock:
            line(self.file, {**clocks(), "phase": phase, **fields})
            action = json.dumps(fields.get("action_id", ""))[1:-1]
            print(f"{time.strftime('%H:%M:%S')} {action} {phase}", flush=True)


def preflight(plan, profile):
    events = planned_events(plan)
    input_key_field(plan)
    if plan["topology"] != profile["topology"] or plan["input"]["topic"] != profile["input"]:
        raise ValueError("Plan/profile topology or input topic mismatch")
    if plan["processing_guarantee"] not in {"e1", "a1"}:
        raise ValueError("Unsupported processing guarantee")
    output = plan.get("output", {})
    if (output.get("topic", profile["output"]) != profile["output"]
            or output.get("isolation_level", "read_committed") != "read_committed"):
        raise ValueError("Plan/profile output mismatch or isolation is not read_committed")
    if not events or not isinstance(plan["evaluate_until_ms"], int) or plan["evaluate_until_ms"] <= 0:
        raise ValueError("Positive evaluation horizon required")
    if not profile["jobs"]:
        raise ValueError("At least one Flink window is required")
    if plan["topology"] == TWO_LEVEL_TOPOLOGY:
        PeriodAlert.from_plan(plan)
        horizon = plan["evaluate_until_ms"]
        if (plan.get("window_ms"), plan.get("period_ms"), plan.get("allowed_lateness_ms")) != (60000, 600000, 0) or horizon % 600000:
            raise ValueError("Two-level plans require 1m/10m windows, zero lateness and a 10m horizon boundary")
        times = [timestamp(event["timestamp"]) for event in events]
        if (times != sorted(times) or times[0] < 0 or len({event["id"] for event in events}) != len(events)):
            raise ValueError("Two-level plans require nonnegative ordered times and unique request IDs")
        tail_minutes = {t // 60000 for t in times if t >= horizon}
        if len(tail_minutes) < 2:
            raise ValueError("Two-level runs need requests in two distinct tail minutes")
    faults = [a for a in plan["actions"] if a["type"] == "fault"]
    if len(faults) > 1:
        raise ValueError("This single-fault experiment supports one fault per run")
    for action in faults:
        if action["scenario"] == "network_delay":
            latency = action.get("parameters", {}).get("latency_ms")
            if (profile.get("delay_link") != "minute-kafka" or action["target"] != "minute-kafka"
                    or type(latency) is not int or latency <= 0 or action["trigger"]["type"] == "signal"):
                raise ValueError("Network delay requires the minute-kafka link and positive latency_ms")
        elif action["target"] != "taskmanager" or action["scenario"] != "process_restart":
            raise ValueError("Unknown fault scenario or target for this stand")
        if action["trigger"]["type"] == "signal":
            window = action.get("parameters", {}).get("window_start")
            if (plan["topology"] != TWO_LEVEL_TOPOLOGY or action["trigger"]["name"] != "before_minute_emit"
                    or type(window) is not int or not 0 <= window < plan["evaluate_until_ms"] or window % 60000
                    or not any(window <= t < window + 60000 for t in times)):
                raise ValueError("The stage fault requires before_minute_emit and a populated minute inside the horizon")
    return faults


def actions(plan, stand, broker, journal):
    cancelled = threading.Event()
    ready = {(a["id"], phase): threading.Event() for a in plan["actions"] for phase in ("started", "completed")}
    origin = time.monotonic()
    gate = stand.out / "gate"
    key_field = input_key_field(plan)

    def pause(seconds):
        if cancelled.wait(max(0, seconds)):
            raise RuntimeError("Experiment cancelled")

    def execute(action, deliveries):
        name = action["id"]
        trigger = action["trigger"]

        def log(phase, **data):
            journal.log(phase, action_id=name, **data)
        try:
            if trigger["type"] == "action":
                dependency = ready[trigger["action_id"], trigger["phase"]]
                while not dependency.wait(0.1):
                    pause(0)
            elif trigger["type"] == "signal":
                path = gate / "signal.json"
                while not path.is_file():
                    if time.monotonic() - origin >= trigger["timeout_ms"] / 1000:
                        raise TimeoutError(f"Signal {trigger['name']} was not observed")
                    pause(0.05)
                signal = read(path)
                expected = {"run_id": stand.project, "action_id": name, "name": trigger["name"],
                            "window_start": action["parameters"]["window_start"]}
                if any(signal.get(k) != v for k, v in expected.items()):
                    raise ValueError(f"Unmatched stage signal: {signal}")
                log("stage_observed", signal=signal)
            pause(trigger.get("delay_ms", 0) / 1000)
            log("started", type=action["type"])
            ready[name, "started"].set()
            if action["type"] == "publish":
                broker.publish(action, key_field, cancelled, deliveries)
            elif action["scenario"] == "network_delay":
                stand.network_delay(action["duration_ms"], action["parameters"]["latency_ms"], log)
            else:
                def release():
                    if trigger["type"] == "signal":
                        (gate / "release").touch(exist_ok=False)
                stand.restart(action["target"], action["duration_ms"], log, release)
            log("completed")
            ready[name, "completed"].set()
        except BaseException:
            cancelled.set()
            raise

    with (stand.out / "deliveries.jsonl").open("x", encoding="utf-8") as deliveries:
        with ThreadPoolExecutor(max_workers=len(plan["actions"])) as pool:
            jobs = [pool.submit(execute, a, deliveries) for a in plan["actions"]]
            try:
                for job in as_completed(jobs):
                    job.result()
            finally:
                cancelled.set()


def validate(out, profile):
    args = [sys.executable, "-m", "pgval.validator", "--plan", str(out / "plan.json"),
            "--observed-inputs", str(out / (profile["input"] + ".jsonl")), "--complete",
            "--report", str(out / "validation.json")]
    if profile["topology"] == TWO_LEVEL_TOPOLOGY:
        args.extend(["--minute-stats", str(out / (profile["intermediate"] + ".jsonl")),
                     "--period-status", str(out / (profile["output"] + ".jsonl"))])
    else:
        args.extend(["--outputs", str(out / (profile["output"] + ".jsonl"))])
        if "late" in profile:
            args.extend(["--late-outputs", str(out / (profile["late"] + ".jsonl"))])
    proc = subprocess.run(args, capture_output=True, encoding="utf-8", errors="replace")
    (out / "validator.log").write_text(proc.stdout + proc.stderr, encoding="utf-8")
    if not (out / "validation.json").exists():
        raise RuntimeError(f"Validator did not produce a report: {proc.stderr[-1500:]}")
    result = read(out / "validation.json")
    return {"status": result["status"], "exit_code": proc.returncode}


def run(plan_path, out, profile_path, timeout):
    plan_path, out, profile_path = plan_path.resolve(), out.resolve(), profile_path.resolve()
    plan_bytes, profile_bytes = plan_path.read_bytes(), profile_path.read_bytes()
    plan, profile = json.loads(plan_bytes), json.loads(profile_bytes)
    faults = preflight(plan, profile)
    overlays = [(profile_path.parent / f).resolve() for f in profile.get("compose", [])]
    out.mkdir(mode=0o700, parents=True, exist_ok=False)
    gate = out / "gate"
    gate.mkdir()
    (out / "plan.json").write_bytes(plan_bytes)
    (out / "profile.json").write_bytes(profile_bytes)
    digest = hashlib.sha256(plan_bytes).hexdigest()
    project = "p08-kt2-" + uuid.uuid4().hex[:12]
    env = {"PG": plan["processing_guarantee"], "PARTITIONS": "1", "JOB": "baseline", "JOB_ARGS": ""}
    if plan["topology"] == TWO_LEVEL_TOPOLOGY:
        # Docker mounts this child directly. The private parent protects it on the host.
        gate.chmod(0o755)
        save(gate / "alert.json", plan["alert"])
        (gate / "alert.json").chmod(0o644)
    for action in faults:
        if action["trigger"]["type"] == "signal":
            # The Flink container and host may have different UIDs on Linux.
            gate.chmod(0o777)
            save(gate / "config.json", {"run_id": project, "action_id": action["id"],
                 "name": action["trigger"]["name"], "window_start": action["parameters"]["window_start"]})
            (gate / "config.json").chmod(0o644)
    stand = Stand(project, out, env, overlays, timeout)
    journal = Journal(out / "journal.jsonl")
    summary = {"run_id": project, "plan_sha256": digest, "topology": plan["topology"],
               "execution": "incomplete", "faults_confirmed": [], "validation": None}
    broker = None
    try:
        journal.log("starting_stand", run_id=project, plan_sha256=digest)
        stand.start()
        stages = [(desc, stand.flink(desc["service"], desc["window"])) for desc in profile["jobs"]]
        summary["jobs"] = [job.ready() for _, job in stages]
        images = json.loads(stand.compose("images", "--format", "json"))
        summary["images"] = {image["Repository"] + ":" + image["Tag"]: image["ID"] for image in images}
        topics = [profile[k] for k in ("input", "intermediate", "output", "late") if k in profile]
        broker = Broker(f"127.0.0.1:{stand.port}", topics, out, project)
        broker.start()
        journal.log("ready", jobs=summary["jobs"])
        actions(plan, stand, broker, journal)
        journal.log("all_actions_completed")
        certificates = []
        for index, (desc, job) in enumerate(stages):
            wait_for("Flink running after actions", job.running, timeout)
            proof = job.finalization(plan["evaluate_until_ms"] + desc["watermark_offset_ms"])
            proof["service"] = desc["service"]
            if index == 0 and faults and faults[0]["scenario"] == "process_restart":
                before = summary["jobs"][0]["initial_attempt"]["attempt"]
                restored = job.checkpoints()["latest"]["restored"]
                if not restored or proof["final_attempt"]["attempt"] <= before:
                    raise RuntimeError("Missing new task attempt or checkpoint restoration after restart")
                proof["restored_checkpoint"] = restored
                if faults[0]["trigger"]["type"] == "signal":
                    signal, replay = (read(out / "gate" / name) for name in ("signal.json", "replay.json"))
                    if any(signal[k] != replay[k] for k in ("name", "action_id", "run_id", "window_start", "subtask")):
                        raise RuntimeError("Replay does not identify the stopped window and action")
                    if not before <= signal["attempt"] < replay["attempt"] <= proof["final_attempt"]["attempt"]:
                        raise RuntimeError("Replay did not originate from a new attempt")
                    if replay["minute_stats"] != signal["minute_stats"]:
                        raise RuntimeError("Recovered minute differs from the minute held before the fault")
                    journal.log("stage_replayed", action_id=faults[0]["id"], replay=replay)
            certificates.append(proof)
            journal.log("window_finalized", **proof)
        ends = broker.drained(timeout)
        if any(job.attempt() != proof["final_attempt"] for (_, job), proof in zip(stages, certificates)):
            raise RuntimeError("Window attempt changed before Kafka collection completed")
        broker.close()
        broker = None
        save(out / "completion.json", {"jobs": certificates, "kafka": ends})
        journal.log("collection_complete", **ends)
        summary["faults_confirmed"] = [a["id"] for a in faults]
        summary["execution"] = "completed"
        summary["validation"] = validate(out, profile)
        journal.log("validation", **summary["validation"])
    except (Exception, KeyboardInterrupt) as error:
        summary["error"] = f"{type(error).__name__}: {error}"
        journal.log("failed", error=summary["error"])
        print(summary["error"], file=sys.stderr, flush=True)
    finally:
        try:
            if broker is not None:
                broker.close()
        finally:
            try:
                stand.close()
            except Exception as error:
                summary["cleanup_error"] = str(error)
            save(out / "summary.json", summary)
            journal.file.close()
    return int(summary["execution"] != "completed" or summary["validation"] != {"status":"pass","exit_code":0}
               or "cleanup_error" in summary)
