"""Check saved transport/fault evidence independently of the application's Oracle."""
import argparse
from collections import Counter, defaultdict
import hashlib
import json
from pathlib import Path
from pgval.plan import input_key_field


def load(path):
    return json.loads(path.read_text(encoding="utf-8"))


def records(path):
    with path.open(encoding="utf-8") as file:
        return [json.loads(row) for row in file if row.strip()]


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def classify_inputs(expected, actual):
    want = Counter(map(canonical, expected))
    got = Counter(map(canonical, actual))
    return {"status": "match" if got == want else "invalid_input", "planned": len(expected), "observed": len(actual),
            "missing": sum((want-got).values()), "extra": sum((got-want).values())}


def transport_errors(folder, captured, topics, kafka, plan):
    errors = []
    if set(captured) - set(topics):
        errors.append("unplanned topics in capture")
    for topic in topics:
        data = captured[topic]
        offsets = [r["offset"] for r in data]
        if (offsets != sorted(set(offsets)) or any(r["partition"] != 0 for r in data)
                or [r["value"] for r in data] != records(folder / (topic + ".jsonl"))):
            errors.append(f"{topic}: offset order, partition or saved values differ")
        end = kafka["log_end"][topic]
        if (end != kafka["last_stable_offset"][topic] or kafka["consumer_eof"][topic] < end
                or (offsets and end <= offsets[-1]) or kafka["isolation_level"] != "read_committed"):
            errors.append(f"{topic}: incomplete committed offset fence")
    receipts = records(folder / "deliveries.jsonl")
    inbound = captured[plan["input"]["topic"]]
    received = Counter((r["partition"], r["offset"], r["value"]["id"]) for r in inbound if isinstance(r["value"], dict) and "id" in r["value"])
    acknowledged = Counter((r["partition"], r["offset"], r["event_id"]) for r in receipts)
    key_field = input_key_field(plan)
    try:
        wrong_key = any(json.loads(r["key"]) != r["value"].get(key_field)
                        for r in inbound if isinstance(r["value"], dict))
    except (TypeError, ValueError):
        wrong_key = True
    if received != acknowledged or wrong_key:
        errors.append("Kafka keys or producer receipts differ from observed input")
    return errors


def window_errors(plan, profile, summary, proof):
    errors = []
    if len(proof["jobs"]) != len(profile["jobs"]) or len(summary.get("jobs", [])) != len(profile["jobs"]):
        errors.append("missing Flink stage finalization")
    for desc, initial, stage in zip(profile["jobs"], summary.get("jobs", []), proof["jobs"]):
        wm = stage["watermark"]
        threshold = plan["evaluate_until_ms"] + desc["watermark_offset_ms"]
        cp = stage["completed_checkpoint"]
        if (stage["service"] != desc["service"] or wm["required"] != threshold
                or wm["job_id"] != initial["job_id"] or wm["vertex_id"] != initial["window_vertex"]
                or stage["final_attempt"]["status"] != "RUNNING"
                or not wm["subtasks"] or min(int(w["value"]) for w in wm["subtasks"]) < threshold
                or cp["status"] != "COMPLETED" or cp["id"] <= stage["last_triggered_at_observation"]):
            errors.append(f"{desc['service']}: incomplete watermark/checkpoint evidence")
    return errors


def fault_evidence(plan, profile, summary, proof, captured, journal, folder):
    errors = []
    by_phase = defaultdict(list)
    for row in journal:
        if "action_id" in row:
            by_phase[row["action_id"]].append(row)
    confirmed = []
    for action in (a for a in plan["actions"] if a["type"] == "fault"):
        entries = by_phase[action["id"]]
        phases = [e["phase"] for e in entries]
        required = ["started", "fault_applied", "fault_removed", "completed"]
        if action["scenario"] == "process_restart":
            required.insert(1, "kill_requested")
        if action["trigger"]["type"] == "signal":
            required = ["stage_observed", *required, "stage_replayed"]
        if [p for p in phases if p in required] != required:
            errors.append(f"{action['id']}: missing or misordered observations")
            continue
        selected = {e["phase"]: e for e in entries}
        applied, removed = selected["fault_applied"], selected["fault_removed"]
        elapsed_ms = (removed["monotonic_ns"] - applied["monotonic_ns"]) / 1e6
        if elapsed_ms + 25 < action["duration_ms"]:
            errors.append(f"{action['id']}: shorter than specified")
            continue
        if action["scenario"] == "process_restart":
            killed = selected["kill_requested"]
            if not summary.get("jobs") or not proof.get("jobs"):
                errors.append(f"{action['id']}: missing Flink recovery evidence")
                continue
            initial_job, final_job = summary["jobs"][0], proof["jobs"][0]
            restored = final_job.get("restored_checkpoint", {})
            initial_attempt = initial_job["initial_attempt"]["attempt"]
            final_attempt = final_job["final_attempt"]["attempt"]
            if (applied["exit_code"] != 137 or killed["container"] != applied["container"]
                    or applied["container"] != removed["container"] or killed["started_at"] == removed["started_at"]
                    or final_attempt <= initial_attempt or not restored.get("id")
                    or not initial_job["initial_checkpoint"] <= restored["id"] < final_job["completed_checkpoint"]["id"]):
                errors.append(f"{action['id']}: unverified process replacement")
                continue
        elif action["scenario"] == "network_delay":
            if (applied["rule"]["attributes"]["latency"] != action["parameters"]["latency_ms"]
                    or applied["rule"]["stream"] != "downstream" or removed["active_rules"] != []):
                errors.append(f"{action['id']}: incorrect latency rule")
                continue
        if action["trigger"]["type"] == "signal":
            if action["scenario"] != "process_restart":
                errors.append(f"{action['id']}: a stage signal requires a process restart")
                continue
            signal, replay = selected["stage_observed"]["signal"], selected["stage_replayed"]["replay"]
            stage = {"run_id": summary["run_id"], "action_id": action["id"], "name": action["trigger"]["name"],
                     "window_start": action["parameters"]["window_start"], "subtask": 0}
            if (any(signal.get(key) != value or replay.get(key) != value for key, value in stage.items())
                    or not initial_attempt <= signal["attempt"] < replay["attempt"] <= final_attempt
                    or replay["minute_stats"] != signal["minute_stats"]
                    or signal != load(folder / "gate/signal.json") or replay != load(folder / "gate/replay.json")
                    or signal["minute_stats"] not in [r["value"] for r in captured[profile["intermediate"]]]):
                errors.append(f"{action['id']}: stage replay or visible minute does not match")
                continue
        confirmed.append({"action_id": action["id"], "observed_duration_ms": elapsed_ms})
    return confirmed, errors


def inspect(folder):
    plan = load(folder / "plan.json")
    profile, summary = load(folder / "profile.json"), load(folder / "summary.json")
    proof = load(folder / "completion.json")
    journal = records(folder / "journal.jsonl")
    captured = defaultdict(list)
    for record in records(folder / "records.jsonl"):
        captured[record["topic"]].append(record)
    topics = [profile[field] for field in ("input", "intermediate", "output", "late") if field in profile]
    expected = [e for a in plan["actions"] if a["type"] == "publish" for e in a["events"]]
    inbound = captured[profile["input"]]
    input_evidence = classify_inputs(expected, [r["value"] for r in inbound])
    sha = hashlib.sha256((folder / "plan.json").read_bytes()).hexdigest()
    errors = transport_errors(folder, captured, topics, proof["kafka"], plan)
    errors.extend(window_errors(plan, profile, summary, proof))
    confirmed, fault_errors = fault_evidence(plan, profile, summary, proof, captured, journal, folder)
    errors.extend(fault_errors)
    if [fault["action_id"] for fault in confirmed] != summary.get("faults_confirmed"):
        errors.append("Confirmed fault IDs disagree with the run summary")
    if (sha != summary["plan_sha256"] or summary["execution"] != "completed"
            or plan["topology"] != profile["topology"] or plan["topology"] != summary["topology"]):
        errors.append("Unconfirmed plan identity or incomplete execution")
    output_errors = []
    fields = profile.get("required_fields", {})
    if not fields and plan["topology"] == "pgval_flink_sst":
        fields = {profile["output"]: ["page", "windowStart", "windowEnd", "clickIds", "updateIds"]}
    for topic, required in fields.items():
        for row in captured[topic]:
            value = row["value"]
            missing = [key for key in required if not isinstance(value, dict) or key not in value]
            if missing:
                output_errors.append({"topic": topic, "partition": row["partition"], "offset": row["offset"], "missing": missing})
    raw_validator = load(folder / "validation.json")["status"]
    verdict = classify(input_evidence["status"], errors, output_errors, raw_validator)
    return {"status": verdict, "plan_sha256": sha, "input": input_evidence, "output_schema_errors": output_errors,
            "evidence_errors": errors, "confirmed_faults": confirmed, "validator_status": raw_validator,
            "topic_records": {topic: len(captured[topic]) for topic in topics}}


def classify(input_status, evidence_errors, output_schema_errors, validator_status):
    if input_status != "match":
        return "invalid_input"
    if evidence_errors:
        return "invalid_evidence"
    if output_schema_errors or validator_status == "fail":
        return "incorrect_output"
    return "pass" if validator_status == "pass" else "inconclusive_validation"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run", required=True, type=Path)
    parser.add_argument("--out", type=Path)
    args = parser.parse_args()
    try:
        result = inspect(args.run)
    except (OSError, ValueError, TypeError, KeyError) as error:
        result = {"status": "invalid_evidence", "error": str(error)}
    text = json.dumps(result, indent=2, ensure_ascii=False)
    if args.out:
        args.out.write_text(text+"\n", encoding="utf-8")
    print(json.dumps(result, indent=2))
    return int(result["status"] != "pass")


if __name__ == "__main__":
    raise SystemExit(main())
