"""Recheck the pilot runs from raw Kafka captures and rebuild the comparison tables."""
import argparse
from collections import defaultdict
import csv
import hashlib
import json
from pathlib import Path
from statistics import median

from pgval.executor.audit import inspect
from pgval.executor.metrics import analyze
from pgval.plan import planned_events
from pgval.validator import two_level, two_level_check
from pgval.validator.records import read_records


def read(path):
    return json.loads(path.read_text(encoding="utf-8"))


def dump(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def table(path, records):
    with path.open("w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, fieldnames=list(records[0]))
        writer.writeheader()
        writer.writerows(records)


def rebuild(series, dest):
    manifest = read(series / "series.json")
    runs, seeds = manifest["runs"], manifest["seeds"]
    modes = {"control", "timer", "delay", "stage"}
    expected_pairs = {(s,m) for s in seeds for m in modes}
    if len(runs) != len(expected_pairs) or {(r["seed"],r["mode"]) for r in runs} != expected_pairs:
        raise ValueError("The four-mode series is incomplete")
    dest.mkdir(parents=True, exist_ok=True)
    by_seed = {}
    controls = {}
    for trial in runs:
        folder = series / trial["folder"]
        plan_file = folder / "plan.json"
        if hashlib.sha256(plan_file.read_bytes()).hexdigest() != trial["plan_sha256"]:
            raise ValueError(f"{folder}: plan hash mismatch")
        plan = read(plan_file)
        planned = planned_events(plan)
        encoded = json.dumps(planned, sort_keys=True, separators=(",", ":")).encode()
        if hashlib.sha256(encoded).hexdigest() != trial["input_sha256"]:
            raise ValueError(f"{folder}: input hash mismatch")
        publications = [a for a in plan["actions"] if a["type"] == "publish"]
        controls_only = {**plan, "actions": publications}
        if by_seed.setdefault(trial["seed"], controls_only) != controls_only:
            raise ValueError("Paired trials differ in configuration or publications")
        audit = inspect(folder)
        dump(folder / "audit.json", audit)
        if trial.get("status") != "passed" or audit["status"] != "pass":
            raise ValueError(f"{folder}: {audit}")
        observed = read_records(folder / "request.jsonl")
        expected = two_level.aggregate_requests(plan, observed)
        checked = two_level_check.validate(
            expected, read_records(folder / "minute_stats.jsonl"), read_records(folder / "period_status.jsonl"),
            horizon=plan["evaluate_until_ms"], complete=True, guarantee=plan["processing_guarantee"])
        saved = read(folder / "validation.json")
        if checked["status"] != "pass" or any(saved.get(key) != value for key, value in checked.items()):
            raise ValueError(f"{folder}: independently recalculated verdict differs from the saved result")
        if trial["mode"] == "control":
            steady = analyze(folder, manifest["bin_seconds"])["steady_control_candidate_eps"]
            if not steady:
                raise ValueError(f"{folder}: no nonzero steady control throughput to compare")
            controls[trial["seed"]] = steady
    summaries, bins = [], []
    for trial in runs:
        seed, mode = trial["seed"], trial["mode"]
        folder = series / trial["folder"]
        result = analyze(folder, manifest["bin_seconds"], None if mode == "control" else controls[seed])
        dump(folder / "metrics.json", result)
        check = read(folder / "validation.json")["levels"]
        proof = read(folder / "completion.json")
        for point in result["throughput_bins"]:
            bins.append({"seed":seed, "mode":mode, "origin":"first_main_send", **point})
        recovery = result["recovery"] or {}
        for point in recovery.get("post_removal_bins", []):
            bins.append({"seed":seed, "mode":mode, "origin":"fault_removed", **point})
        middle, tail = result["latency_ms"]["p50"], result["latency_ms"]["p95"]
        summaries.append({"seed":seed, "mode":mode, "folder":trial["folder"], "events":result["measured_input"],
                          "observed_input":result["input_observed"], "correct_minutes":check["minute_stats"]["correct_results"],
                          "correct_periods":check["period_status"]["correct_results"],
                          "period_fraction":check["period_status"]["correct_result_fraction"], "all_visible_eps":result["all_visible_eps"],
                          "p50_lower_ms":middle["lower"], "p50_upper_ms":middle["upper"],
                          "p95_lower_ms":tail["lower"], "p95_upper_ms":tail["upper"],
                          "control_eps":controls[seed], "post_fault_input_s":recovery.get("ongoing_input_s"),
                          "post_fault_requests":recovery.get("requests_sent_after_removal"),
                          "recovery_s":recovery.get("confirmed_s"), "censored":recovery.get("censored"),
                          "minute_attempt":proof["jobs"][0]["final_attempt"]["attempt"],
                          "period_attempt":proof["jobs"][1]["final_attempt"]["attempt"]})
    table(dest / "runs.csv", summaries)
    table(dest / "throughput.csv", bins)
    grouped = defaultdict(list)
    for r in summaries:
        grouped[r["mode"]].append(r)
    metrics = ["period_fraction","all_visible_eps","p50_lower_ms","p50_upper_ms","p95_lower_ms","p95_upper_ms",
               "recovery_s","post_fault_input_s","post_fault_requests"]
    aggregate = {}
    for mode, group in grouped.items():
        stats = {"n": len(group), "recovery_observed":sum(r["recovery_s"] is not None for r in group)}
        for key in metrics:
            values = [r[key] for r in group if r[key] is not None]
            stats[key] = {"median":median(values),"min":min(values),"max":max(values)} if values else None
        aggregate[mode] = stats
    dump(dest / "aggregate.json", aggregate)
    return summaries


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--series", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    results = rebuild(args.series, args.out)
    print(f"Verified {len(results)} matched trials. Tables in {args.out}")
