"""Timing from actual Kafka delivery acknowledgements and read_committed observations."""
import argparse
from bisect import bisect_left
import json
from math import ceil
from pathlib import Path
from statistics import mean
from pgval.validator.records import timestamp

NS = 1_000_000_000


def rows(path):
    with path.open(encoding="utf-8") as data:
        return [json.loads(row) for row in data if row.strip()]


def quantile(values, q):
    return sorted(values)[ceil(len(values) * q) - 1]


def bins(timestamps, start, end, seconds):
    width = seconds * NS
    points = []
    left = start
    while left + width <= end:
        right = left + width
        count = bisect_left(timestamps, right) - bisect_left(timestamps, left)
        points.append({"start_s": (left-start)/NS, "end_s": (right-start)/NS,
                       "unique_requests": count, "events_per_second": count / seconds})
        left = right
    return points


def confirmed_recovery(points, target):
    streak = 0
    for point in points:
        streak = streak + 1 if point["events_per_second"] >= target else 0
        if streak == 3:
            return point["end_s"]
    return None


def analyze(folder, seconds=15, reference=None):
    if seconds <= 0:
        raise ValueError("Positive bin width required")
    read = lambda name: json.loads((folder / name).read_text(encoding="utf-8"))
    report, plan, profile = read("validation.json"), read("plan.json"), read("profile.json")
    if report["status"] != "pass" or not (folder / "completion.json").is_file():
        raise ValueError(f"{folder}: correctness and collection must be established before measuring")
    journal = rows(folder / "journal.jsonl")
    records, deliveries = rows(folder / "records.jsonl"), rows(folder / "deliveries.jsonl")
    by_id = {d["event_id"]: d for d in deliveries}
    evidence = {r["value"]["id"]: r for r in records if r["topic"] == profile["input"]}
    if len(by_id) != len(deliveries) or set(evidence) != set(by_id):
        raise ValueError("Ambiguous input IDs or missing delivery receipts")
    for identifier, event in evidence.items():
        delivery = by_id[identifier]
        if (event["partition"], event["offset"]) != (delivery["partition"], delivery["offset"]):
            raise ValueError("Delivery receipt and observed input disagree")
        if event["timestamp_type"] != 2:
            raise ValueError("Expected broker LogAppendTime")
    # UTC timestamps are parsed with the same public convention as the plan, without
    # importing computation from the application or its Oracle.
    def measured(event):
        return timestamp(event["value"]["timestamp"]) < plan["evaluate_until_ms"]
    measured_ids = {i for i, event in evidence.items() if measured(event)}
    minutes = {}
    if "intermediate" in profile:
        for record in records:
            if record["topic"] == profile["intermediate"]:
                minute = record["value"]
                minutes[minute["window_start"]] = minute["request_ids"]
    visible = {}
    for record in records:
        if record["topic"] != profile["output"]:
            continue
        row = record["value"]
        if "intermediate" in profile and row["window_start"] >= plan["evaluate_until_ms"]:
            continue
        ids = ([i for key in row["minute_windows"] for i in minutes[key]]
               if "intermediate" in profile else row["clickIds"])
        for identifier in ids:
            if identifier in measured_ids:
                visible.setdefault(identifier, record["monotonic_ns"])
    if measured_ids != set(visible) or not measured_ids:
        raise ValueError("Confirmed outputs do not cover the expected measured input")
    start = min(by_id[i]["sent"]["monotonic_ns"] for i in measured_ids)
    last_send = max(by_id[i]["sent"]["monotonic_ns"] for i in measured_ids)
    observed = sorted(visible.values())
    samples = bins(observed, start, last_send, seconds)
    # Broker and host wall clocks can differ. The real append lies between local
    # send and acks=all notification. Both bounds end at first consumer visibility.
    lower = [max(0, visible[i] - by_id[i]["ack"]["monotonic_ns"]) / 1e6 for i in measured_ids]
    upper = [(visible[i] - by_id[i]["sent"]["monotonic_ns"]) / 1e6 for i in measured_ids]
    if min(upper) < 0:
        raise ValueError("Output observed before initial publication")
    stable = samples[2:7]
    summary = {"measured_input": len(measured_ids), "input_observed": len(evidence), "duration_s": (last_send-start)/NS,
               "bin_s": seconds, "steady_control_candidate_eps": mean(p["events_per_second"] for p in stable) if stable else None,
               "all_visible_eps": len(measured_ids)*NS/(observed[-1]-start),
               "latency_ms": {name: {"lower": quantile(lower, q), "upper": quantile(upper, q)}
                              for name, q in (("p50", 0.50), ("p95", 0.95))},
               "latency_definition": "Kafka input append (bounded by send and ack) to first observation of final committed output",
               "throughput_bins": samples, "recovery": None}
    removed = [event for event in journal if event["phase"] == "fault_removed"]
    if removed:
        origin = removed[0]["monotonic_ns"]
        post = bins(observed, origin, last_send, seconds)
        target = reference * 0.9 if reference is not None else None
        recovered = confirmed_recovery(post, target) if target is not None else None
        summary["recovery"] = {"reference_eps": reference, "target_eps": target, "confirmed_s": recovered,
                               "ongoing_input_s": (last_send - origin)/NS,
                               "requests_sent_after_removal": sum(by_id[i]["sent"]["monotonic_ns"] > origin for i in measured_ids),
                               "post_removal_bins": post, "censored": recovered is None if reference is not None else None}
    return summary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run", type=Path, required=True)
    parser.add_argument("--control", type=Path, help="Paired no-fault run on identical publications")
    parser.add_argument("--bin-seconds", type=int, default=15)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    reference = None
    if args.control:
        def publications(folder):
            plan = json.loads((folder / "plan.json").read_text(encoding="utf-8"))
            return [a for a in plan["actions"] if a["type"] == "publish"]
        if publications(args.run) != publications(args.control):
            parser.error("Control and measured run must use identical publications")
        control = analyze(args.control, args.bin_seconds)
        if control["recovery"] is not None or not control["steady_control_candidate_eps"]:
            parser.error("A no-fault control with stationary observations is required")
        reference = control["steady_control_candidate_eps"]
    data = analyze(args.run, args.bin_seconds, reference)
    args.out.write_text(json.dumps(data, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
