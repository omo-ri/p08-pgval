"""Seeded HTTP-monitor workload. Event time is independent of real publication rate."""
import argparse
from datetime import datetime, timedelta
import json
from pathlib import Path
import random

from pgval.plan import TWO_LEVEL_TOPOLOGY, planned_events


def generate(seed, periods, requests_per_minute, rate, guarantee, faults):
    if periods < 1 or requests_per_minute < 4 or requests_per_minute > 60000 - 2:
        raise ValueError("Provide at least one period and 4..59998 requests per minute")
    rng = random.Random(seed)
    errors = (0, 1, 2, 0, 4, 1, 0, 3, 0, 1)
    events = []
    def request(ms, code, latency):
        return {"id": len(events) + 1, "timestamp": (datetime(1970, 1, 1) + timedelta(milliseconds=ms)).isoformat(timespec="milliseconds"),
                "error_code": code, "response_time": latency}
    for minute in range(periods * 10):
        count = requests_per_minute + minute % 3
        codes = [503] * errors[minute % 10] + [200] * (count - errors[minute % 10])
        rng.shuffle(codes)
        for i, code in enumerate(codes):
            events.append(request(minute * 60000 + (i + 1) * 60000 // (count + 1), code, rng.randint(8, 970)))
    horizon = periods * 600000
    main = list(events)
    for ms in (horizon + 1, horizon + 60001):
        events.append(request(ms, 200, 1))
    publish = {"id": "publish-main", "type": "publish", "topic": "request", "rate_per_second": rate,
               "trigger": {"type": "test_start"}, "events": main}
    tail = {**publish, "id": "publish-tail", "events": events[-2:],
            "trigger": {"type": "action", "action_id": "publish-main", "phase": "completed"}}
    plan = {"schema_version": 2, "topology": TWO_LEVEL_TOPOLOGY, "window_ms": 60000, "period_ms": 600000,
            "processing_guarantee": guarantee, "evaluate_until_ms": horizon, "allowed_lateness_ms": 0,
            "alert": {"condition": {"metric": "status_counts.5xx", "op": "<=", "value": 1}, "m": 1, "n": 2},
            "generator": {"name": "http-monitor", "seed": seed, "periods": periods,
                          "base_requests_per_minute": requests_per_minute},
            "input": {"topic": "request", "key_field": "id"},
            "output": {"topic": "period_status", "intermediate": "minute_stats", "isolation_level": "read_committed"},
            "completion": {"type": "advance_watermarks_all_partitions", "requires_executor_confirmation": True},
            "actions": [publish, *faults, tail]}
    planned_events(plan)
    return plan


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out-dir", required=True, type=Path)
    parser.add_argument("--periods", type=int, default=60)
    parser.add_argument("--requests-per-minute", type=int, default=8)
    parser.add_argument("--rate", type=float, default=45)
    parser.add_argument("--seed", type=int, default=11)
    parser.add_argument("--guarantee", choices=("e1", "a1"), default="e1")
    parser.add_argument("--faults-json", type=Path)
    args = parser.parse_args()
    faults = json.loads(args.faults_json.read_text(encoding="utf-8")) if args.faults_json else []
    plan = generate(args.seed, args.periods, args.requests_per_minute, args.rate, args.guarantee, faults)
    args.out_dir.mkdir(parents=True, exist_ok=False)
    (args.out_dir / "plan.json").write_text(json.dumps(plan, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
