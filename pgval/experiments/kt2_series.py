"""Sequential KT-2 pilot series. Parameter choices and controls are fixed before execution."""
import argparse
from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import random
import subprocess
import sys
import time

from pgval.generator.http import generate
from pgval.executor.audit import inspect
from pgval.plan import planned_events


ROOT = Path(__file__).resolve().parents[2]
PROFILE = ROOT / "pgval/app/http-profile.json"
EXAMPLES = ROOT / "pgval/executor/examples"
FILES = {"control": None, "timer": "restart.json", "delay": "delay.json", "stage": "before-minute.json"}
STAND_FILES = (
    "pgval/app/target/kt2-http.jar",
    "pgval/app/compose.yaml",
    "pgval/app/http-compose.yaml",
    "pgval/app/http-profile.json",
    "pgval/app/http-proxy.json",
    "pgval/executor/stand.yaml",
)


def stand_hashes():
    return {name: hashlib.sha256((ROOT / name).read_bytes()).hexdigest() for name in STAND_FILES}


def write(path, obj):
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(obj, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    tmp.replace(path)


@contextmanager
def exclusive_series(directory):
    directory.mkdir(parents=True, exist_ok=True)
    with (directory / ".series.lock").open("a+b") as lock:
        if os.name == "nt":
            import msvcrt
            if lock.tell() == 0:
                lock.write(b"0")
                lock.flush()
            lock.seek(0)
            msvcrt.locking(lock.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl
            fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield


def suite(destination, seeds):
    if len(set(seeds)) != len(seeds):
        raise ValueError("The seeds in one series must be distinct")
    destination.mkdir(parents=True, exist_ok=True)
    (destination / "plans").mkdir(exist_ok=True)
    rng = random.Random(2026)
    hashes = stand_hashes()
    manifest = {"seeds": seeds, "periods": 60, "requests_per_minute": 8, "rate": 45,
                "guarantee": "e1", "bin_seconds": 15, "threshold": 0.90,
                "control_reference": "bins 2 through 6 after first main send (30..105 s)",
                "recovery": "end of third consecutive qualified post-removal bin during ongoing input",
                "order_seed": 2026, "stand_sha256": hashes, "runs": []}
    index = destination / "series.json"
    accepted = {}
    if index.exists():
        previous = json.loads(index.read_bytes())
        if previous.get("seeds") != seeds or previous.get("stand_sha256") != hashes:
            raise RuntimeError("The seeds or stand changed; use a new series output directory")
        accepted = {entry["key"]: entry for entry in previous["runs"] if entry.get("status") == "passed"}
    for seed in seeds:
        order = list(FILES)
        rng.shuffle(order)
        for mode in order:
            key = f"s{seed}-{mode}"
            actions = json.loads((EXAMPLES / FILES[mode]).read_text()) if FILES[mode] else []
            plan = generate(seed, 60, 8, 45, "e1", actions)
            plan_file = destination / "plans" / (key + ".json")
            rendered = (json.dumps(plan, ensure_ascii=False, indent=2) + "\n").encode()
            if plan_file.exists() and plan_file.read_bytes() != rendered:
                raise RuntimeError(f"Existing plan differs: {plan_file}")
            plan_file.write_bytes(rendered)
            inputs = json.dumps(planned_events(plan), sort_keys=True, separators=(",", ":")).encode()
            entry = {"key": key, "seed": seed, "mode": mode, "input_sha256": hashlib.sha256(inputs).hexdigest(),
                     "plan_sha256": hashlib.sha256(rendered).hexdigest()}
            accepted_trial = accepted.get(key)
            manifest["runs"].append(entry)
            attempt = 1
            while True:
                out = destination / (key if attempt == 1 else f"{key}-attempt{attempt}")
                if not out.exists():
                    break
                old_file = out / "summary.json"
                if (old_file.exists() and accepted_trial and accepted_trial["folder"] == out.name
                        and accepted_trial["plan_sha256"] == entry["plan_sha256"]):
                    old = json.loads(old_file.read_text(encoding="utf-8"))
                    if (old.get("execution") == "completed" and (old.get("validation") or {}).get("status") == "pass"
                            and old.get("plan_sha256") == entry["plan_sha256"] and not old.get("cleanup_error")
                            and inspect(out)["status"] == "pass"):
                        break
                attempt += 1
            entry["folder"] = out.name
            write(index, manifest)
            if not out.exists():
                if stand_hashes() != hashes:
                    raise RuntimeError("The stand changed before the trial")
                print(f"{time.strftime('%H:%M:%S')} {key} -> {out.name}", flush=True)
                subprocess.run([sys.executable, "-u", "-m", "pgval.executor", "kafka",
                                "--plan", str(plan_file), "--out", str(out), "--profile", str(PROFILE)],
                               cwd=ROOT, check=True)
                if stand_hashes() != hashes:
                    raise RuntimeError("The stand changed during the trial")
            entry["status"] = "passed"
            write(index, manifest)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--seeds", type=int, nargs="+", default=[11, 22, 33])
    args = parser.parse_args()
    with exclusive_series(args.out.resolve()):
        suite(args.out.resolve(), args.seeds)
