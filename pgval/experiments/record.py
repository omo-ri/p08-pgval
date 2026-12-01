"""Record an actual run and inspection of its Kafka evidence as an asciinema v2 cast."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import shlex
import subprocess
import sys
import time


def record(source, plan_file, out, profile, cast_path):
    cast_path.parent.mkdir(parents=True, exist_ok=True)
    plan = json.loads(plan_file.read_text(encoding="utf-8"))
    rel = lambda path: os.path.relpath(path, source)
    cmd = ["-u", "-m", "pgval.executor", "kafka", "--plan", rel(plan_file), "--out", rel(out)]
    if profile:
        cmd.extend(["--profile", rel(profile)])
    start = time.perf_counter()
    with cast_path.open("x", encoding="utf-8", newline="\n") as cast:
        header = {"version":2,"width":122,"height":28,"timestamp":int(time.time()),"title":"PGVal KT-2 | live executor",
                  "env":{"TERM":"xterm-256color","SHELL":"python"}}
        cast.write(json.dumps(header)+"\n")
        def emit(text):
            encoding = sys.stdout.encoding or "utf-8"
            print(text.encode(encoding, "backslashreplace").decode(encoding), flush=True)
            cast.write(json.dumps([round(time.perf_counter()-start,4),"o",text+"\r\n"], ensure_ascii=False)+"\n")
            cast.flush()
        emit("$ python " + shlex.join(cmd))
        emit("plan SHA-256  " + hashlib.sha256(plan_file.read_bytes()).hexdigest())
        emit("topology      " + plan["topology"])
        for action in plan["actions"]:
            detail = (f"{len(action['events'])} events at {action['rate_per_second']} events/s" if action["type"] == "publish"
                      else f"{action['scenario']} on {action['target']}, hold {action['duration_ms']} ms")
            emit("  " + action["id"] + "   " + detail)
        proc = subprocess.Popen([sys.executable, *cmd], cwd=source, stdout=subprocess.PIPE,
                                env={**os.environ, "PYTHONIOENCODING": "utf-8"},
                                stderr=subprocess.STDOUT, text=True, encoding="utf-8", errors="replace")
        for line in proc.stdout:
            emit(line.rstrip())
        status = proc.wait()
        emit(f"executor exited {status}")
        if status:
            raise RuntimeError(f"Recorded experiment failed ({status})")
        audit = subprocess.run([sys.executable,"-m","pgval.executor.audit","--run",rel(out)],
                               cwd=source, capture_output=True, text=True, encoding="utf-8", check=True)
        checks = json.loads(audit.stdout)
        emit("$ python -m pgval.executor.audit --run " + rel(out))
        emit(f"actual input   {checks['input']['observed']} / {checks['input']['planned']}   {checks['input']['status'].upper()}")
        emit("visible rows   " + "   ".join(f"{topic}={count}" for topic,count in checks["topic_records"].items()))
        emit("faults         " + json.dumps(checks["confirmed_faults"], separators=(",",":")))
        completion = json.loads((out/"completion.json").read_text(encoding="utf-8"))
        for stage in completion["jobs"]:
            wm = min(int(p["value"]) for p in stage["watermark"]["subtasks"])
            restored = stage.get("restored_checkpoint",{}).get("id","-")
            emit(f"{stage['service']}   watermark={wm}   checkpoint={stage['completed_checkpoint']['id']}   restored={restored}")
        if (out/"gate/replay.json").exists():
            before, after = [json.loads((out/"gate"/name).read_text()) for name in ("signal.json","replay.json")]
            emit(f"stage window   {before['window_start']} ms   attempt {before['attempt']} -> {after['attempt']}")
            minute = after["minute_stats"]
            emit(f"minute result  requests={minute['request_ids']}  status_counts={minute['status_counts']}")
        fence = completion["kafka"]
        emit("Kafka EOF      " + str(fence["consumer_eof"]))
        emit("stable end     " + str(fence["last_stable_offset"]))
        emit(f"validator      {checks['validator_status'].upper()}    evidence audit   {checks['status'].upper()}")


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--source", type=Path, default=Path.cwd())
    p.add_argument("--plan", type=Path, required=True)
    p.add_argument("--profile", type=Path)
    p.add_argument("--out", type=Path, required=True)
    p.add_argument("--cast", type=Path, required=True)
    a = p.parse_args()
    record(a.source.resolve(), a.plan.resolve(), a.out.resolve(), a.profile.resolve() if a.profile else None, a.cast.resolve())
