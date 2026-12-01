"""Check error attribution using copies of two actual runs; original captures remain readable."""
import argparse
import json
from pathlib import Path
import subprocess
import sys


def rows(path):
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line]


def write_rows(path, data):
    path.write_text("".join(json.dumps(r,separators=(",",":"))+"\n" for r in data),encoding="utf-8")


def adjudicate(name, original, out, topics, changed_topic, change, status, complete=True):
    dest=out/name
    dest.mkdir(parents=True,exist_ok=False)
    files={t:original/(t+".jsonl") for t in topics}
    if changed_topic:
        copied=rows(files[changed_topic])
        change(copied)
        files[changed_topic]=dest/(changed_topic+".jsonl")
        write_rows(files[changed_topic],copied)
    args=[sys.executable,"-m","pgval.validator","--plan",str(original/"plan.json"),"--observed-inputs",str(files[topics[0]]),
          "--report",str(dest/"validation.json")]
    if "minute_stats" in topics:
        args.extend(["--minute-stats",str(files["minute_stats"]),"--period-status",str(files["period_status"])])
    else:
        args.extend(["--outputs",str(files["output"])])
    if complete:
        args.append("--complete")
    run=subprocess.run(args,capture_output=True,text=True,encoding="utf-8")
    result=json.loads((dest/"validation.json").read_text(encoding="utf-8"))
    if run.returncode!=1 or result["status"]!=status:
        raise AssertionError(f"{name}: {result}")
    return {"case":name,"modified_topic":changed_topic,"expected":status,"observed":result["status"]}


def verify(sst,http,out):
    tests=[]
    tests.append(adjudicate("missing-input",sst,out,["click","output"],"click",lambda x:x.pop(0),"invalid_input"))
    tests.append(adjudicate("wrong-sst-output-type",sst,out,["click","output"],"output",
                          lambda rows: rows[0].update(clickIds="invalid"),"fail"))
    def replace_one(values,field):
        value=values[0][field]
        value[-1]=value[0]
    http_topics=["request","minute_stats","period_status"]
    tests.append(adjudicate("missing-output-field",http,out,http_topics,"period_status",lambda x:x[0].pop("alert_level"),"fail"))
    tests.append(adjudicate("compensating-request",http,out,http_topics,"minute_stats",lambda x:replace_one(x,"request_ids"),"fail"))
    tests.append(adjudicate("compensating-minute",http,out,http_topics,"period_status",lambda x:replace_one(x,"minute_windows"),"fail"))
    tests.append(adjudicate("unconfirmed-collection",http,out,http_topics,None,None,"incomplete",False))
    for name,bad,good in (("missing-output-field","period_status","minute_stats"),
                          ("compensating-request","minute_stats","period_status"),
                          ("compensating-minute","period_status","minute_stats")):
        report=json.loads((out/name/"validation.json").read_text())
        assert report["levels"][bad]["issues"] and not report["levels"][good]["issues"]
    report = json.loads((out/"wrong-sst-output-type/validation.json").read_text())
    assert report["issues"][0]["error"] == "malformed_application_output"
    (out/"cases.json").write_text(json.dumps(tests,indent=2)+"\n",encoding="utf-8")
    print(f"{len(tests)} negative controls matched expected verdicts")


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    for key in ("sst","http","out"):
        p.add_argument("--"+key,required=True,type=Path)
    a=p.parse_args()
    verify(a.sst,a.http,a.out)
