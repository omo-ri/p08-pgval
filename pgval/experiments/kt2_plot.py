"""Plot measured throughput for one matched repeat. Optional dependency: matplotlib."""
import argparse
import csv
import json
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

from pgval.executor.metrics import rows


def plot(series, tables, out, seed):
    trials = {r["mode"]:r for r in json.loads((series/"series.json").read_text())["runs"] if r["seed"] == seed}
    with (tables/"throughput.csv").open(newline="",encoding="utf-8") as file:
        data = [r for r in csv.DictReader(file) if int(r["seed"]) == seed and r["origin"] == "first_main_send"]
    ymax = 1.15 * max([45, *(float(r["events_per_second"]) for r in data)])
    colors = {"control":"#315781","timer":"#72529A","delay":"#09796B","stage":"#AB512E"}
    labels = {"control":"Без сбоя","timer":"Рестарт по таймеру","delay":"Задержка сети","stage":"Рестарт по стадии"}
    fig, axes = plt.subplots(2,2,sharex=True,sharey=True,figsize=(10.8,6.6),layout="constrained")
    fig.suptitle(f"Надёжная пропускная способность, seed {seed}",fontsize=17,fontweight="bold")
    for ax,(mode,title) in zip(axes.flat,labels.items()):
        selected = [r for r in data if r["mode"] == mode]
        rates = [float(r["events_per_second"]) for r in selected]
        edges = [float(r["start_s"]) for r in selected]+[float(selected[-1]["end_s"])]
        ax.stairs(rates,edges,color=colors[mode],linewidth=2,baseline=None)
        folder=series/trials[mode]["folder"]
        journal=rows(folder/"journal.jsonl")
        origin=min(d["sent"]["monotonic_ns"] for d in rows(folder/"deliveries.jsonl"))
        signals={e["phase"]:(e["monotonic_ns"]-origin)/1e9 for e in journal if e["phase"] in ("fault_applied","fault_removed")}
        if signals:
            ax.axvspan(signals["fault_applied"],signals["fault_removed"],color="#B95D49",alpha=.18,label="Действие отказа")
        ax.axhline(45,color="#71808C",linestyle=":",linewidth=1,label="Подача 45 запр./с")
        ax.set_title(title,loc="left",fontsize=12)
        ax.grid(axis="y",alpha=.25)
        ax.spines[["top","right"]].set_visible(False)
        ax.set_ylim(0, ymax)
        ax.legend(loc="lower right",frameon=False,fontsize=8)
    fig.supxlabel("Время после начала подачи, с  ·  полные интервалы по 15 с")
    fig.supylabel("Уникальные запросы в видимом итоговом топике, запр./с")
    fig.savefig(out,dpi=165)
    plt.close(fig)


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--series",type=Path,required=True)
    p.add_argument("--tables",type=Path,required=True)
    p.add_argument("--out",type=Path,required=True)
    p.add_argument("--seed",type=int,default=11)
    a=p.parse_args()
    plot(a.series,a.tables,a.out,a.seed)
