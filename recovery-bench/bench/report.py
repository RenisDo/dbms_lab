"""Figures and tables from a matrix result directory (preliminary: C1, C1b, C4, C8).

    python -m bench.report results/<matrix_id>

Conventions (spec 16): one fixed colour per DBMS throughout (PG blue, MySQL orange), profile
by line style / hatch, points = median of repetitions, error bars = min..max, n written on
the figure, PNG 200 dpi. Only matplotlib + pandas.
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import pandas as pd  # noqa: E402

from . import paths, summary  # noqa: E402
from .ledger import read_ledger  # noqa: E402
from .verify import W1_CLASSES  # noqa: E402

DPI = 200
ENGINE_COLOR = {"pg": "#257de0", "mysql": "#f47230"}          # validated categorical slots 1-2
ENGINE_LABEL = {"pg": "PostgreSQL 18", "mysql": "MySQL 8.4"}
PROFILE_ORDER = ["durable", "relaxed", "unsafe", "nofpw"]
PROFILE_HATCH = {"durable": "", "relaxed": "//", "unsafe": "xx", "nofpw": ".."}
PROFILE_STYLE = {"durable": "-", "relaxed": "--", "unsafe": ":", "nofpw": "-."}
CLASS_COLOR = {"OK_DURABLE": "#c8c8c8", "OK_ABSENT": "#e6e6e6", "INFLIGHT_PRESENT": "#00b894",
               "INFLIGHT_ABSENT": "#6a4ce2", "LOST_ACKED": "#ec4647", "PHANTOM": "#f2a600",
               "PARTIAL": "#ee7fac"}
TEXT = "#191919"
MUTED = "#666666"
GRID = "#e6e6e6"


def _style(ax, title: str, xlabel: str = "", ylabel: str = "") -> None:
    ax.set_title(title, loc="left", fontsize=11, color=TEXT)
    ax.set_xlabel(xlabel, color=MUTED)
    ax.set_ylabel(ylabel, color=MUTED)
    ax.grid(axis="y", color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)
    for s in ("top", "right"):
        ax.spines[s].set_visible(False)
    for s in ("left", "bottom"):
        ax.spines[s].set_color("#bbbbbb")
    ax.tick_params(colors=MUTED)


def _save(fig, out: Path) -> Path:
    out.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(out, dpi=DPI, bbox_inches="tight", facecolor="white")
    plt.close(fig)
    return out


def load_summary(mdir: Path) -> pd.DataFrame:
    f = summary.build(mdir.name)
    df = pd.read_csv(f, dtype={"block": str, "run_id": str})
    df["block"] = df["block"].fillna("")
    if df.empty:
        return df
    return df[df["valid"] == True].copy()  # noqa: E712


def _verify(mdir: Path, run_id: str) -> dict:
    return json.loads((mdir / "runs" / run_id / "verify.json").read_text(encoding="utf-8"))


# ---------------------------------------------------------------- C1 / C1b

def _w1_class_table(mdir: Path, df: pd.DataFrame, concurrency: int) -> pd.DataFrame:
    rows = []
    sel = df[(df.workload == "w1") & df.volume.isna() & (df.concurrency == concurrency)]
    for _, r in sel.iterrows():
        cls = _verify(mdir, r.run_id).get("classes", {})
        rows.append({"engine": r.engine, "profile": r.profile, "run_id": r.run_id, **cls})
    return pd.DataFrame(rows)


def chart_c1(mdir: Path, df: pd.DataFrame, concurrency: int = 100) -> list[Path]:
    t = _w1_class_table(mdir, df, concurrency)
    if t.empty:
        return []
    groups = [(e, p) for e in ("pg", "mysql") for p in PROFILE_ORDER
              if ((t.engine == e) & (t.profile == p)).any()]
    sums = {g: t[(t.engine == g[0]) & (t.profile == g[1])][W1_CLASSES].sum() for g in groups}
    nrun = {g: int(((t.engine == g[0]) & (t.profile == g[1])).sum()) for g in groups}
    labels = [f"{ENGINE_LABEL[e]}\n{p} (n={nrun[(e, p)]})" for e, p in groups]
    outs = []

    # C1: 100 % stacked (spec form)
    fig, ax = plt.subplots(figsize=(max(6, 1.3 * len(groups)), 4.5))
    bottoms = [0.0] * len(groups)
    for c in W1_CLASSES:
        vals = [100 * sums[g][c] / max(1, sums[g].sum()) for g in groups]
        ax.bar(range(len(groups)), vals, bottom=bottoms, width=0.6, color=CLASS_COLOR[c],
               edgecolor="white", linewidth=1, label=c)
        bottoms = [b + v for b, v in zip(bottoms, vals)]
    for i, g in enumerate(groups):
        lost = int(sums[g]["LOST_ACKED"])
        ax.text(i, 101, f"lost {lost}", ha="center", va="bottom", fontsize=8,
                color=TEXT if lost else MUTED)
    ax.set_xticks(range(len(groups)), labels, fontsize=8)
    ax.set_ylim(0, 108)
    _style(ax, f"C1 · W1 ledger classes, concurrency {concurrency} (sum over repetitions)",
           ylabel="% of attempts")
    ax.legend(fontsize=7, ncol=4, loc="upper center", bbox_to_anchor=(0.5, -0.18), frameon=False)
    outs.append(_save(fig, mdir / "figures" / "C1_ledger_classes.png"))

    # C1b: the non-OK classes as counts on a log axis (they are < 1 % and vanish in C1)
    bad = ["LOST_ACKED", "INFLIGHT_PRESENT", "INFLIGHT_ABSENT", "PHANTOM", "PARTIAL"]
    fig, ax = plt.subplots(figsize=(max(6, 1.3 * len(groups)), 4.2))
    w = 0.8 / len(bad)
    for j, c in enumerate(bad):
        vals = [sums[g][c] / nrun[g] for g in groups]
        xs = [i - 0.4 + w / 2 + j * w for i in range(len(groups))]
        ax.bar(xs, [v if v > 0 else float("nan") for v in vals], width=w - 0.02,
               color=CLASS_COLOR[c], label=c)
        for x, v in zip(xs, vals):
            if v == 0:
                ax.text(x, 0.6, "0", ha="center", va="bottom", fontsize=6, color=MUTED)
    ax.set_yscale("log")
    ax.set_ylim(0.5, None)
    ax.set_xticks(range(len(groups)), labels, fontsize=8)
    _style(ax, f"C1b · non-OK ledger classes per run (mean), concurrency {concurrency}",
           ylabel="transactions per run (log)")
    ax.legend(fontsize=7, ncol=5, loc="upper center", bbox_to_anchor=(0.5, -0.18), frameon=False)
    outs.append(_save(fig, mdir / "figures" / "C1b_non_ok_classes.png"))
    return outs


# ---------------------------------------------------------------- C4

def chart_c4(mdir: Path, df: pd.DataFrame, window_ms: float = 1500.0,
             bin_ms: float = 25.0) -> list[Path]:
    w1 = df[(df.workload == "w1") & (df.n_lost_acked > 0)]
    if w1.empty:
        return []
    r = w1.sort_values("n_lost_acked").iloc[len(w1) // 2]      # median-loss run = representative
    rdir = mdir / "runs" / r.run_id
    tl = json.loads((rdir / "timeline.json").read_text(encoding="utf-8"))
    v = _verify(mdir, r.run_id)
    lost = {x["rid"] for x in v.get("wrong_transactions", []) if x["class"] == "LOST_ACKED"}
    t_kill = tl["t_kill_req_ns"]
    kill_ms = (tl["t_kill_done_ns"] - t_kill) / 1e6
    surv, gone = [], []
    for x in read_ledger(rdir / "ledger"):
        if x.get("st") == "ACKED" and x.get("t_ack") and x.get("phase") == "main":
            d = (x["t_ack"] - t_kill) / 1e6
            if d >= -window_ms:
                (gone if x["rid"] in lost else surv).append(d)
    nb = int(window_ms / bin_ms)
    nb += int(kill_ms // bin_ms) + 1
    edges = [-window_ms + i * bin_ms for i in range(nb + 1)]
    fig, ax = plt.subplots(figsize=(8, 4))
    ax.hist([surv, gone], bins=edges, stacked=True, color=["#c8c8c8", CLASS_COLOR["LOST_ACKED"]],
            edgecolor="white", linewidth=0.5,
            label=[f"ACKed, recovered (n={len(surv)})", f"ACKed, LOST (n={len(gone)})"])
    ax.axvspan(0, kill_ms, color="#efefef", zorder=0)
    ax.axvline(0, color=TEXT, linewidth=1)
    ax.text(kill_ms / 2, ax.get_ylim()[1] * 0.97, f"docker kill\nrunning\n({kill_ms:.0f} ms)",
            ha="center", va="top", fontsize=7, color=MUTED)
    _style(ax, f"C4 · ACK time relative to the kill request — {r.run_id}\n"
               f"loss window {v.get('loss_window_eff_ms', 0):.0f} ms before the last ACK seen "
               f"({v.get('loss_window_ms', 0):.0f} ms before docker kill returned)",
           xlabel="t_ack − t_kill_req (ms)", ylabel=f"ACKs per {bin_ms:.0f} ms")
    ax.legend(fontsize=8, frameon=False, loc="upper left")
    return [_save(fig, mdir / "figures" / "C4_loss_timeline.png")]


# ---------------------------------------------------------------- C8

def chart_c8(mdir: Path, df: pd.DataFrame) -> list[Path]:
    w2 = df[(df.workload == "w2") & (df.commit_half != True)]  # noqa: E712
    w2 = w2[w2.m_workers == 16]
    if w2.empty:
        return []
    fig, ax = plt.subplots(figsize=(7, 4.5))
    for eng in ("pg", "mysql"):
        d = w2[w2.engine == eng]
        if d.empty:
            continue
        for col, ls, mk, name in (("recovery_time_ms", "-", "o", "t_ready"),
                                  ("rows_usable_ms", "--", "s", "t_rows_usable")):
            g = d.groupby("rows_per_tx")[col].agg(["median", "min", "max", "count"]).dropna()
            if g.empty:
                continue
            x = g.index.to_numpy(dtype=float)
            ax.errorbar(x, g["median"] / 1000, yerr=[(g["median"] - g["min"]) / 1000,
                                                     (g["max"] - g["median"]) / 1000],
                        color=ENGINE_COLOR[eng], linestyle=ls, linewidth=2, marker=mk,
                        markersize=7 if mk == "o" else 9, markerfacecolor="white" if mk == "s"
                        else ENGINE_COLOR[eng], markeredgewidth=2, capsize=3,
                        label=f"{ENGINE_LABEL[eng]} · {name}")
    n = int(w2.groupby(["engine", "rows_per_tx"]).size().min())
    ax.set_xscale("log")
    m = int(w2.m_workers.dropna().iloc[0]) if w2.m_workers.notna().any() else "?"
    _style(ax, f"C8 · W2: {m} large uncommitted tx at crash (median, min–max, n≥{n})",
           xlabel="rows updated per transaction (log)", ylabel="seconds after docker start")
    ax.set_ylim(0, None)
    ax.grid(axis="x", color=GRID, linewidth=0.5)
    ax.legend(fontsize=8, frameon=False)
    return [_save(fig, mdir / "figures" / "C8_w2_undo.png")]


def build(mdir: Path) -> list[Path]:
    df = load_summary(mdir)
    if df.empty:
        print(f"no valid runs in {mdir}")
        return []
    outs: list[Path] = []
    for fn in (chart_c1, chart_c4, chart_c8):
        try:
            outs += fn(mdir, df)
        except Exception as exc:  # noqa: BLE001 - one bad chart must not hide the others
            print(f"{fn.__name__} failed: {exc!r}")
    return outs


def main(argv: list[str] | None = None) -> int:
    argv = argv if argv is not None else sys.argv[1:]
    if not argv:
        print("usage: python -m bench.report results/<matrix_id>")
        return 2
    mdir = Path(argv[0])
    if not mdir.is_absolute() and not mdir.exists():
        mdir = paths.BENCH_ROOT / mdir
    for p in build(mdir.resolve()):
        print(p)
    return 0


if __name__ == "__main__":
    sys.exit(main())
