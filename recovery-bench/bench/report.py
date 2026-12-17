"""Figures C1-C12 and tables (T1, resources.md, lost_transactions.csv) from a matrix result dir.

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


def _tier(df: pd.DataFrame) -> str:
    """Title suffix naming the crash tier when a matrix holds only VM-stop runs."""
    if "crash_kind" in df and (df.crash_kind == "os").all():
        return ", VM stop (wsl --shutdown)"
    return ""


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
    _style(ax, f"C1 · W1 ledger classes, concurrency {concurrency}{_tier(df)} (sum over repetitions)",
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
    _style(ax, f"C1b · non-OK ledger classes per run (mean), concurrency {concurrency}{_tier(df)}",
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
    cmd = "wsl --shutdown" if r.get("crash_kind") == "os" else "docker kill"
    ax.text(kill_ms / 2, ax.get_ylim()[1] * 0.97, f"{cmd}\nrunning\n({kill_ms:.0f} ms)",
            ha="center", va="top", fontsize=7, color=MUTED)
    _style(ax, f"C4 · ACK time relative to the kill request — {r.run_id}\n"
               f"loss window {v.get('loss_window_eff_ms', 0):.0f} ms before the last ACK seen "
               f"({v.get('loss_window_ms', 0):.0f} ms before {cmd} returned)",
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


# ---------------------------------------------------------------- shared helpers

PROFILE_MARKER = {"durable": "o", "relaxed": "s", "unsafe": "^", "nofpw": "D"}
ENGINES = ("pg", "mysql")


def _process(df: pd.DataFrame) -> pd.DataFrame:
    """Process-kill runs only (the OS-crash tier is reported separately)."""
    if "crash_kind" not in df:
        return df
    return df[df.crash_kind.fillna("process") == "process"]


def _w1_random(df: pd.DataFrame) -> pd.DataFrame:
    d = _process(df)
    return d[(d.workload == "w1") & d.volume.isna()]


def _agg(d: pd.DataFrame, by, col: str) -> pd.DataFrame:
    return d.groupby(by)[col].agg(["median", "min", "max", "count"]).dropna(subset=["median"])


def _errline(ax, g: pd.DataFrame, scale: float = 1.0, **kw):
    x = g.index.to_numpy(dtype=float)
    med = g["median"].to_numpy(dtype=float) * scale
    lo = med - g["min"].to_numpy(dtype=float) * scale
    hi = g["max"].to_numpy(dtype=float) * scale - med
    return ax.errorbar(x, med, yerr=[lo, hi], capsize=3, linewidth=2, markersize=7,
                       markeredgewidth=1.5, **kw)


def _series_kw(eng: str, prof: str) -> dict:
    return {"color": ENGINE_COLOR[eng], "linestyle": PROFILE_STYLE.get(prof, "-"),
            "marker": PROFILE_MARKER.get(prof, "o"),
            "markerfacecolor": ENGINE_COLOR[eng] if prof == "durable" else "white",
            "label": f"{ENGINE_LABEL[eng]} · {prof}"}


def _nmin(d: pd.DataFrame, by) -> int:
    return int(d.groupby(by).size().min()) if not d.empty else 0


def _log_x(ax, values) -> None:
    vs = sorted(set(int(v) for v in values))
    ax.set_xscale("log")
    ax.set_xticks(vs, [f"{v:,}" for v in vs])
    ax.minorticks_off()


def _group_labels(d: pd.DataFrame, groups, prof_name=lambda p: p) -> list[str]:
    return [f"{ENGINE_LABEL[e]}\n{prof_name(p)} "
            f"(n={int(((d.engine == e) & (d.profile == p)).sum())})" for e, p in groups]


# ---------------------------------------------------------------- C2 / C3 / C5 / C6

def chart_c2(mdir: Path, df: pd.DataFrame) -> list[Path]:
    d = _w1_random(df)
    if d.concurrency.nunique() < 2:
        return []
    fig, axes = plt.subplots(1, 2, figsize=(11, 4.2))
    for eng in ENGINES:
        for prof in PROFILE_ORDER:
            e = d[(d.engine == eng) & (d.profile == prof)]
            if e.empty:
                continue
            _errline(axes[0], _agg(e, "concurrency", "n_lost_acked"), **_series_kw(eng, prof))
            lw = e[e.n_lost_acked > 0]
            if not lw.empty:
                _errline(axes[1], _agg(lw, "concurrency", "loss_window_eff_ms"),
                         **_series_kw(eng, prof))
    n = _nmin(d, ["engine", "profile", "concurrency"])
    _style(axes[0], f"C2a · ACKed tx lost per crash (median, min–max, n≥{n})",
           "client connections (log)", "LOST_ACKED per run (symlog)")
    axes[0].set_yscale("symlog", linthresh=1)
    _style(axes[1], "C2b · loss window, runs with loss only", "client connections (log)",
           "earliest lost ACK → last ACK seen (ms)")
    for ax in axes:
        _log_x(ax, d.concurrency.unique())
        ax.set_ylim(0, None)
    axes[0].legend(fontsize=7, frameon=False)
    fig.tight_layout()
    return [_save(fig, mdir / "figures" / "C2_lost_vs_concurrency.png")]


def chart_c3(mdir: Path, df: pd.DataFrame, concurrency: int = 100) -> list[Path]:
    d = _w1_random(df)
    d = d[d.concurrency == concurrency]
    if d.empty:
        return []
    fig, ax = plt.subplots(figsize=(7, 4.5))
    for eng, prof in [(e, p) for e in ENGINES for p in PROFILE_ORDER]:
        e = d[(d.engine == eng) & (d.profile == prof)]
        if e.empty:
            continue
        tx, ly = e.tps_avg, e.n_lost_acked
        kw = _series_kw(eng, prof)
        kw.pop("linestyle")
        ax.errorbar([tx.median()], [ly.median()],
                    xerr=[[tx.median() - tx.min()], [tx.max() - tx.median()]],
                    yerr=[[ly.median() - ly.min()], [ly.max() - ly.median()]],
                    capsize=3, markersize=9, markeredgewidth=1.5, linestyle="none", **kw)
        ax.annotate(f"{prof} (n={len(e)})", (tx.median(), ly.median()), xytext=(7, 5),
                    textcoords="offset points", fontsize=7, color=MUTED)
    ax.set_yscale("symlog", linthresh=1)
    ax.set_ylim(-0.2, None)
    _style(ax, f"C3 · price of durability at {concurrency} connections (median, min–max)",
           "throughput (committed tx/s)", "LOST_ACKED per crash (symlog)")
    ax.grid(axis="x", color=GRID, linewidth=0.5)
    ax.legend(fontsize=7, frameon=False, loc="upper left", bbox_to_anchor=(1.01, 1))
    return [_save(fig, mdir / "figures" / "C3_tps_vs_lost.png")]


def chart_c5(mdir: Path, df: pd.DataFrame) -> list[Path]:
    d = _w1_random(df)
    profs = [p for p in PROFILE_ORDER if (d.profile == p).any()]
    if d.concurrency.nunique() < 2 or not profs:
        return []
    fig, axes = plt.subplots(2, len(profs), figsize=(4 * len(profs), 6.5), sharey="row",
                             squeeze=False)
    for j, prof in enumerate(profs):
        for eng in ENGINES:
            e = d[(d.engine == eng) & (d.profile == prof)]
            if e.empty:
                continue
            kw = {"color": ENGINE_COLOR[eng], "marker": "o", "label": ENGINE_LABEL[eng]}
            _errline(axes[0][j], _agg(e, "concurrency", "tps_avg"), **kw)
            _errline(axes[1][j], _agg(e, "concurrency", "lat_p95_ms"), **kw)
        _style(axes[0][j], prof, "", "tx/s" if j == 0 else "")
        _style(axes[1][j], "", "client connections (log)", "p95 latency (ms)" if j == 0 else "")
        for ax in (axes[0][j], axes[1][j]):
            _log_x(ax, d.concurrency.unique())
            ax.set_ylim(0, None)
    axes[0][0].legend(fontsize=7, frameon=False)
    n = _nmin(d, ["engine", "profile", "concurrency"])
    fig.suptitle(f"C5 · W1 throughput and p95 latency by profile (median, min–max, n≥{n}; "
                 f"each DB container limited to 4 CPUs)", x=0.01, ha="left", fontsize=11)
    fig.tight_layout()
    return [_save(fig, mdir / "figures" / "C5_throughput_latency.png")]


def chart_c6(mdir: Path, df: pd.DataFrame) -> list[Path]:
    d = _w1_random(df).dropna(subset=["recovery_time_ms"])
    if d.empty:
        return []
    groups = [(e, p) for e in ENGINES for p in PROFILE_ORDER
              if ((d.engine == e) & (d.profile == p)).any()]
    fig, ax = plt.subplots(figsize=(max(6, 1.3 * len(groups)), 4.2))
    for i, (eng, prof) in enumerate(groups):
        v = d[(d.engine == eng) & (d.profile == prof)].recovery_time_ms.to_numpy() / 1000
        jit = [(k % 7 - 3) * 0.04 for k in range(len(v))]
        ax.scatter([i + j for j in jit], v, s=18, color=ENGINE_COLOR[eng], alpha=0.55,
                   edgecolors="white", linewidths=0.5, zorder=3)
        med = float(pd.Series(v).median())
        ax.hlines(med, i - 0.3, i + 0.3, color=TEXT, linewidth=2, zorder=4)
        ax.text(i + 0.32, med, f"{med:.1f}", va="center", fontsize=7, color=TEXT)
    ax.set_xticks(range(len(groups)), _group_labels(d, groups), fontsize=8)
    ax.set_ylim(0, None)
    _style(ax, "C6 · W1 recovery time, docker start → first successful SELECT 1 "
               "(all concurrencies; bar = median)", ylabel="seconds")
    return [_save(fig, mdir / "figures" / "C6_recovery_by_profile.png")]


# ---------------------------------------------------------------- C7 / C9

def chart_c7(mdir: Path, df: pd.DataFrame) -> list[Path]:
    d = _process(df)
    d = d[(d.workload == "w1") & d.volume.notna()]
    if d.empty:
        return []
    fig, ax = plt.subplots(figsize=(7, 4.5))
    for eng in ENGINES:
        e = d[d.engine == eng]
        if e.empty:
            continue
        g = _agg(e, "volume", "recovery_time_ms")
        _errline(ax, g, scale=1 / 1000, color=ENGINE_COLOR[eng], marker="o",
                 label=ENGINE_LABEL[eng])
        rb = e.groupby("volume").log_redo_bytes.median()
        for x, y in zip(g.index, g["median"] / 1000):
            if pd.notna(rb.get(x)):
                ax.annotate(f"{rb[x] / 1024 ** 2:,.0f} MB log", (x, y), xytext=(6, -12),
                            textcoords="offset points", fontsize=7, color=MUTED)
    _log_x(ax, d.volume.unique())
    ax.set_ylim(0, None)
    n = _nmin(d, ["engine", "volume"])
    _style(ax, f"C7 · W1-volume: recovery time vs tx executed before the crash "
               f"(median, min–max, n≥{n})", "ACKed transactions before kill (log)",
           "seconds after docker start")
    ax.legend(fontsize=8, frameon=False)
    return [_save(fig, mdir / "figures" / "C7_recovery_vs_volume.png")]


def chart_c9(mdir: Path, df: pd.DataFrame, rows_per_tx: int = 20000) -> list[Path]:
    d = _process(df)
    d = d[(d.workload == "w2") & (d.commit_half != True) & (d.rows_per_tx == rows_per_tx)]  # noqa: E712
    if d.m_workers.nunique() < 2:
        return []
    fig, ax = plt.subplots(figsize=(7, 4.5))
    for eng in ENGINES:
        e = d[d.engine == eng]
        for col, ls, mk, name in (("recovery_time_ms", "-", "o", "t_ready"),
                                  ("rows_usable_ms", "--", "s", "t_rows_usable")):
            g = _agg(e, "m_workers", col)
            if g.empty:
                continue
            _errline(ax, g, scale=1 / 1000, color=ENGINE_COLOR[eng], linestyle=ls, marker=mk,
                     markerfacecolor="white" if mk == "s" else ENGINE_COLOR[eng],
                     label=f"{ENGINE_LABEL[eng]} · {name}")
    _log_x(ax, d.m_workers.unique())
    ax.set_ylim(0, None)
    n = _nmin(d, ["engine", "m_workers"])
    _style(ax, f"C9 · W2-M: concurrent uncommitted tx of {rows_per_tx:,} rows "
               f"(median, min–max, n≥{n})", "uncommitted transactions at crash (M, log)",
           "seconds after docker start")
    ax.legend(fontsize=8, frameon=False)
    return [_save(fig, mdir / "figures" / "C9_w2_m.png")]


# ---------------------------------------------------------------- C10 / C11 (W3)

def _w3(df: pd.DataFrame) -> pd.DataFrame:
    d = _process(df)
    return d[d.workload == "w3"].dropna(subset=["redo_bytes"])


def _polyfit(x, y) -> tuple[float, float]:
    n = len(x)
    mx, my = sum(x) / n, sum(y) / n
    sxx = sum((a - mx) ** 2 for a in x)
    k = sum((a - mx) * (b - my) for a, b in zip(x, y)) / sxx if sxx else 0.0
    return k, my - k * mx


def _fpw_name(p: str) -> str:
    return "fpw/doublewrite on" if p == "durable" else "fpw/doublewrite off"


def chart_c10(mdir: Path, df: pd.DataFrame) -> list[Path]:
    d = _w3(df)
    if d.empty:
        return []
    fig, axes = plt.subplots(1, 2, figsize=(11, 4.4))
    for j, (col, scale, title) in enumerate((
            ("redo_elapsed_s", 1.0, "C10a · redo phase (from the server log)"),
            ("recovery_time_ms", 1e-3, "C10b · docker start → ready"))):
        ax = axes[j]
        for eng in ENGINES:
            for prof in ("durable", "nofpw"):
                e = d[(d.engine == eng) & (d.profile == prof)].dropna(subset=[col])
                if e.empty:
                    continue
                ax.scatter(e.redo_bytes / 1024 ** 3, e[col] * scale, s=40,
                           marker="o" if prof == "durable" else "D",
                           color=ENGINE_COLOR[eng] if prof == "durable" else "white",
                           edgecolors=ENGINE_COLOR[eng], linewidths=1.5, zorder=3,
                           label=f"{ENGINE_LABEL[eng]} · {_fpw_name(prof)}")
            # fit on fpw/doublewrite-on runs only, and only if x is spread out enough
            e = d[(d.engine == eng) & (d.profile == "durable")].dropna(subset=[col])
            spread = (e.redo_bytes.max() - e.redo_bytes.min()) / e.redo_bytes.max() if len(e) else 0
            if len(e) >= 3 and spread >= 0.3:
                x = list(e.redo_bytes / 1024 ** 3)
                y = list(e[col] * scale)
                k, b = _polyfit(x, y)
                xs = [0.0, max(x) * 1.05]
                ax.plot(xs, [b + k * v for v in xs], color=ENGINE_COLOR[eng], linewidth=1,
                        alpha=0.7)
                if k > 0:
                    ax.annotate(f"≈ {1024 / k:,.0f} MB/s", (xs[1], b + k * xs[1]),
                                xytext=(-4, 4), textcoords="offset points", ha="right",
                                fontsize=8, color=TEXT)
        _style(ax, title, "redo/WAL since last checkpoint at kill (GB)",
               "seconds" if j == 0 else "")
        ax.set_xlim(0, None)
        ax.set_ylim(0, None)
        ax.grid(axis="x", color=GRID, linewidth=0.5)
    axes[0].legend(fontsize=7, frameon=False, loc="upper left")
    fig.suptitle(f"C10 · W3: replay speed (all W3 runs, n={len(d)}; line = least-squares fit "
                 f"per DBMS on fpw/doublewrite-on runs, slope as MB/s)", x=0.01, ha="left", fontsize=11)
    fig.tight_layout()
    return [_save(fig, mdir / "figures" / "C10_redo_speed.png")]


def chart_c11(mdir: Path, df: pd.DataFrame) -> list[Path]:
    d = _w3(df)
    if not (d.profile == "nofpw").any():
        return []
    d = d.assign(bytes_per_row=d.redo_bytes / d.w3_bulk_rows.where(d.w3_bulk_rows > 0))
    groups = [(e, p) for e in ENGINES for p in ("durable", "nofpw")
              if ((d.engine == e) & (d.profile == p)).any()]
    fig, axes = plt.subplots(1, 2, figsize=(10, 4.4))
    for ax, (col, ylabel, title) in zip(axes, (
            ("redo_rate_mb_s", "MB of redo per second", "C11a · redo generation rate"),
            ("bytes_per_row", "redo bytes per bulk-updated row",
             "C11b · redo per updated row (W1 traffic included)"))):
        for i, (eng, prof) in enumerate(groups):
            v = d[(d.engine == eng) & (d.profile == prof)][col].dropna()
            if v.empty:
                continue
            ax.bar(i, v.median(), width=0.6, color=ENGINE_COLOR[eng],
                   hatch="" if prof == "durable" else "//", edgecolor="white", linewidth=1)
            ax.errorbar(i, v.median(), yerr=[[v.median() - v.min()], [v.max() - v.median()]],
                        color=TEXT, capsize=3, linewidth=1)
            ax.text(i, v.max(), f"{v.median():,.0f}\n", ha="center", va="bottom", fontsize=7,
                    color=TEXT)
        ax.set_xticks(range(len(groups)),
                      _group_labels(d, groups, lambda p: "on" if p == "durable" else "off"),
                      fontsize=8)
        ax.set_ylim(0, None)
        _style(ax, title, ylabel=ylabel)
    fig.suptitle("C11 · W3-fpw: log amplification of full_page_writes / doublewrite "
                 "(median, min–max)", x=0.01, ha="left", fontsize=11)
    fig.tight_layout()
    return [_save(fig, mdir / "figures" / "C11_fpw_amplification.png")]


# ---------------------------------------------------------------- C12 + resources.md

def chart_c12(mdir: Path, df: pd.DataFrame) -> list[Path]:
    d = _w1_random(df).dropna(subset=["peak_mem_mb"])
    if d.concurrency.nunique() < 2:
        return []
    fig, axes = plt.subplots(1, 3, figsize=(13, 4))
    panels = (("peak_mem_mb", "C12a · DB container peak memory", "MB"),
              ("client_rss_mb_peak", "C12b · client peak RSS (all processes)", "MB"),
              ("median_cpu_pct", "C12c · DB container CPU during load (median)",
               "% of one core (limit 400 %)"))
    for ax, (col, title, ylabel) in zip(axes, panels):
        for eng in ENGINES:
            g = _agg(d[d.engine == eng], "concurrency", col)
            if not g.empty:
                _errline(ax, g, color=ENGINE_COLOR[eng], marker="o", label=ENGINE_LABEL[eng])
        _style(ax, title, "client connections (log)", ylabel)
        _log_x(ax, d.concurrency.unique())
        ax.set_ylim(0, None)
    axes[0].legend(fontsize=8, frameon=False)
    fig.tight_layout()
    return [_save(fig, mdir / "figures" / "C12_resources.png")]


def table_resources(mdir: Path, df: pd.DataFrame) -> list[Path]:
    d = _w1_random(df)
    if d.empty:
        return []
    lines = [
        "# Resources by load (W1-random, load phase; median over profiles and repetitions)", "",
        "Limits per DB container: 4 CPUs, mem_limit 8 GiB; PG shared_buffers = MySQL "
        "innodb_buffer_pool_size = 4 GiB. DB memory is Docker's figure (cgroup usage minus "
        "inactive page cache), so most of the OS cache PG relies on is not counted. "
        "CPU % is relative to one core (400 % = the container limit).", "",
        "| DBMS | connections | n | TPS | DB peak mem (MB) | DB CPU median / peak (%) | "
        "client RSS peak (MB) | client CPU peak (%) | max_connections to set |",
        "|---|---|---|---|---|---|---|---|---|"]
    for eng in ENGINES:
        for c in sorted(d.concurrency.unique()):
            e = d[(d.engine == eng) & (d.concurrency == c)]
            if e.empty:
                continue

            def m(col):
                v = e[col].median() if col in e else float("nan")
                return f"{v:,.0f}" if pd.notna(v) else "–"
            lines.append(f"| {ENGINE_LABEL[eng]} | {int(c)} | {len(e)} | {m('tps_avg')} | "
                         f"{m('peak_mem_mb')} | {m('median_cpu_pct')} / {m('peak_cpu_pct')} | "
                         f"{m('client_rss_mb_peak')} | {m('client_cpu_pct_peak')} | "
                         f"≥ {int(c) + 10} |")
    lines += ["", "max_connections = client connections + warmup (4) + probe/monitor headroom; "
              "the benchmark runs both servers with 1100."]
    out = mdir / "tables" / "resources.md"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return [out]


# ---------------------------------------------------------------- lost_transactions.csv

LOST_COLS = ["run_id", "engine", "profile", "crash_kind", "concurrency", "rid", "worker", "phase",
             "class", "ledger_status", "ack_to_kill_ms", "sent_to_kill_ms", "inv", "coupon", "q",
             "db_counts"]


def table_lost(mdir: Path, df: pd.DataFrame) -> list[Path]:
    rows = []
    for _, r in df[df.workload.isin(["w1", "w3"])].iterrows():
        for w in _verify(mdir, r.run_id).get("wrong_transactions", []):
            rows.append({"run_id": r.run_id, "engine": r.engine, "profile": r.profile,
                         "crash_kind": r.get("crash_kind", "process"),
                         "concurrency": r.concurrency, **{k: w.get(k) for k in LOST_COLS[5:]}})
    out = mdir / "tables" / "lost_transactions.csv"
    out.parent.mkdir(parents=True, exist_ok=True)
    pd.DataFrame(rows, columns=LOST_COLS).to_csv(out, index=False)
    return [out]


# ---------------------------------------------------------------- T1

_W1 = {"block": "w1_random"}
# (scenario, filter, metric column, scale, unit, better)
T1_ROWS = [
    ("W1 c100 durable: throughput", {**_W1, "profile": "durable", "concurrency": 100}, "tps_avg", 1, "tx/s", "high"),
    ("W1 c1000 durable: throughput", {**_W1, "profile": "durable", "concurrency": 1000}, "tps_avg", 1, "tx/s", "high"),
    ("W1 c100 durable: p95 latency", {**_W1, "profile": "durable", "concurrency": 100}, "lat_p95_ms", 1, "ms", "low"),
    ("W1 c100 durable: ACKed tx lost", {**_W1, "profile": "durable", "concurrency": 100}, "n_lost_acked", 1, "tx", "low"),
    ("W1 c100 relaxed: ACKed tx lost", {**_W1, "profile": "relaxed", "concurrency": 100}, "n_lost_acked", 1, "tx", "low"),
    ("W1 c100 unsafe: ACKed tx lost", {**_W1, "profile": "unsafe", "concurrency": 100}, "n_lost_acked", 1, "tx", "low"),
    ("W1 c100 durable: recovery time", {**_W1, "profile": "durable", "concurrency": 100}, "recovery_time_ms", 1e-3, "s", "low"),
    ("W1 c1000 durable: recovery time", {**_W1, "profile": "durable", "concurrency": 1000}, "recovery_time_ms", 1e-3, "s", "low"),
    ("W1-volume 100k tx: recovery time", {"block": "w1_volume", "volume": 100000}, "recovery_time_ms", 1e-3, "s", "low"),
    ("W2 16×20k rows open: ready", {"block": "w2_bulk", "rows_per_tx": 20000, "commit_half": False}, "recovery_time_ms", 1e-3, "s", "low"),
    ("W2 16×20k rows open: rows usable", {"block": "w2_bulk", "rows_per_tx": 20000, "commit_half": False}, "rows_usable_ms", 1e-3, "s", "low"),
    ("W2 16×50k rows open: rows usable", {"block": "w2_bulk", "rows_per_tx": 50000, "commit_half": False}, "rows_usable_ms", 1e-3, "s", "low"),
    ("W2-M 32×20k rows open: rows usable", {"block": "w2_m", "m_workers": 32}, "rows_usable_ms", 1e-3, "s", "low"),
    ("W3 2 GB redo: recovery time", {"block": "w3_redo", "log_target_gb": 2.0}, "recovery_time_ms", 1e-3, "s", "low"),
    ("W3 6 GB redo: recovery time", {"block": "w3_redo", "log_target_gb": 6.0}, "recovery_time_ms", 1e-3, "s", "low"),
    ("W3 6 GB redo, fpw/dblwr off: recovery time", {"block": "w3_fpw", "log_target_gb": 6.0}, "recovery_time_ms", 1e-3, "s", "low"),
    ("VM stop (wsl --shutdown), unsafe: ACKed tx lost", {"crash_kind": "os", "profile": "unsafe"}, "n_lost_acked", 1, "tx", "low"),
    ("VM stop (wsl --shutdown), relaxed: ACKed tx lost", {"crash_kind": "os", "profile": "relaxed"}, "n_lost_acked", 1, "tx", "low"),
]
TIE_RATIO = 1.10   # medians within 10 % (or equal) = tie


def _filter(df: pd.DataFrame, f: dict) -> pd.DataFrame:
    d = df if f.get("crash_kind") == "os" else _process(df)
    for k, v in f.items():
        if k not in d:
            return d.iloc[0:0]
        d = d[d[k] == v]
    return d


def _fmt(x: float | None, unit: str) -> str:
    if x is None:
        return "–"
    return f"{x:,.2f}" if unit == "s" and abs(x) < 100 else f"{x:,.0f}"


def winner(pg: float | None, my: float | None, better: str) -> str:
    if pg is None or my is None:
        return "–"
    if pg == my or (min(pg, my) > 0 and max(pg, my) / min(pg, my) < TIE_RATIO):
        return "tie"
    pg_better = pg < my if better == "low" else pg > my
    return "PostgreSQL" if pg_better else "MySQL"


def table_t1(mdir: Path, df: pd.DataFrame) -> list[Path]:
    lines = ["# T1 · Decision table (median over valid repetitions; ratio = PostgreSQL / MySQL)",
             "",
             f"Lower is better for time, latency and loss; higher for throughput. Medians "
             f"within {round((TIE_RATIO - 1) * 100)} % count as a tie. n = valid runs per DBMS.",
             "",
             "| Scenario | PostgreSQL 18 | MySQL 8.4 | ratio PG/MySQL | winner | n (PG/MySQL) |",
             "|---|---|---|---|---|---|"]
    for name, f, col, scale, unit, better in T1_ROWS:
        d = _filter(df, f)
        vals, ns = {}, {}
        for eng in ENGINES:
            v = d[d.engine == eng][col].dropna() if col in d else pd.Series(dtype=float)
            ns[eng] = len(v)
            vals[eng] = float(v.median()) * scale if len(v) else None
        pg, my = vals["pg"], vals["mysql"]
        if pg is None and my is None:
            continue
        ratio = "–"
        if pg is not None and my is not None:
            ratio = f"{pg / my:.2f}" if my else ("∞" if pg else "–")
        lines.append(f"| {name} | {_fmt(pg, unit)} {unit} | {_fmt(my, unit)} {unit} | {ratio} | "
                     f"{winner(pg, my, better)} | {ns['pg']}/{ns['mysql']} |")
    out = mdir / "tables" / "T1_decision.md"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return [out]


CHARTS = (chart_c1, chart_c2, chart_c3, chart_c4, chart_c5, chart_c6, chart_c7, chart_c8,
          chart_c9, chart_c10, chart_c11, chart_c12, table_t1, table_resources, table_lost)


def build(mdir: Path) -> list[Path]:
    df = load_summary(mdir)
    if df.empty:
        print(f"no valid runs in {mdir}")
        return []
    outs: list[Path] = []
    for fn in CHARTS:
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
