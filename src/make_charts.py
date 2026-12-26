"""Step 14: draw the charts for the findings from the CSV files exported by 12_findings.py.

Usage (from the project folder):  python src/make_charts.py
Reads  results/*.csv   and writes  results/chart_*.png
"""
import csv
import os
import textwrap

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

HERE = os.path.dirname(os.path.abspath(__file__))
RESULTS = os.path.join(os.path.dirname(HERE), "results")
BLUE, RED, GREY = "#2b6cb0", "#c53030", "#718096"


def read(name):
    with open(os.path.join(RESULTS, name + ".csv"), newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def save(fig, name):
    path = os.path.join(RESULTS, name + ".png")
    fig.tight_layout()
    fig.savefig(path, dpi=150)
    plt.close(fig)
    print("saved", path)


def hbar(ax, labels, values, colors, overall=None, fmt="{:.1f}%"):
    y = range(len(labels))
    ax.barh(list(y), values, color=colors)
    ax.set_yticks(list(y))
    ax.set_yticklabels(labels, fontsize=8)
    ax.invert_yaxis()
    for i, v in enumerate(values):
        ax.text(v + 0.4, i, fmt.format(v), va="center", fontsize=7)
    if overall is not None:
        ax.axvline(overall, color=GREY, linestyle="--", linewidth=1)
        ax.text(overall, -0.9, f"overall {overall:.1f}%", color=GREY, fontsize=7, ha="center")
    ax.set_xlim(0, max(values) * 1.15)
    ax.spines[["top", "right"]].set_visible(False)


# ---- 1. failure rate by facility group ----
rows = sorted(read("failure_by_facility"), key=lambda r: -float(r["failure_rate_pct"]))
overall = float(rows[0]["overall_failure_pct"])
labels = [f'{r["facility_group"]} (n={int(r["completed"]):,})' for r in rows]
vals = [float(r["failure_rate_pct"]) for r in rows]
cols = [RED if v > overall else BLUE for v in vals]
fig, ax = plt.subplots(figsize=(9, 5))
hbar(ax, labels, vals, cols, overall)
ax.set_xlabel("Failed inspections as % of completed inspections")
ax.set_title("Failure rate by facility group (red = above the overall rate)")
save(fig, "chart_1_failure_by_facility")

# ---- 2. failure rate by year ----
rows = sorted(read("failure_by_year"), key=lambda r: int(r["inspection_year"]))
years = [int(r["inspection_year"]) for r in rows]
vals = [float(r["failure_rate_pct"]) for r in rows]
overall = float(rows[0]["overall_failure_pct"])
fig, ax = plt.subplots(figsize=(9, 4.5))
ax.plot(years, vals, marker="o", color=BLUE)
ax.axhline(overall, color=GREY, linestyle="--", linewidth=1)
ax.text(years[0], overall + 0.25, f"overall {overall:.1f}%", color=GREY, fontsize=8)
ax.axvline(2018.5, color=RED, linestyle=":", linewidth=1)
ax.text(2018.55, min(vals), "violation codes\nrenumbered\n(July 2018)", color=RED, fontsize=7)
for yv, v in zip(years, vals):
    ax.text(yv, v + 0.3, f"{v:.1f}", ha="center", fontsize=7)
ax.set_xticks(years)
ax.set_xticklabels([str(y) + ("*" if y == years[-1] else "") for y in years], fontsize=8)
ax.set_ylabel("Failure rate (%)")
ax.set_title("Failure rate by year  (* last year is incomplete)")
ax.spines[["top", "right"]].set_visible(False)
save(fig, "chart_2_failure_by_year")

# ---- 3. violations most associated with failed inspections ----
rows = read("violations_failure_link")
overall = float(rows[0]["overall_failure_pct"])
fig, axes = plt.subplots(1, 2, figsize=(13, 5))
for ax, era, title in zip(axes, ["before_2018_07", "from_2018_07"],
                          ["Codes before July 2018", "Codes from July 2018"]):
    part = sorted([r for r in rows if r["code_era"] == era],
                  key=lambda r: -float(r["pct_of_affected_that_failed"]))
    labels = ["\n".join(textwrap.wrap(f'{r["violation_code"]}. {r["violation_title"].title()}', 38)[:2])
              + f' (n={int(r["inspections_affected"]):,})' for r in part]
    vals = [float(r["pct_of_affected_that_failed"]) for r in part]
    hbar(ax, labels, vals, [RED] * len(vals), overall)
    ax.set_title(title, fontsize=10)
    ax.set_xlabel("% of inspections with this violation that failed")
xmax = max(float(r["pct_of_affected_that_failed"]) for r in rows) * 1.15
for ax in axes:
    ax.set_xlim(0, xmax)
fig.suptitle("Violations most strongly associated with failed inspections "
             "(association, not proof of cause)", fontsize=11)
save(fig, "chart_3_violations_failure_link")

# ---- 4. zip codes with highest / lowest failure rate ----
rows = sorted(read("zip_extremes"), key=lambda r: -float(r["failure_rate_pct"]))
labels = [f'{r["zip"]} (n={int(r["completed"]):,})' for r in rows]
vals = [float(r["failure_rate_pct"]) for r in rows]
cols = [RED if r["group"] == "highest" else BLUE for r in rows]
fig, ax = plt.subplots(figsize=(8, 6.5))
hbar(ax, labels, vals, cols)
ax.set_xlabel("Failure rate (%)  -  zip codes with at least 300 completed inspections")
ax.set_title("Highest (red) and lowest (blue) failure rates by zip code")
save(fig, "chart_4_zip_extremes")

# ---- 5. failure rate by risk level ----
order = {"High": 0, "Medium": 1, "Low": 2, "Unknown": 3}
rows = sorted(read("failure_by_risk"), key=lambda r: order.get(r["risk_level"], 9))
overall = float(rows[0]["overall_failure_pct"])
labels = [f'{r["risk_level"]} (n={int(r["completed"]):,})' for r in rows]
vals = [float(r["failure_rate_pct"]) for r in rows]
fig, ax = plt.subplots(figsize=(8, 3.5))
hbar(ax, labels, vals, [RED if v > overall else BLUE for v in vals], overall)
ax.set_xlabel("Failure rate (%)")
ax.set_title("Failure rate by risk level")
save(fig, "chart_5_failure_by_risk")
