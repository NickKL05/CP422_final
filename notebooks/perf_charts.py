"""Charts for Andrew Lin's tasks (streaming, serving, benchmarks, scaling, maps), completed by Nick Kunde-Lenny.

Every chart is a function that takes plain rows (a pandas DataFrame or a list of dicts) and returns a matplotlib
Figure. Notebooks 07, 08 and 09 call them, and tools/make_perf_charts.py renders the cluster results (CSVs in
hadoop/output/benchmark/) to PNG on a laptop. The maps use plotly when it is installed (interactive, with hover),
and fall back to a matplotlib bubble map on the country centroids otherwise.

Style. The palette and mark specs come from the reference instance of the dataviz method, unchanged:
  * categorical slots in fixed order (blue, orange, aqua, ...), and never more than 3 series where all pairs must
    differ (scatter, maps);
  * one axis per panel (two measures get two panels, never a second y-axis);
  * 2 px lines, markers of 8 px or more with a ring in the surface colour, solid hairline grid, recessive axes;
  * text in ink colours, never in a series colour;
  * a legend whenever there are two or more series; status red is used only for an alert.
The notebooks display the table next to each chart, so every value can also be read without colour.

AI citation: Claude Code (Claude Opus 5.5, Anthropic) drafted this module (all chart functions and the style).
Reviewed and tested by Nick Kunde-Lenny.
"""
import math

SURFACE, INK, INK2, MUTED = "#fcfcfb", "#0b0b0b", "#52514e", "#898781"
GRID, AXIS = "#e1e0d9", "#c3c2b7"
SERIES = ["#2a78d6", "#eb6834", "#1baf7a", "#eda100", "#e87ba4", "#008300", "#6250d6", "#e34948"]
CRITICAL = "#d03b3b"                                   # status colour: alerts only, always with a text label
SEQ_BLUE = ["#cde2fb", "#9ec5f4", "#6da7ec", "#3987e5", "#256abf", "#184f95", "#0d366b"]
DIVERGING = [(0.0, "#a3262a"), (0.25, "#e34948"), (0.5, "#f0efec"), (0.75, "#3987e5"), (1.0, "#104281")]
# Every other CAMEO state code is already its ISO 3166-1 alpha-3 code (ANT, the Netherlands Antilles, no longer has one).
CAMEO_TO_ISO3 = {"ROM": "ROU", "TMP": "TLS", "MTN": "MNE", "IMY": "IMN"}


def _figure(nrows=1, ncols=1, w=8.0, h=3.6, **kw):
    """A Figure that pyplot does not manage: a notebook shows it once, where display(fig) is called (a pyplot figure
    would also be drawn again at the end of the cell), and nothing is kept in memory after it is saved."""
    import matplotlib
    from matplotlib.figure import Figure
    matplotlib.rcParams.update({"font.size": 10, "axes.titlesize": 11, "axes.titleweight": "bold",
                                "font.family": "sans-serif"})
    fig = Figure(figsize=(w, h), facecolor=SURFACE)
    axes = fig.subplots(nrows, ncols, squeeze=False, **kw)
    for ax in axes.flat:
        _style(ax)
    return fig, axes


def _style(ax, grid_axis="y"):
    ax.set_facecolor(SURFACE)
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    for side in ("left", "bottom"):
        ax.spines[side].set_color(AXIS)
        ax.spines[side].set_linewidth(0.8)
    ax.tick_params(colors=MUTED, labelcolor=INK2, length=3, width=0.8)
    ax.xaxis.label.set_color(INK2)
    ax.yaxis.label.set_color(INK2)
    ax.title.set_color(INK)
    if grid_axis:
        ax.grid(axis=grid_axis, color=GRID, linewidth=0.8, linestyle="-")
    ax.set_axisbelow(True)


def _legend(ax, **kw):
    leg = ax.legend(frameon=False, fontsize=9, **kw)
    for t in leg.get_texts():
        t.set_color(INK2)
    return leg


def _line(ax, x, y, color, label=None, markers=True):
    ax.plot(x, y, color=color, linewidth=2, solid_capstyle="round", solid_joinstyle="round", label=label,
            marker="o" if markers else None, markersize=8, markeredgecolor=SURFACE, markeredgewidth=2, zorder=3)


def _thousands(ax, axis="y"):
    from matplotlib.ticker import FuncFormatter
    fmt = FuncFormatter(lambda v, _: f"{v / 1e6:.1f}M" if abs(v) >= 1e6 else
                        (f"{v / 1e3:.0f}K" if abs(v) >= 1e4 else f"{v:,.0f}"))
    (ax.yaxis if axis == "y" else ax.xaxis).set_major_formatter(fmt)


def _rows(data):
    """Accept a pandas DataFrame or a list of dicts."""
    return data.to_dict("records") if hasattr(data, "to_dict") else list(data)


def save(fig, path, dpi=160):
    import os
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    fig.savefig(path, dpi=dpi, facecolor=SURFACE, bbox_inches="tight")
    return path


# --- streaming (notebook 07) ------------------------------------------------------------------------------------
def stream_batches_chart(batches, backlog_batches=0):
    """Rows in and seconds per micro-batch, as two panels sharing the batch axis. Backlog and live batches have
    their own colours."""
    rows = sorted(_rows(batches), key=lambda r: r["batch_id"])
    fig, axes = _figure(2, 1, w=8.5, h=5.0, sharex=True)
    ids = [r["batch_id"] for r in rows]
    colors = [SERIES[0] if i < backlog_batches else SERIES[1] for i in range(len(rows))]
    for ax, key, title in ((axes[0, 0], "input_rows", "GDELT rows per micro-batch"),
                           (axes[1, 0], "seconds", "Processing seconds per micro-batch")):
        ax.bar(ids, [float(r[key]) for r in rows], width=0.6, color=colors, edgecolor=SURFACE, linewidth=2)
        ax.set_title(title, loc="left")
        _thousands(ax)
    axes[1, 0].set_xlabel("micro-batch id")
    from matplotlib.patches import Patch
    handles = [Patch(color=SERIES[0], label="backlog (one day per batch)")] if backlog_batches else []
    handles.append(Patch(color=SERIES[1], label="live tick (2 hours per batch)"))
    _legend(axes[0, 0], handles=handles, loc="upper right")
    fig.tight_layout()
    return fig


def alert_curves_chart(index_rows, alerts, top=3, baseline_days=7):
    """Daily tone of the dyads with the strongest alerts (lowest z), one small multiple each: the tone line, the
    baseline mean over the alert's baseline window, and the alert day marked in status red."""
    import datetime as dt
    idx, al = _rows(index_rows), sorted(_rows(alerts), key=lambda r: r["z_score"])[:top]
    if not al:
        return None
    fig, axes = _figure(1, len(al), w=3.4 * len(al), h=3.3, sharey=True)
    for ax, a in zip(axes.flat, al):
        pts = sorted((r["event_date"], float(r["tone_wmean_day"])) for r in idx if r["dyad"] == a["dyad"])
        _line(ax, [p[0] for p in pts], [p[1] for p in pts], SERIES[0], label="daily tone")
        day = a["event_date"]
        lo = day - dt.timedelta(days=baseline_days)
        base_x = [p[0] for p in pts if lo <= p[0] < day]
        if base_x:
            ax.plot([min(base_x), max(base_x)], [a["base_tone"]] * 2, color=MUTED, linewidth=1.5,
                    solid_capstyle="round", label="baseline mean")
        ax.plot([day], [a["tone_day"]], marker="o", markersize=11, color=CRITICAL, markeredgecolor=SURFACE,
                markeredgewidth=2, linestyle="none", zorder=4, label="alert")
        # Left of the alert point, at its height: the drop comes in from above, so this space is free.
        ax.annotate(f"alert {a['tone_change']:+.1f}\n(z {a['z_score']:.1f})", (day, a["tone_day"]),
                    xytext=(-12, 0), textcoords="offset points", ha="right", va="center", color=INK, fontsize=9)
        ax.set_title(a["dyad"].replace("_", " – "), loc="left")
        ax.margins(y=0.12)
        import matplotlib.dates as mdates
        ax.xaxis.set_major_locator(mdates.AutoDateLocator(minticks=3, maxticks=6))
        ax.xaxis.set_major_formatter(mdates.DateFormatter("%b %d"))
        ax.tick_params(axis="x", rotation=45)
        for lab in ax.get_xticklabels():
            lab.set_ha("right")
    axes[0, 0].set_ylabel("mentions-weighted tone")
    _legend(axes[0, 0], loc="lower left")
    fig.tight_layout()
    return fig


# --- Databricks benchmarks (notebook 08) ------------------------------------------------------------------------
def size_chart(summary, workload="dyad_day"):
    """Median seconds against input rows for each file format (log2 x-axis), with the end of each line labelled."""
    rows = [r for r in _rows(summary) if r["experiment"] == "size" and r["workload"] == workload]
    fig, axes = _figure(1, 2, w=10, h=3.9)
    for i, fmt in enumerate(sorted({r["format"] for r in rows})):
        pts = sorted((float(r["input_rows"]), float(r["median_seconds"])) for r in rows if r["format"] == fmt)
        x, y = [p[0] for p in pts], [p[1] for p in pts]
        _line(axes[0, 0], x, y, SERIES[i], label=fmt)
        axes[0, 0].annotate(f"{fmt} {y[-1]:.1f}s", (x[-1], y[-1]), xytext=(6, 0), textcoords="offset points",
                            va="center", color=INK2, fontsize=9)
        _line(axes[0, 1], x, [a / b / 1e6 for a, b in zip(x, y)], SERIES[i], label=fmt)
    # One tick per measured size: "4 days" over the row count, so the x-axis reads in both units.
    ticks = sorted({(float(r["input_rows"]), int(float(r["days"]))) for r in rows})
    labels = [f"{d} day{'s' if d != 1 else ''}\n{v / 1e6:.2f}M" if v >= 1e6 else
              f"{d} day{'s' if d != 1 else ''}\n{v / 1e3:.0f}K" for v, d in ticks]
    for ax in axes.flat:
        ax.set_xscale("log", base=2)
        ax.set_xticks([v for v, _ in ticks])
        ax.set_xticklabels(labels, fontsize=8.5)
        ax.minorticks_off()
        ax.set_xlabel("input size: days of October and rows (log scale)")
    axes[0, 0].set_title("Runtime vs data size", loc="left")
    axes[0, 0].set_ylabel("median seconds")
    axes[0, 1].set_title("Throughput", loc="left")
    axes[0, 1].set_ylabel("million input rows per second")
    _legend(axes[0, 1], loc="best")
    fig.tight_layout()
    return fig


def format_chart(summary, storage):
    """CSV vs Parquet at the largest size: median seconds per workload (grouped bars), and bytes on disk."""
    rows = [r for r in _rows(summary) if r["experiment"] == "size"]
    top = max(float(r["input_rows"]) for r in rows)
    rows = [r for r in rows if float(r["input_rows"]) == top]
    workloads = sorted({r["workload"] for r in rows})
    fmts = sorted({r["format"] for r in rows})
    fig, axes = _figure(1, 2, w=10, h=3.6, gridspec_kw={"width_ratios": [2, 1]})
    ax = axes[0, 0]
    width = 0.32
    for i, fmt in enumerate(fmts):
        xs = [k + (i - (len(fmts) - 1) / 2) * (width + 0.04) for k in range(len(workloads))]
        ys = [next((float(r["median_seconds"]) for r in rows if r["workload"] == w and r["format"] == fmt), 0)
              for w in workloads]
        ax.bar(xs, ys, width=width, color=SERIES[i], label=fmt, edgecolor=SURFACE, linewidth=2)
        for x, y in zip(xs, ys):
            ax.annotate(f"{y:.1f}s", (x, y), xytext=(0, 3), textcoords="offset points", ha="center",
                        color=INK2, fontsize=9)
    ax.set_xticks(range(len(workloads)))
    ax.set_xticklabels(workloads)
    ax.set_title(f"CSV vs Parquet, {top / 1e6:.1f}M rows", loc="left")
    ax.set_ylabel("median seconds")
    _legend(ax, loc="upper left")
    ax2 = axes[0, 1]
    st = {r["format"]: float(r["bytes"]) / 1e6 for r in _rows(storage)}
    ax2.bar(range(len(fmts)), [st.get(f, 0) for f in fmts], width=0.5, color=SERIES[:len(fmts)],
            edgecolor=SURFACE, linewidth=2)
    for i, f in enumerate(fmts):
        ax2.annotate(f"{st.get(f, 0):,.0f} MB", (i, st.get(f, 0)), xytext=(0, 3), textcoords="offset points",
                     ha="center", color=INK2, fontsize=9)
    ax2.set_xticks(range(len(fmts)))
    ax2.set_xticklabels(fmts)
    ax2.set_title("Bytes on disk", loc="left")
    ax2.set_ylabel("MB")
    fig.tight_layout()
    return fig


def partitions_chart(summary):
    """Median seconds against the number of shuffle partitions (log2 x-axis), with the fastest point labelled."""
    rows = sorted((int(r["partitions"]), float(r["median_seconds"])) for r in _rows(summary)
                  if r["experiment"] == "partitions")
    fig, axes = _figure(1, 1, w=6.5, h=3.6)
    ax = axes[0, 0]
    _line(ax, [p[0] for p in rows], [p[1] for p in rows], SERIES[0])
    best = min(rows, key=lambda p: p[1])
    ax.margins(y=0.25)
    # Under the fastest point: it is the lowest point, so the space below it is free.
    ax.annotate(f"fastest: {best[0]} partitions, {best[1]:.1f}s", best, xytext=(0, -12),
                textcoords="offset points", ha="center", va="top", color=INK, fontsize=9)
    ax.set_xscale("log", base=2)
    ax.set_xticks([p[0] for p in rows])
    ax.set_xticklabels([str(p[0]) for p in rows])
    ax.set_xlabel("shuffle partitions (event_id exchange)")
    ax.set_ylabel("median seconds")
    ax.set_title("Runtime vs shuffle partitions", loc="left")
    fig.tight_layout()
    return fig


# --- local cluster results (notebook 08 and tools/make_perf_charts.py) --------------------------------------------
def scaling_chart(rows, fits):
    """Left: strong-scaling speedup, measured, with the fitted Amdahl curve and ideal linear speedup. Right: parallel
    efficiency for strong and weak scaling, with 1.0 = perfect."""
    rows = _rows(rows)
    strong = sorted((int(r["total_cores"]), float(r["speedup"])) for r in rows if r["mode"] == "strong")
    fig, axes = _figure(1, 2, w=10, h=3.9)
    ax = axes[0, 0]
    ns = [p[0] for p in strong]
    ax.plot([1, max(ns)], [1, max(ns)], color=MUTED, linewidth=1, label="ideal (linear)")
    f = fits.get("strong")
    if f is not None:
        grid = [1 + i * (max(ns) - 1) / 60 for i in range(61)]
        ax.plot(grid, [1 / (f + (1 - f) / n) for n in grid], color=SERIES[1], linewidth=2,
                label=f"Amdahl fit, f = {f:.3f}")
    _line(ax, ns, [p[1] for p in strong], SERIES[0], label="measured (strong)")
    ax.annotate(f"{strong[-1][1]:.2f}x", strong[-1], xytext=(6, -2), textcoords="offset points", color=INK2,
                fontsize=9, va="center")
    ax.set_title("Strong scaling: speedup", loc="left")
    ax.set_xlabel("executor cores")
    ax.set_ylabel("speedup vs 1 core")
    ax.set_xticks(ns)
    _legend(ax, loc="upper left")
    ax2 = axes[0, 1]
    ax2.axhline(1.0, color=MUTED, linewidth=1)
    top = 1.0
    for i, (mode, label) in enumerate((("strong", "strong (fixed input)"), ("weak", "weak (3 files per core)"))):
        pts = sorted((int(r["total_cores"]), float(r["efficiency"])) for r in rows if r["mode"] == mode)
        if pts:
            # Weak takes the third slot: orange already means the Amdahl fit in the left panel of this figure.
            _line(ax2, [p[0] for p in pts], [p[1] for p in pts], SERIES[0] if i == 0 else SERIES[2], label=label)
            top = max(top, max(p[1] for p in pts))
    ax2.set_ylim(0, max(1.15, top * 1.1))
    ax2.set_xticks(ns)
    ax2.set_title("Parallel efficiency", loc="left")
    ax2.set_xlabel("executor cores")
    ax2.set_ylabel("efficiency (1.0 = perfect)")
    _legend(ax2, loc="lower left")
    fig.tight_layout()
    return fig


def lookup_latency_chart(rows):
    """Lookup latency per operation: the dot is the median and the bar runs from p50 to p99, on a log scale, so
    HBase's sub-millisecond gets and Spark's ~100 ms queries fit in one chart. Engines have their own colours."""
    rows = _rows(rows)
    order = sorted(rows, key=lambda r: (r["engine"] != "hbase_thrift", float(r["p50_ms"])))
    fig, axes = _figure(1, 1, w=8.5, h=0.42 * len(order) + 1.4)
    ax = axes[0, 0]
    _style(ax, grid_axis="x")
    engines = sorted({r["engine"] for r in rows}, key=lambda e: e != "hbase_thrift")
    color = {e: SERIES[i] for i, e in enumerate(engines)}
    for y, r in enumerate(reversed(order)):
        p50, p99 = float(r["p50_ms"]), float(r["p99_ms"])
        ax.plot([p50, p99], [y, y], color=color[r["engine"]], linewidth=2, solid_capstyle="round")
        ax.plot([p50], [y], marker="o", markersize=8, color=color[r["engine"]], markeredgecolor=SURFACE,
                markeredgewidth=2, zorder=3)
        ax.annotate(f"{p50:.2f} ms" if p50 < 10 else f"{p50:.0f} ms", (p99, y), xytext=(6, 0),
                    textcoords="offset points", va="center", color=INK2, fontsize=8.5)
    def rows_label(r):
        n = int(float(r["rows_per_op_median"] or 0))
        return f"{r['op']} ({n} row{'s' if n != 1 else ''})"

    ax.set_yticks(range(len(order)))
    ax.set_yticklabels([rows_label(r) for r in reversed(order)])
    ax.set_xscale("log")
    ax.set_xlim(right=max(float(r["p99_ms"]) for r in rows) * 5)     # room for the value labels
    ax.set_xlabel("milliseconds per call (log scale): dot = p50, bar to p99")
    ax.set_title("Dyad tone lookups: HBase (Thrift) vs Spark on Parquet", loc="left")
    from matplotlib.lines import Line2D
    _legend(ax, handles=[Line2D([], [], color=color[e], marker="o", linewidth=2, markersize=8,
                                markeredgecolor=SURFACE, label={"hbase_thrift": "HBase via Thrift",
                                                                "spark_parquet": "Spark on Parquet"}.get(e, e))
                         for e in engines], loc="upper right")
    fig.tight_layout()
    return fig


def mr_vs_spark_chart(rows):
    """Member 2's MR-vs-Spark benchmark: every run as a dot and the median as a bar, per engine."""
    rows = _rows(rows)
    engines = ["mapreduce", "spark"]
    fig, axes = _figure(1, 1, w=6.5, h=2.8)
    ax = axes[0, 0]
    _style(ax, grid_axis="x")
    for y, e in enumerate(engines):
        secs = sorted(float(r["wall_seconds"]) for r in rows if r["engine"] == e)
        if not secs:
            continue
        med = secs[len(secs) // 2] if len(secs) % 2 else (secs[len(secs) // 2 - 1] + secs[len(secs) // 2]) / 2
        ax.barh([y], [med], height=0.45, color=SERIES[0] if e == "mapreduce" else SERIES[1])
        ax.plot(secs, [y] * len(secs), marker="o", linestyle="none", markersize=8, color=INK2,
                markeredgecolor=SURFACE, markeredgewidth=2, zorder=3)
        ax.annotate(f"median {med:.1f}s", (med, y), xytext=(6, 10), textcoords="offset points", color=INK2,
                    fontsize=9)
    ax.set_yticks(range(len(engines)))
    ax.set_yticklabels(["MapReduce", "Spark on YARN"])
    ax.set_xlabel("wall seconds per run (dots = runs)")
    ax.set_title("Events per country per day, same cluster and input", loc="left")
    fig.tight_layout()
    return fig


# --- maps (notebook 09) -----------------------------------------------------------------------------------------
def iso3(code):
    return CAMEO_TO_ISO3.get(code, code)


def choropleth(rows, value, title, diverging_mid=None, hover=("events", "tone", "conflict_share")):
    """Interactive world map (plotly), coloured by `value` for each country (ISO-3 codes, from CAMEO).

    With diverging_mid, the scale is red (below) -> gray -> blue (above), centred on that value; otherwise it is
    one-hue sequential blue. Returns None if plotly is not installed; the caller then uses centroid_map()."""
    try:
        import plotly.express as px
    except ImportError:
        return None
    import pandas as pd
    df = pd.DataFrame(_rows(rows))
    df["iso3"] = df["country"].map(iso3)
    kw = dict(color_continuous_scale=[c for _, c in DIVERGING], color_continuous_midpoint=diverging_mid) \
        if diverging_mid is not None else dict(color_continuous_scale=SEQ_BLUE)
    fig = px.choropleth(df, locations="iso3", locationmode="ISO-3", color=value, hover_name="name",
                        hover_data={c: (":,.0f" if c == "events" else ":.3f") for c in hover if c in df},
                        **kw)
    fig.update_geos(showcountries=True, countrycolor=AXIS, showcoastlines=False, showframe=False,
                    landcolor="#f0efec", projection_type="natural earth", bgcolor=SURFACE)
    fig.update_layout(title=dict(text=title, x=0.01, font=dict(color=INK, size=15)), paper_bgcolor=SURFACE,
                      margin=dict(l=0, r=0, t=40, b=0), font=dict(color=INK2),
                      coloraxis_colorbar=dict(title=value, thickness=12))
    return fig


def centroid_map(rows, centroids, value, title, diverging_mid=None):
    """Matplotlib fallback: one bubble per country at its centroid (hadoop/lookups/country_centroids.tsv), sized by
    events and coloured by `value` (same scales as choropleth). There are no coastlines, so the busiest countries are
    labelled: up to 12, skipping any label that would land on top of one already placed."""
    from matplotlib.colors import LinearSegmentedColormap, TwoSlopeNorm, Normalize
    rows = [r for r in _rows(rows) if r["country"] in centroids]
    fig, axes = _figure(1, 1, w=10, h=5.2)
    ax = axes[0, 0]
    _style(ax, grid_axis="both")
    vals = [float(r[value]) for r in rows]
    if diverging_mid is not None:
        cmap = LinearSegmentedColormap.from_list("div", DIVERGING)
        norm = TwoSlopeNorm(vcenter=diverging_mid, vmin=min(min(vals), diverging_mid - 1e-9),
                            vmax=max(max(vals), diverging_mid + 1e-9))
    else:
        cmap = LinearSegmentedColormap.from_list("seq", SEQ_BLUE)
        norm = Normalize(min(vals), max(vals))
    big = max(float(r["events"]) for r in rows)
    sc = ax.scatter([centroids[r["country"]][1] for r in rows], [centroids[r["country"]][0] for r in rows],
                    s=[20 + 600 * math.sqrt(float(r["events"]) / big) for r in rows], c=vals, cmap=cmap, norm=norm,
                    edgecolors=SURFACE, linewidths=1.5, zorder=3)
    placed = []
    for r in sorted(rows, key=lambda r: -float(r["events"])):
        lat, lon = centroids[r["country"]]
        # A label is about 25 degrees wide and 6 high at this size; skip it if it would overlap a placed one.
        if len(placed) == 12 or any(abs(lon - x) < 25 and abs(lat - y) < 6 for x, y in placed):
            continue
        placed.append((lon, lat))
        ax.annotate(r["name"], (lon, lat), xytext=(0, 9), textcoords="offset points", ha="center",
                    color=INK, fontsize=8)
    ax.set_xlim(-180, 180)
    ax.set_ylim(-60, 80)
    ax.set_xlabel("longitude   (bubble area = events)")
    ax.set_ylabel("latitude")
    ax.set_title(title, loc="left")
    cb = fig.colorbar(sc, ax=ax, fraction=0.03, pad=0.01)
    cb.set_label(value, color=INK2)
    cb.outline.set_visible(False)
    fig.tight_layout()
    return fig
