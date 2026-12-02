"""Plot monthly GA4 active users for the EO14117 jurisdictions (Figure 2 style).

Two stacked panels share the month axis: the smaller jurisdictions on top and
China alone below, because China's counts (thousands) would flatten the others
(tens to hundreds) on a shared y-scale. Data come from
ga4_metrics.get_monthly_country_active_users, so they use the same Sage-domain
allowlist and activeUsers definition as the rest of the paper's GA4 figures.

The plotted values are also written to a CSV next to the figure (the table view
of the chart).

Example:
    python plot_country_monthly.py creds.json --start-date 2025-01-01 \
        --end-date 2025-12-31 --mark-date 2025-04-14 --out figure2b.png
"""

import argparse
import csv
import datetime
import pathlib

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.lines import Line2D  # noqa: E402
from matplotlib.ticker import FuncFormatter, MaxNLocator  # noqa: E402

from ga4_metrics import PROPERTY_ID, get_monthly_country_active_users  # noqa: E402

# GA4 country names. China gets its own panel; the rest share the top panel.
# Defaults match the GA4 UI screenshot. North Korea (0 every month in 2025) and
# Macao can be added with --top-countries.
FOCUS_COUNTRY = "China"
DEFAULT_TOP_COUNTRIES = ["Hong Kong", "Russia", "Iran", "Cuba", "Venezuela"]

# Categorical slots from the validated reference palette, assigned in fixed
# order: China = slot 1, top-panel countries = slots 2..n. Validated with the
# dataviz skill's validate_palette.js (light mode): all hard checks pass;
# slots 2-5 sit below 3:1 contrast on white, so identity is also carried by
# marker shape + legend, and the CSV is the table view.
PALETTE = ["#257de0", "#f47230", "#00b894", "#f2a600", "#ee7fac", "#008a17",
           "#6a4ce2", "#ec4647"]
MARKERS = ["o", "D", "s", "v", "^", "P", "X", "h"]

SURFACE = "#ffffff"
INK_PRIMARY = "#191919"
INK_SECONDARY = "#666666"
GRID = "#e7e7e7"
AXIS = "#c2c2c2"


def _month_mid(month: str) -> datetime.date:
    """Plot each monthly total at mid-month so a mid-month event marker lands
    between the months before and after it."""
    y, m = (int(p) for p in month.split("-"))
    return datetime.date(y, m, 15)


def _style_axis(ax) -> None:
    ax.set_facecolor(SURFACE)
    for side in ("top", "right", "left"):
        ax.spines[side].set_visible(False)
    ax.spines["bottom"].set_color(AXIS)
    ax.spines["bottom"].set_linewidth(1)
    ax.grid(axis="y", color=GRID, linewidth=0.75, linestyle="-")
    ax.set_axisbelow(True)
    ax.tick_params(colors=INK_SECONDARY, labelsize=9, length=0, pad=6)
    ax.yaxis.set_major_locator(MaxNLocator(
        nbins=4, steps=[1, 2, 2.5, 5, 10], integer=True, min_n_ticks=3))
    ax.yaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{v:,.0f}"))
    # Extend the axis to the first clean tick at or above the data maximum so
    # the top value is bracketed by a labeled gridline.
    data_max = ax.dataLim.ymax
    ticks = ax.yaxis.get_major_locator().tick_values(0, data_max)
    ax.set_ylim(0, next((t for t in ticks if t >= data_max), ticks[-1]))


def _plot_series(ax, x, y, color, marker, label) -> None:
    ax.plot(
        x, y, color=color, linewidth=1.5, solid_joinstyle="round",
        solid_capstyle="round", marker=marker, markersize=6.5,
        markerfacecolor=color, markeredgecolor=SURFACE, markeredgewidth=1.5,
        label=label, zorder=3,
    )


def plot(
    data: dict,
    top_countries: list[str],
    out_path: pathlib.Path,
    mark_date: str | None = None,
    mark_label: str | None = None,
) -> None:
    months = data["months"]
    x = [_month_mid(m) for m in months]
    by_country = {}
    for r in data["rows"]:
        by_country.setdefault(r["country"], {})[r["month"]] = r["active_users"]

    def series(country):
        return [by_country.get(country, {}).get(m, 0) for m in months]

    plt.rcParams["font.family"] = ["Helvetica", "Arial", "DejaVu Sans"]
    fig, (ax_top, ax_focus) = plt.subplots(
        2, 1, figsize=(9, 6.2), sharex=True, facecolor=SURFACE,
        gridspec_kw={"hspace": 0.55},
    )

    for i, country in enumerate(top_countries, start=1):
        _plot_series(ax_top, x, series(country), PALETTE[i], MARKERS[i], country)
    _plot_series(ax_focus, x, series(FOCUS_COUNTRY), PALETTE[0], MARKERS[0],
                 FOCUS_COUNTRY)

    titles = [(ax_top, ", ".join(top_countries)), (ax_focus, FOCUS_COUNTRY)]
    for ax, title in titles:
        _style_axis(ax)
        ax.set_title(title, loc="left", fontsize=11, color=INK_PRIMARY,
                     fontweight="bold", pad=10)
        ax.set_ylabel("Monthly active users", fontsize=9, color=INK_SECONDARY)

    # Legend only where there are >= 2 series; China's panel title names it.
    # Legend keys drawn without the surface ring so the key line reads solid.
    handles = [
        Line2D([], [], color=PALETTE[i], linewidth=1.5, marker=MARKERS[i],
               markersize=6.5, markeredgewidth=0, label=country)
        for i, country in enumerate(top_countries, start=1)
    ]
    legend = ax_top.legend(
        handles=handles,
        loc="upper left", bbox_to_anchor=(0, -0.12), ncol=len(top_countries),
        frameon=False, fontsize=9, handlelength=1.8, columnspacing=1.4,
    )
    for text in legend.get_texts():
        text.set_color(INK_SECONDARY)

    if mark_date:
        d = datetime.date.fromisoformat(mark_date)
        for ax in (ax_top, ax_focus):
            ax.axvline(d, color=INK_SECONDARY, linewidth=1, zorder=2)
        label = mark_label or d.strftime("%b %-d, %Y")
        ax_focus.annotate(
            label, xy=(d, 1), xycoords=("data", "axes fraction"),
            xytext=(6, -2), textcoords="offset points", ha="left", va="top",
            fontsize=9, color=INK_PRIMARY,
        )

    # Month ticks under each point; add the year on the first tick and Januaries.
    ax_focus.set_xticks(x)
    ax_focus.set_xticklabels([
        d.strftime("%b\n%Y") if i == 0 or d.month == 1 else d.strftime("%b")
        for i, d in enumerate(x)
    ])
    ax_top.tick_params(labelbottom=True)
    ax_top.set_xticklabels([d.strftime("%b") for d in x])
    pad = datetime.timedelta(days=12)
    ax_focus.set_xlim(x[0] - pad, x[-1] + pad)

    fig.savefig(out_path, dpi=300, bbox_inches="tight", facecolor=SURFACE)
    plt.close(fig)


def write_csv(data: dict, countries: list[str], csv_path: pathlib.Path) -> None:
    by_cell = {(r["month"], r["country"]): r["active_users"] for r in data["rows"]}
    with open(csv_path, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["month"] + countries)
        for m in data["months"]:
            w.writerow([m] + [by_cell.get((m, c), 0) for c in countries])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("credentials", help="Path to GA4 service account JSON file")
    parser.add_argument("--start-date", default="2025-01-01",
                        help="Inclusive start, YYYY-MM-DD (default 2025-01-01)")
    parser.add_argument("--end-date", default="2025-12-31",
                        help="Inclusive end, YYYY-MM-DD (default 2025-12-31). A "
                             "mid-month end makes the last point a partial month.")
    parser.add_argument("--top-countries", nargs="+", default=DEFAULT_TOP_COUNTRIES,
                        help="GA4 country names for the top panel (max 7)")
    parser.add_argument("--mark-date",
                        help="Draw a vertical reference line at this date, "
                             "e.g. 2025-04-14 for the EO14117 IP block")
    parser.add_argument("--mark-label", help="Label for --mark-date")
    parser.add_argument("--out", default="country_monthly_active_users.png",
                        help="Output image; format from extension (.png/.pdf/.svg)")
    parser.add_argument("--property-id", default=PROPERTY_ID)
    args = parser.parse_args()
    if len(args.top_countries) > len(PALETTE) - 1:
        parser.error(f"at most {len(PALETTE) - 1} --top-countries")

    countries = [FOCUS_COUNTRY] + args.top_countries
    data = get_monthly_country_active_users(
        args.credentials, args.start_date, args.end_date, countries,
        args.property_id,
    )
    out = pathlib.Path(args.out)
    plot(data, args.top_countries, out, args.mark_date, args.mark_label)
    write_csv(data, countries, out.with_suffix(".csv"))
    print(f"wrote {out} and {out.with_suffix('.csv')}")
