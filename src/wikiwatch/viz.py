"""One visual system for every VandalReach chart (notebook, deck, dashboard).

Palette: the dataviz skill's validated default, first three categorical slots only (they pass the
all-pairs colour-blind checks in light and dark mode; run 2026-12-01). Orange and aqua are under 3:1
contrast on white, so every chart that uses them also gets direct labels or a table view.
Colour follows the entity, never its rank: a strategy keeps its colour in every chart.
"""
from __future__ import annotations

SURFACE, INK, INK_2 = "#ffffff", "#191919", "#666666"
GRID, AXIS, MUTED = "#e7e7e7", "#c2c2c2", "#9c9c9c"
BLUE, ORANGE, AQUA = "#257de0", "#f47230", "#00b894"          # categorical slots 1-3
STATUS = {"good": "#0aac23", "warning": "#fbb315", "critical": "#dc3c3d"}

STRATEGY = {                       # fixed: the proposal is slot 1; hindsight is a gray reference
    "risk x traffic": BLUE,
    "model risk": ORANGE,
    "time order (today)": AQUA,
    "perfect (hindsight)": MUTED,
}
STRATEGY_ORDER = list(STRATEGY)


def mpl_style() -> None:
    """Matplotlib defaults: thin marks, solid hairline grid, recessive axes, system sans."""
    import matplotlib as mpl

    mpl.rcParams.update({
        "figure.facecolor": SURFACE, "axes.facecolor": SURFACE, "savefig.facecolor": SURFACE,
        "font.family": "sans-serif", "font.sans-serif": ["Helvetica Neue", "Arial", "DejaVu Sans"],
        "font.size": 11, "axes.titlesize": 13, "axes.titleweight": "semibold", "axes.titlelocation": "left",
        "axes.labelcolor": INK_2, "axes.edgecolor": AXIS, "axes.linewidth": 0.8,
        "axes.spines.top": False, "axes.spines.right": False,
        "axes.grid": True, "grid.color": GRID, "grid.linewidth": 0.8, "grid.linestyle": "-",
        "axes.axisbelow": True, "xtick.color": INK_2, "ytick.color": INK_2,
        "xtick.major.size": 0, "ytick.major.size": 0, "text.color": INK,
        "lines.linewidth": 2, "lines.solid_capstyle": "round", "lines.solid_joinstyle": "round",
        "legend.frameon": False, "legend.fontsize": 10, "figure.dpi": 110, "savefig.dpi": 200,
        "savefig.bbox": "tight",
    })


def altair_theme() -> dict:
    """Altair config with the same chrome (used by the Streamlit dashboard)."""
    return {"config": {
        "background": SURFACE,
        "font": "system-ui, -apple-system, 'Segoe UI', sans-serif",
        "view": {"stroke": None},
        "axis": {"gridColor": GRID, "gridWidth": 1, "domainColor": AXIS, "tickSize": 0, "labelColor": INK_2,
                 "titleColor": INK_2, "titleFontWeight": "normal", "labelPadding": 6},
        "legend": {"labelColor": INK_2, "titleColor": INK_2, "orient": "top", "symbolStrokeWidth": 2},
        "title": {"anchor": "start", "color": INK, "fontSize": 14, "fontWeight": 600, "subtitleColor": INK_2},
        "line": {"strokeWidth": 2, "strokeCap": "round", "strokeJoin": "round"},
        "bar": {"cornerRadiusEnd": 4, "color": BLUE},
        "range": {"category": [BLUE, ORANGE, AQUA]},
    }}
