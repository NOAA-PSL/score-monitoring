"""Figure conventions of the SCORE monitoring figures, maps and movies.

Ported from figures.py of amschne/coupled_reanalysis_saf_s2s (branch
setup/project-foundation). The style sheets in style_lib/ are exported from
that project's share/mplstyle with its bin/export_mplstyle; change them there
and export them again instead of editing the copies. This module is the same in
NOAA-PSL/score-plotting (src/score_plotting/core_scripts/figure_style.py) and
NOAA-PSL/score-monitoring (scripts/figure_style.py); keep the two identical.

Priority: AMS and AGU journal requirements first, then University of Colorado
Boulder branding, then CIRES branding.

* Figures are drawn at a journal width (WIDTHS) with the style sheets
  (use_style, subplots): 8 pt text, 7 pt legends, lines at least 0.25 pt.
  Multi-panel monitoring figures use the AMS full-page width and grow downward.
* Series take the style's six line colors, each with its own dash pattern
  (line_style). CU Gold fails contrast on white, so it only fills there.
* Colormaps are colorCET (Kovesi 2015) whose lightness follows the data:
  sequential (CET_L20) or diverging (CET_CBD1) about zero, with clipped data
  marked on the colorbar (colorbar, check_colors).
* Polar maps use NSIDC's EASE-Grid 2.0 North or South (EPSG:6931, 6932):
  Lambert azimuthal equal-area on WGS 84, centered on the pole. Other maps of
  gridded data use equal-area projections; ocean maps of observation
  locations (scatter) use Mercator, which keeps coastline shapes and shows the
  polar seas; maps that keep an established projection (the production movie
  maps of fv3gfs_sfc_mapper) say so with keep_projection. Every map has ETOPO
  2022 elevation contours (or, until ETOPO 2022 is available, a labeled,
  preliminary Natural Earth background), labeled latitude-longitude gridlines
  and a scale bar.
* Movies and --dark_theme figures use the dark theme (DARK_THEME,
  DARK_LINE_COLORS).
* save_figure checks a figure, then writes a 600 ppi PNG, a vector PDF with
  embedded fonts and the caption (.txt) side by side. Operational monitoring
  figures keep their titles (allow_title=True); publication figures put them in
  the caption.
"""

import os
import re
import textwrap
from dataclasses import dataclass
from pathlib import Path

import colorcet  # also registers the cet_ colormaps with matplotlib
import matplotlib as mpl
import matplotlib.colors as mcolors
import matplotlib.pyplot as plt
import matplotlib.text as mtext
import numpy as np
from cycler import cycler

_HERE = Path(__file__).resolve().parent
STYLE_DIR = next(
    (
        directory
        for directory in (
            _HERE.parent / "style_lib",
            _HERE / "style_lib",
            _HERE.parent / "share" / "mplstyle",
        )
        if (directory / "ams_agu_cu_cires.mplstyle").is_file()
    ),
    _HERE.parent / "style_lib",
)
STYLE = STYLE_DIR / "ams_agu_cu_cires.mplstyle"

# Widths at final printed size (inches), as in the width styles
# (style_lib/<journal>_<width>.mplstyle). AMS: 19, 27, 33 and 39 picas
# (1 pica = 1/6 in). AGU (Wiley): 80 to 180 mm.
WIDTHS = {
    "ams": {"single": 19 / 6, "intermediate": 27 / 6, "double": 33 / 6, "full": 39 / 6},
    "agu": {"single": 80 / 25.4, "full": 180 / 25.4},
}
CAPTION_LABEL = {"ams": "FIG. {}.", "agu": "Figure {}."}
MIN_LINEWIDTH = 0.25  # pt (AMS)
LINE_WIDTH = 1.0  # pt, the style's lines.linewidth: data lines

# Brand colors. CU Gold fails contrast on white, so use it only for fills there.
CU = {
    "gold": "#CFB87C",
    "black": "#000000",
    "dark_gray": "#565A5C",
    "light_gray": "#A2A4A3",
    "accessible_gold": "#8D7334",
    "sky_blue": "#0970AE",
    "dark_blue": "#0B3858",
    "light_gold": "#F3F0E9",
    "light_blue": "#EEF5F7",
}
CIRES = {"turquoise": "#3399CC", "green": "#336666", "dark_blue": "#333666"}
# Line colors and dash patterns, in the order of the style file's cycle: mostly
# CU Boulder colors, chosen to stay distinct with color-vision deficiencies.
LINE_COLORS = ["#000000", "#0970AE", "#8D7334", "#565A5C", "#0B3858", "#CC79A7"]
DASHES = ["-", "--", "-.", ":", (0, (5, 1)), (0, (3, 1, 1, 1, 1, 1))]

# Dark theme for movies and --dark_theme figures, easy on the eyes at night.
BACKGROUND, TEXT, MUTED = "#111418", "#D0D3D6", "#8A9096"
LAND, COAST = "#22272E", "#7A828A"
# Line colors on BACKGROUND: light gray, CU Gold (ample contrast on dark
# backgrounds) and four colors of colorCET's glasbey_light set. Any two, and
# each and the background, differ by CIE76 dE >= 20 with every color-vision
# deficiency, and each has at least 3:1 contrast on BACKGROUND.
DARK_LINE_COLORS = ["#E6E6E6", "#05ACC6", "#CFB87C", "#97FF00", "#B500FF", "#D60000"]
DARK_THEME = {
    "figure.facecolor": BACKGROUND,
    "figure.edgecolor": BACKGROUND,
    "axes.facecolor": BACKGROUND,
    "savefig.facecolor": BACKGROUND,
    "savefig.edgecolor": BACKGROUND,
    "text.color": TEXT,
    "axes.labelcolor": TEXT,
    "axes.edgecolor": TEXT,
    "xtick.color": TEXT,
    "ytick.color": TEXT,
    "grid.color": "#3A3F45",
    "patch.edgecolor": TEXT,
    "hatch.color": MUTED,
    "axes.prop_cycle": cycler(color=DARK_LINE_COLORS) + cycler(linestyle=DASHES),
}

# colorCET colour maps (Kovesi 2015): perceptually uniform, chosen to stay
# readable with color-vision deficiencies. Names in colorcet.cm; matplotlib
# registers them as "cet_<name>". Sequential: Gouldian (CET-L20). Diverging:
# blue-white-yellow for protanopia and deuteranopia (CET-CBD1).
SEQUENTIAL = "CET_L20"
DIVERGING = "CET_CBD1"


def use_style(width="full", journal="ams", dark=False):
    """Apply the publication style, a journal width style and, if ``dark``, the dark theme.

    Matplotlib's defaults are restored first, so that no setting of an earlier
    style (e.g. the dark theme) carries over.
    """
    mpl.rcdefaults()
    styles = [str(STYLE), str(STYLE_DIR / f"{journal}_{width}.mplstyle")]
    plt.style.use([*styles, DARK_THEME] if dark else styles)


def subplots(nrows=1, ncols=1, height=None, row_height=None, width="full", journal="ams",
             dark=False, **kwargs):
    """``plt.subplots`` at a journal width (``WIDTHS``) with the style applied.

    The height is ``height`` inches, else ``row_height`` inches per row, else
    three quarters of the width.
    """
    use_style(width, journal, dark)
    w = WIDTHS[journal][width]
    h = height or (row_height * nrows if row_height else 0.75 * w)
    return plt.subplots(nrows, ncols, figsize=(w, h), **kwargs)


def new_figure(width="single", height=None, journal="ams", dark=False):
    """A figure at a journal width (``WIDTHS``) with the style applied."""
    use_style(width, journal, dark)
    w = WIDTHS[journal][width]
    return plt.figure(figsize=(w, height or 0.75 * w))


def line_style(index, dark=False):
    """Color and dash pattern of series ``index``.

    Series 0 to 5 take the style's six color and dash pairs; later series reuse
    the colors with the following dash patterns, so 36 series stay distinct.
    """
    index = int(index)
    colors = DARK_LINE_COLORS if dark else LINE_COLORS
    return {"color": colors[index % 6], "ls": DASHES[(index + index // 6) % 6]}


_UNIT_NAMES = {"percent of qsaturation guess": "%", "degC": "°C", "deg_C": "°C", "DegC": "°C"}
_POWER = re.compile(r"^(.*?[^\d^-])\^?(-?\d+)$")  # 'm^2' or 'm2' -> ('m', '2')


def units(text):
    """A unit as typeset in journals, with negative exponents: 'W/m^2' -> 'W m$^{-2}$'."""
    text = str(text).strip()
    if text in _UNIT_NAMES:
        return _UNIT_NAMES[text]
    if "/" not in text and "^" not in text:
        return text
    numerator, *denominators = text.split("/")
    terms = []
    for sign, part in [(1, numerator), *((-1, d) for d in denominators)]:
        for term in part.split():
            match = _POWER.match(term)
            base, power = (match.group(1), int(match.group(2))) if match else (term, 1)
            power *= sign
            if base == "1" and power == 1:
                continue
            terms.append(base if power == 1 else f"{base}$^{{{power}}}$")
    return " ".join(terms)


def wrap(text, width, fontsize=None):
    """``text`` broken into lines that fit ``width`` inches at ``fontsize`` points."""
    size = fontsize or plt.rcParams["font.size"]
    characters = max(8, int(width * 72 / (0.55 * size)))  # about 0.55 em per character
    return "\n".join(textwrap.fill(line, characters) for line in str(text).split("\n"))


def running_mean_text(days, cycle_hours, min_periods):
    """Caption sentence for the centered running means of the monitoring time series."""
    cycles = round(days * 24 / cycle_hours)
    need = "all" if min_periods >= cycles else f"at least {min_periods} of the"
    return (
        f"Thick lines are centered {days:g}-day running means of the {cycle_hours:g}-hourly "
        f"values, drawn where {need} {cycles} cycles of the window have data; thin lines are "
        "the values of each cycle."
    )


def colormap(name):
    """A colorCET colormap by name, e.g. SEQUENTIAL or DIVERGING."""
    return colorcet.cm[name]


_COLORCET_NAMES = {*colorcet.cm, *(cmap.name for cmap in colorcet.cm.values())}
# colorcet aliases that also name different matplotlib maps (e.g. "coolwarm").
_AMBIGUOUS_NAMES = {name for name in mpl.colormaps if not name.startswith("cet_")}


def is_colorcet(cmap):
    """Whether ``cmap`` is a colorCET colormap or is named after one.

    Accepts the colorcet names ("CET_L20", "linear_kbgoy_20_95_c57"), the
    matplotlib names ("cet_CET_L20") and maps derived from them, such as
    sampled categories named "cet_CET_CBTL2_categories".
    """
    name = cmap.name.removeprefix("cet_")
    known = _COLORCET_NAMES if cmap.name.startswith("cet_") else _COLORCET_NAMES - _AMBIGUOUS_NAMES
    return any(name == other or name.startswith(other + "_") for other in known)


def colormap_kind(cmap, tolerance=0.1, min_range=20.0):
    """Classify ``cmap`` by its lightness (CIELAB L*) so that lightness shows the data.

    "sequential": L* rises or falls monotonically (within ``tolerance``) over
    at least ``min_range``. "diverging": L* changes monotonically from both
    ends, which match within 3 L*, to one extremum at the center. Raises
    ValueError otherwise, as for rainbow and isoluminant maps.
    """
    lstar = lightness(cmap(np.arange(cmap.N)))
    steps = np.diff(lstar)
    if np.ptp(lstar) >= min_range and ((steps > -tolerance).all() or (steps < tolerance).all()):
        return "sequential"
    for peak, sign in ((lstar.argmax(), 1), (lstar.argmin(), -1)):
        if (
            abs(peak / (cmap.N - 1) - 0.5) <= 0.05
            and (sign * steps[:peak] > -tolerance).all()
            and (sign * steps[peak:] < tolerance).all()
            and abs(lstar[0] - lstar[-1]) <= 3
            and sign * (lstar[peak] - lstar[0]) >= min_range
        ):
            return "diverging"
    raise ValueError(
        f"colormap {cmap.name}: lightness (CIELAB L* {lstar.min():.0f}–{lstar.max():.0f}) "
        "neither changes monotonically (sequential) nor peaks once at the center "
        "(diverging), so it misrepresents the data"
    )


def colorbar_extend(values, vmin, vmax):
    """The colorbar ``extend`` that marks data outside [vmin, vmax] as clipped."""
    values = np.ma.filled(np.ma.asarray(values, dtype=float), np.nan)
    values = values[np.isfinite(values)]
    low = bool(values.size) and values.min() < vmin
    high = bool(values.size) and values.max() > vmax
    return {(False, False): "neither", (True, False): "min", (False, True): "max"}.get(
        (low, high), "both"
    )


def colorbar(mappable, values=None, **kwargs):
    """A colorbar of ``mappable`` whose arrows mark data outside its color limits.

    ``values`` (default: the mappable's data) decide the arrows unless
    ``extend`` is given; other keyword arguments go to ``Figure.colorbar``.
    """
    mappable.autoscale_None()
    norm = mappable.norm
    data = mappable.get_array() if values is None else values
    kwargs.setdefault("extend", colorbar_extend(data, norm.vmin, norm.vmax))
    figure = mappable.axes.figure if getattr(mappable, "axes", None) else plt.gcf()
    return figure.colorbar(mappable, **kwargs)


def signed(value, fmt):
    """Format a number with a true minus sign (U+2212), as typeset in journals."""
    return format(value, fmt).replace("-", "−")


def panel_letters(count):
    """Panel letters a, b, ..., z, aa, ab, ... for ``count`` panels."""
    letters = []
    for index in range(count):
        letter = ""
        while index >= 0:
            letter = "abcdefghijklmnopqrstuvwxyz"[index % 26] + letter
            index = index // 26 - 1
        letters.append(letter)
    return letters


def label_panels(axes, inside=False):
    """Label panels (a), (b), ... in reading order.

    Labels go above the upper-left corner of each panel, or just ``inside`` it
    on a box in the panel color for panels that have titles.
    """
    axes = list(np.ravel(axes))
    for ax, letter in zip(axes, panel_letters(len(axes))):
        if inside:
            ax.annotate(
                f"({letter})",
                xy=(0, 1),
                xycoords="axes fraction",
                xytext=(2, -2),
                textcoords="offset points",
                ha="left",
                va="top",
                bbox={"boxstyle": "square,pad=0.1", "facecolor": ax.get_facecolor(),
                      "edgecolor": "none"},
                zorder=6,
            )
        else:
            ax.annotate(
                f"({letter})",
                xy=(0, 1),
                xycoords="axes fraction",
                xytext=(0, 3),
                textcoords="offset points",
                ha="left",
                va="bottom",
            )


@dataclass
class Caption:
    """A figure caption. ``projection`` is filled in automatically for maps."""

    summary: str
    details: str = ""
    statistics: str = ""
    data: str = ""
    projection: str = ""
    background: str = ""

    def body(self):
        parts = (
            self.summary,
            self.details,
            self.projection,
            self.background,
            self.statistics,
            self.data,
        )
        return " ".join(part.strip() for part in parts if part and part.strip())


def check_colors(ax):
    """Fail unless every colormapped artist on ``ax`` shows its data truthfully.

    Each needs a colorCET colormap whose lightness is sequential or diverging
    (colormap_kind); diverging maps must be centered on zero; and a colorbar
    must mark data outside the color limits with an extension (colorbar_extend).
    Contours and hatching drawn in fixed colors are not checked.
    """
    for artist in [*ax.collections, *ax.images]:
        if artist.get_array() is None or getattr(artist, "colors", None) is not None:
            continue
        cmap, norm = artist.get_cmap(), artist.norm
        if not is_colorcet(cmap):
            raise ValueError(f"use colorCET colormaps (colormap), not {cmap.name}")
        artist.autoscale_None()
        vmin, vmax = norm.vmin, norm.vmax
        center = getattr(norm, "vcenter", None)
        center = (vmin + vmax) / 2 if center is None else center
        if colormap_kind(cmap) == "diverging" and not np.isclose(
            center, 0, atol=1e-6 * max(abs(vmin), abs(vmax))
        ):
            raise ValueError(
                f"diverging colormap {cmap.name} must be centered on zero "
                f"(vmin = −vmax or TwoSlopeNorm(vcenter=0)), not on {center:g}"
            )
        bar = getattr(artist, "colorbar", None)
        needed = colorbar_extend(artist.get_array(), vmin, vmax)
        if bar is not None and needed != "neither" and bar.extend not in (needed, "both"):
            raise ValueError(
                f"data lie outside the color limits [{vmin:g}, {vmax:g}]: draw the colorbar "
                f"with extend={needed!r} (colorbar_extend)"
            )


def is_dark(fig):
    """Whether ``fig`` has a dark background (CIELAB L* below 50)."""
    return lightness([fig.get_facecolor()])[0] < 50


def check_lines(fig):
    """Fail if a visible line is thinner than 0.25 pt, or is CU Gold on a light figure."""
    from matplotlib.lines import Line2D

    gold = mcolors.to_rgb(CU["gold"])
    dark = is_dark(fig)
    for line in fig.findobj(Line2D):
        if not line.get_visible() or line.get_linestyle() in ("None", "none", "", " "):
            continue
        width = line.get_linewidth()
        if 0 < width < MIN_LINEWIDTH - 1e-9:
            raise ValueError(f"line {line.get_label()!r} is {width:g} pt; draw lines at least "
                             f"{MIN_LINEWIDTH} pt wide (AMS)")
        if width > 0 and not dark and np.allclose(mcolors.to_rgb(line.get_color()), gold):
            raise ValueError("CU Gold fails contrast on white: use it only for fills, "
                             f"not for line {line.get_label()!r}")


RASTERIZE_POINTS = 2000  # data series with more points are rasterized in PDFs


def rasterize_dense(fig, points=RASTERIZE_POINTS):
    """Rasterize, in vector output, the data series and fills of more than ``points``
    points and every mesh, so that PDFs stay small; text, axes and short lines stay
    vector. The rasters take the figure's savefig resolution (600 ppi)."""
    from matplotlib.collections import PathCollection, PolyCollection, QuadMesh
    from matplotlib.lines import Line2D

    for artist in fig.findobj(lambda a: isinstance(a, (Line2D, PolyCollection, PathCollection,
                                                       QuadMesh))):
        if isinstance(artist, QuadMesh):
            count = points + 1
        elif isinstance(artist, Line2D):
            count = len(artist.get_xdata())
        else:
            count = sum(len(path.vertices) for path in artist.get_paths())
        if count > points:
            artist.set_rasterized(True)


def _formats(formats):
    if formats is None:
        formats = os.environ.get("SCORE_FIGURE_FORMATS", "png pdf")
    if isinstance(formats, str):
        formats = formats.replace(",", " ").split()
    unknown = set(formats) - {"png", "pdf"}
    if unknown or not formats:
        raise ValueError(f"figure formats must be png and/or pdf, not {sorted(unknown) or formats}")
    return tuple(formats)


def save_figure(fig, path, caption, number=None, journal="ams", statistics=False,
                allow_title=False, formats=None):
    """Check ``fig`` against the conventions, then save it and its caption.

    ``path`` names the figure without or with an extension: the PNG (600 ppi),
    the PDF (vector, fonts embedded as TrueType, long data series rasterized at
    600 ppi by rasterize_dense) and the caption (.txt) are
    written side by side. ``formats`` (default: $SCORE_FIGURE_FORMATS, else
    "png pdf") selects the image files. The caption starts with the journal's
    figure label when ``number`` is given. The figure must be a journal width
    and have no title unless ``allow_title`` (operational monitoring figures);
    lines must follow check_lines and colormapped artists check_colors. Maps
    must use equal-area projections, which are added to the caption, a
    background, labeled gridlines and a scale bar. With ``statistics=True``
    the caption must state the statistics shown.
    """
    width = fig.get_size_inches()[0]
    if not any(np.isclose(width, w, atol=0.01) for w in WIDTHS[journal].values()):
        raise ValueError(f"figure width {width:.2f} in is not a {journal.upper()} width")
    if fig._suptitle is not None and not allow_title:
        raise ValueError("put the title in the caption, not in the figure (AGU)")
    check_lines(fig)
    for ax in fig.axes:
        check_colors(ax)
    geo_axes = _geo_axes(fig)
    if geo_axes:
        _check_maps(fig, geo_axes, caption)
    if statistics and not caption.statistics:
        raise ValueError("the caption must state the statistics shown in the figure")

    path = Path(path)
    stem = path.with_suffix("") if path.suffix.lower() in (".png", ".pdf", ".txt") else path
    stem.parent.mkdir(parents=True, exist_ok=True)
    for kind in _formats(formats):
        if kind == "pdf":
            rasterize_dense(fig)
            fig.savefig(stem.with_name(stem.name + ".pdf"), format="pdf", dpi=600,
                        metadata={"CreationDate": None})
        else:
            fig.savefig(stem.with_name(stem.name + ".png"), format="png", dpi=600)
    label = f"{CAPTION_LABEL[journal].format(number)} " if number is not None else ""
    stem.with_name(stem.name + ".txt").write_text(f"{label}{caption.body()}\n")
    return caption


# Color-vision deficiency simulation (Machado et al. 2009, severity 1) in linear RGB.
_CVD = {
    "protanopia": [
        [0.152286, 1.052583, -0.204868],
        [0.114503, 0.786281, 0.099216],
        [-0.003882, -0.048116, 1.051998],
    ],
    "deuteranopia": [
        [0.367322, 0.860646, -0.227968],
        [0.280085, 0.672501, 0.047413],
        [-0.011820, 0.042940, 0.968881],
    ],
    "tritanopia": [
        [1.255528, -0.076749, -0.178779],
        [-0.078411, 0.930809, 0.147602],
        [0.004733, 0.691367, 0.303900],
    ],
}
_XYZ = np.array(
    [
        [0.4124564, 0.3575761, 0.1804375],
        [0.2126729, 0.7151522, 0.0721750],
        [0.0193339, 0.1191920, 0.9503041],
    ]
)
_WHITE = np.array([0.95047, 1.0, 1.08883])


def _linear_rgb(colors):
    srgb = mcolors.to_rgba_array(colors)[:, :3]
    return np.where(srgb <= 0.04045, srgb / 12.92, ((srgb + 0.055) / 1.055) ** 2.4)


def _lab(linear):
    xyz = np.clip(linear, 0, 1) @ _XYZ.T / _WHITE
    f = np.where(xyz > (6 / 29) ** 3, np.cbrt(xyz), xyz / (3 * (6 / 29) ** 2) + 4 / 29)
    return np.stack([116 * f[:, 1] - 16, 500 * (f[:, 0] - f[:, 1]), 200 * (f[:, 1] - f[:, 2])], -1)


def lightness(colors):
    """CIELAB lightness L* (0 black to 100 white) of matplotlib ``colors``."""
    return _lab(_linear_rgb(colors))[:, 0]


def min_color_difference(colors, deficiency=None):
    """Smallest CIE76 color difference between any two ``colors``, optionally as
    seen with a color-vision deficiency ("protanopia", "deuteranopia", "tritanopia")."""
    linear = _linear_rgb(colors)
    if deficiency:
        linear = linear @ np.array(_CVD[deficiency]).T
    lab = _lab(linear)
    distances = np.linalg.norm(lab[:, None] - lab[None], axis=-1)
    return distances[np.triu_indices(len(colors), 1)].min()


def contrast_ratio(color, background="#FFFFFF"):
    """WCAG contrast ratio between two colors."""
    luminance = _linear_rgb([color, background]) @ np.array([0.2126, 0.7152, 0.0722])
    high, low = max(luminance), min(luminance)
    return (high + 0.05) / (low + 0.05)


# ---------------------------------------------------------------------------
# Maps (cartopy, pyproj and shapely are imported only when maps are drawn).
# ---------------------------------------------------------------------------

# Equal-area projections (EPSG codes or pyproj parameters); see projection_crs.
# Polar maps use NSIDC's EASE-Grid 2.0 (Brodzik et al. 2012).
PROJECTIONS = {
    "northern_hemisphere": "EPSG:6931",  # WGS 84 / NSIDC EASE-Grid 2.0 North
    "southern_hemisphere": "EPSG:6932",  # WGS 84 / NSIDC EASE-Grid 2.0 South
    "global": {"proj": "eqearth", "lon_0": 0, "datum": "WGS84"},
    "global_pacific": {"proj": "eqearth", "lon_0": 180, "datum": "WGS84"},
}
_EQUAL_AREA_METHODS = ("Lambert Azimuthal Equal Area", "Equal Earth", "Albers Equal Area")
ETOPO_REFERENCE = "ETOPO 2022 ice surface (NOAA NCEI, doi:10.25921/fd45-gt74)"
ELEVATION_LEVELS = (500.0, 1000.0, 2000.0, 3000.0)  # m above sea level
NORTHERN_LATITUDES = (30, 45, 60, 75)  # 15° spacing on Northern Hemisphere maps
SOUTHERN_LATITUDES = (-75, -60, -45, -30)
GLOBAL_LATITUDES = (-60, 0, 60)  # wider spacing, so that the meridian labels fit


def projection_crs(name_or_params):
    """A pyproj CRS from a PROJECTIONS name, pyproj parameters or any pyproj input."""
    import pyproj

    params = PROJECTIONS.get(name_or_params, name_or_params) if isinstance(
        name_or_params, str) else name_or_params
    if isinstance(params, dict):
        return pyproj.CRS.from_dict(params)
    return pyproj.CRS(params)


def is_equal_area(crs):
    import pyproj

    operation = pyproj.CRS(crs).coordinate_operation
    return operation is not None and operation.method_name.startswith(_EQUAL_AREA_METHODS)


def is_mercator(crs):
    import pyproj

    operation = pyproj.CRS(crs).coordinate_operation
    return operation is not None and operation.method_name.startswith("Mercator")


def has_locations(ax):
    """Whether map ``ax`` marks observation locations (scatter points)."""
    from matplotlib.collections import PathCollection

    return any(isinstance(c, PathCollection) and len(c.get_offsets()) for c in ax.collections)


def is_polar(crs):
    """Whether ``crs`` is an azimuthal or stereographic projection centered on a pole."""
    import pyproj

    operation = pyproj.CRS(crs).coordinate_operation
    if operation is None:
        return False
    params = {p.name: p.value for p in operation.params}
    if operation.method_name.startswith("Polar Stereographic"):
        return True
    return ("Azimuthal" in operation.method_name or "Stereographic" in operation.method_name) and (
        abs(params.get("Latitude of natural origin", 0.0)) == 90)


def ease_grid(crs):
    """"North" or "South" if ``crs`` is NSIDC's EASE-Grid 2.0 projection, else None.

    EASE-Grid 2.0 (EPSG:6931, 6932) is the Lambert azimuthal equal-area projection
    of the WGS 84 ellipsoid centered on a pole, with central meridian 0°.
    """
    import pyproj

    crs = pyproj.CRS(crs)
    operation = crs.coordinate_operation
    if operation is None or operation.method_name != "Lambert Azimuthal Equal Area":
        return None
    params = {p.name: p.value for p in operation.params}
    ellipsoid = crs.ellipsoid
    if (
        abs(params.get("Latitude of natural origin", 0.0)) != 90
        or any(params.get(k, 0.0) for k in ("Longitude of natural origin", "False easting",
                                            "False northing"))
        or ellipsoid is None
        or not np.isclose(ellipsoid.semi_major_metre, 6378137.0)
        or not np.isclose(ellipsoid.inverse_flattening, 298.257223563)
    ):
        return None
    return "North" if params["Latitude of natural origin"] > 0 else "South"


def keep_projection(ax, reason):
    """Exempt map ``ax`` from the projection rule, e.g. a production movie map whose
    established projection is kept; ``reason`` is recorded on the axes."""
    ax._keep_projection = reason


def check_projection(ax):
    """Fail unless map ``ax`` uses an allowed projection.

    NSIDC EASE-Grid 2.0 for polar maps; equal-area for other maps of gridded
    data; Mercator for ocean maps of observation locations (scatter); any
    projection exempted with keep_projection.
    """
    if getattr(ax, "_keep_projection", None):
        return
    if is_polar(ax.projection):
        if ease_grid(ax.projection):
            return
        raise ValueError(
            "polar maps use NSIDC EASE-Grid 2.0: cartopy_projection('northern_hemisphere') "
            "or cartopy_projection('southern_hemisphere')"
        )
    if is_equal_area(ax.projection):
        return
    if is_mercator(ax.projection) and has_locations(ax):
        return
    raise ValueError(
        "maps of gridded data need an equal-area projection, and maps of observation "
        "locations (scatter) Mercator; exempt an established production map with "
        "keep_projection(ax, reason)"
    )


def _projection(crs):
    """Method name and parameters (by EPSG name) of a projected CRS."""
    import pyproj

    operation = pyproj.CRS(crs).coordinate_operation
    return operation.method_name, {p.name: p.value for p in operation.params}


def cartopy_projection(crs):
    """The cartopy projection for an equal-area pyproj CRS or PROJECTIONS name."""
    import cartopy.crs as ccrs

    if isinstance(crs, (str, dict)):
        crs = projection_crs(crs)
    method, p = _projection(crs)
    if method.startswith("Lambert Azimuthal Equal Area"):
        return ccrs.LambertAzimuthalEqualArea(
            central_longitude=p["Longitude of natural origin"],
            central_latitude=p["Latitude of natural origin"],
        )
    if method == "Equal Earth":
        return ccrs.EqualEarth(central_longitude=p["Longitude of natural origin"])
    if method.startswith("Albers Equal Area"):
        return ccrs.AlbersEqualArea(
            central_longitude=p["Longitude of false origin"],
            central_latitude=p["Latitude of false origin"],
            standard_parallels=(
                p["Latitude of 1st standard parallel"],
                p["Latitude of 2nd standard parallel"],
            ),
        )
    raise ValueError(f"not a supported equal-area projection: {crs}")


def _degrees(value, positive, negative):
    value = float(value)
    hemisphere = positive if value > 0 else negative if value < 0 else ""
    return f"{abs(value):g}°{hemisphere}"


def describe_projection(crs):
    """Caption text for a map projection (pyproj CRS or cartopy projection)."""
    method, p = _projection(crs)
    if not is_equal_area(crs):
        lon_0 = p.get("Longitude of natural origin", p.get("Longitude of origin", 0.0))
        name = "Mercator" if is_mercator(crs) else method
        return f"{name} projection (central meridian {_degrees(lon_0, 'E', 'W')})"
    lat_0 = p.get("Latitude of natural origin", p.get("Latitude of false origin", 0.0))
    lon_0 = p.get("Longitude of natural origin", p.get("Longitude of false origin", 0.0))
    meridian = _degrees(lon_0, "E", "W")
    hemisphere = ease_grid(crs)
    if hemisphere:
        code = 6931 if hemisphere == "North" else 6932
        return (
            f"NSIDC EASE-Grid 2.0 {hemisphere} (EPSG:{code}), the Lambert azimuthal "
            f"equal-area projection of the WGS 84 ellipsoid centered on the {hemisphere} Pole "
            f"(central meridian {meridian})"
        )
    if method.startswith("Lambert"):
        if abs(lat_0) == 90:
            pole = "North" if lat_0 > 0 else "South"
            return (
                f"Lambert azimuthal equal-area projection centered on the {pole} Pole "
                f"(central meridian {meridian})"
            )
        return (
            f"Lambert azimuthal equal-area projection centered at "
            f"{_degrees(lat_0, 'N', 'S')}, {meridian}"
        )
    if method.startswith("Albers"):
        parallels = ", ".join(
            _degrees(p[f"Latitude of {k} standard parallel"], "N", "S") for k in ("1st", "2nd")
        )
        return (
            f"Albers equal-area conic projection (standard parallels {parallels}; "
            f"central meridian {meridian})"
        )
    return f"Equal Earth projection (central meridian {meridian})"


def add_elevation_contours(ax, elevation, levels=ELEVATION_LEVELS, coast=None, contours=None):
    """Draw surface elevation contours (m) as the map background.

    ``elevation`` is a DataArray on a latitude-longitude grid (lat, lon), from
    ETOPO 2022; its ``source`` attribute is cited in the caption.
    """
    import cartopy.crs as ccrs

    for values, color, width in ((
        [0.0], coast or CU["dark_gray"], 0.5), (list(levels), contours or CU["light_gray"], 0.3)):
        ax.contour(
            elevation["lon"],
            elevation["lat"],
            elevation,
            levels=values,
            colors=color,
            linewidths=width,
            transform=ccrs.PlateCarree(),
            zorder=3,
        )
    ax._elevation_source = elevation.attrs.get("source", "")
    ax._elevation_levels = levels


# Preliminary background while ETOPO 2022 is not available (Natural Earth 1:50m).
STOCK_NOTE = "Preliminary background: Natural Earth coastlines; ETOPO 2022 contours pending"
STOCK_CAPTION = (
    "Land and coastlines are from Natural Earth (1:50m, public domain), a preliminary "
    "background; surface elevation contours from ETOPO 2022 (NOAA NCEI, "
    "doi:10.25921/fd45-gt74) will replace them."
)


def add_stock_background(ax, land="#EDEDED", coast=CU["dark_gray"]):
    """Draw the preliminary Natural Earth land fill and coastlines."""
    import cartopy.feature as cfeature

    fill = cfeature.NaturalEarthFeature("physical", "land", "50m")
    lines = cfeature.NaturalEarthFeature("physical", "coastline", "50m")
    ax.add_feature(fill, facecolor=land, edgecolor="none", zorder=0)
    ax.add_feature(lines, facecolor="none", edgecolor=coast, linewidth=0.4, zorder=3)
    ax._stock_background = True
    ax._land_color = land


def add_map_background(ax, elevation=None, **colors):
    """ETOPO 2022 contours when ``elevation`` is given, else the preliminary background.

    ``colors`` (land, coast) restyle the preliminary background, e.g. on dark frames.
    """
    if elevation is None:
        add_stock_background(ax, **colors)
    else:
        add_elevation_contours(ax, elevation, coast=colors.get("coast"))


def graticule_longitudes(latitudes):
    """Meridians from 180° at the same (even) spacing as the latitude circles."""
    steps = np.diff(sorted(latitudes))
    if steps.size == 0 or not np.allclose(steps, steps[0]):
        raise ValueError(f"latitude circles need an even spacing; got {tuple(latitudes)}")
    step = float(steps[0])
    count = 360 / step
    if not np.isclose(count, round(count)):
        raise ValueError(f"meridians every {step:g}° (the latitude spacing) must divide 360°")
    return tuple(float(lon) for lon in -180 + step * np.arange(round(count)))


def _frame(ax):
    """The visible map frame (round or rectangular) in display coordinates."""
    return ax.patch.get_path().transformed(ax.patch.get_transform())


def _rectangular_frame(ax):
    """Whether the map boundary fills the axes rectangle; call after ``set_boundary``."""
    boundary = getattr(ax.patch, "_original_path", None)  # set by cartopy's set_boundary
    if boundary is None:
        return True
    boundary = boundary.transformed(ax.patch.get_transform() - ax.transAxes)
    inset = [[0.01, 0.01], [0.99, 0.01], [0.99, 0.99], [0.01, 0.99]]
    return bool(boundary.contains_points(inset).all())


def longitude_label(lon):
    lon = (lon + 180) % 360 - 180
    if lon in (0, -180):
        return f"{abs(lon):g}°"
    return f"{abs(lon):g}°{'W' if lon < 0 else 'E'}"


def latitude_label(lat):
    return f"{abs(lat):g}°{'S' if lat < 0 else 'N' if lat > 0 else ''}"


_LAND = {}


def _projected_land(ax):
    """Natural Earth 50 m land (as drawn by the background) in map coordinates."""
    import cartopy.crs as ccrs
    import cartopy.feature as cfeature
    import shapely

    key = (ax.projection.proj4_init, tuple(np.round(ax.get_extent(ccrs.PlateCarree()), 3)))
    if key not in _LAND:
        lon0, lon1, lat0, lat1 = ax.get_extent(ccrs.PlateCarree())
        window = shapely.box(lon0 - 1, max(lat0 - 5, -90), lon1 + 1, min(lat1 + 5, 90))
        land = cfeature.NaturalEarthFeature("physical", "land", "50m")
        shapes = [g.intersection(window) for g in land.geometries() if g.intersects(window)]
        projected = [
            shapely.make_valid(ax.projection.project_geometry(g, ccrs.PlateCarree()))
            for g in shapes
            if not g.is_empty
        ]
        _LAND[key] = shapely.union_all(projected)
        shapely.prepare(_LAND[key])
    return _LAND[key]


def _marker_counts(ax, renderer, low, high):
    """How many observation markers of ``ax`` overlap each pixel box ``low`` to ``high``."""
    from matplotlib.collections import PathCollection

    points, reach = [], 0.0
    for c in ax.collections:
        if isinstance(c, PathCollection) and c.get_visible() and len(c.get_offsets()):
            offsets = np.ma.compress_rows(np.ma.masked_invalid(c.get_offsets()))
            points.append(c.get_offset_transform().transform(offsets))
            radius = np.sqrt(np.max(c.get_sizes(), initial=0)) / 2
            reach = max(reach, renderer.points_to_pixels(
                radius + np.max(c.get_linewidths(), initial=0) / 2))
    counts = np.zeros(len(low), int)
    if not points:
        return counts
    xy = np.concatenate(points)
    xy = xy[np.isfinite(xy).all(axis=1)]
    xy = xy[np.argsort(xy[:, 0])]
    start = np.searchsorted(xy[:, 0], low[:, 0] - reach)
    stop = np.searchsorted(xy[:, 0], high[:, 0] + reach)
    for i, (first, last) in enumerate(zip(start, stop)):
        y = xy[first:last, 1]
        counts[i] = np.count_nonzero((y > low[i, 1] - reach) & (y < high[i, 1] + reach))
    return counts


class OceanLabel(mtext.Text):
    """A latitude label placed, at draw time, inside the map frame where it hides no data.

    It sits on its latitude circle at the longitude nearest ``preferred`` where
    its box clears Natural Earth land, so it never covers land data or
    coastlines and needs no outline. Where no such place exists on the line
    (small maps, high latitudes), it sits just beside the line instead, pole-
    or equatorward. On maps of observation locations (``has_locations``) the
    box must also clear the markers; where no ocean place does (sea-ice
    observations cover the ice-zone ocean), it sits wholly over land, which
    carries no observations, in the land colour, or else over ocean where it
    covers the fewest markers. It also keeps clear of the labels in
    ``siblings`` drawn before it. ``on_ocean`` and ``on_land`` record where a
    place was found at the last draw.
    """

    def __init__(self, ax, latitude, preferred, **kwargs):
        import cartopy.crs as ccrs

        self._latitude, self._preferred = latitude, preferred
        self._pole = 90.0 if latitude >= 0 else -90.0
        self._geodetic = ccrs.PlateCarree()
        self._placed_for = None
        self._box = None
        self._ocean_color = (kwargs.get("bbox") or {}).get("facecolor")
        self.siblings = []
        self.on_ocean = self.on_land = False
        super().__init__(
            0,
            0,
            latitude_label(latitude),
            ha="center",
            va="center",
            zorder=4,
            clip_on=True,
            transform=ax.transData,
            **kwargs,
        )
        ax.add_artist(self)
        self.set_clip_path(ax.patch)

    def _place(self, ax, renderer):
        """Centers (pixels) of every candidate place, best first; which clear land, which
        lie wholly over land, and how many observation markers each would cover."""
        import shapely

        pad = 0.25 * self.get_fontsize() * renderer.points_to_pixels(1)
        size = self.get_window_extent(renderer).padded(pad).size
        offsets = np.array(sorted(range(-180, 180), key=abs))
        longitudes = np.tile(self._preferred + offsets, 3)
        sides = np.repeat([0, -1, 1], offsets.size)[:, None]
        points = ax.projection.transform_points(
            self._geodetic, longitudes, np.full(longitudes.shape, float(self._latitude))
        )
        centers = ax.transData.transform(points[:, :2])
        pole = ax.transData.transform(ax.projection.transform_point(0, self._pole, self._geodetic))
        radial = (centers - pole) / np.hypot(*(centers - pole).T)[:, None]
        centers = centers + sides * ((np.abs(radial) @ size)[:, None] / 2 + 1) * radial
        low, high = centers - size / 2, centers + size / 2
        corners = np.stack(
            [
                low,
                np.column_stack([high[:, 0], low[:, 1]]),
                high,
                np.column_stack([low[:, 0], high[:, 1]]),
            ],
            axis=1,
        )
        inside = _frame(ax).contains_points(corners.reshape(-1, 2)).reshape(-1, 4).all(axis=1)
        rings = ax.transData.inverted().transform(corners.reshape(-1, 2)).reshape(corners.shape)
        boxes = shapely.polygons(rings)
        earlier = self.siblings[: self.siblings.index(self)] if self in self.siblings else []
        for other in earlier:
            if other._box is not None:
                inside &= ~((low < other._box[1]).all(axis=1) & (high > other._box[0]).all(axis=1))
        land = _projected_land(ax)
        clear = np.zeros(len(centers), bool)
        clear[inside] = ~shapely.intersects(land, boxes[inside])
        over_land = np.zeros(len(centers), bool)
        covered = np.zeros(len(centers), int)
        if has_locations(ax):
            over_land[inside] = shapely.contains(land, boxes[inside])
            covered[inside] = _marker_counts(ax, renderer, low[inside], high[inside])
        return centers, clear, over_land, covered, size

    def draw(self, renderer):
        ax = self.axes
        key = (tuple(ax.bbox.bounds), ax.get_extent(), len(ax.collections))
        if key != self._placed_for:
            centers, clear, over_land, covered, size = self._place(ax, renderer)
            ocean, land = clear & (covered == 0), over_land & (covered == 0)
            if clear.any() and not (ocean.any() or land.any()):
                ocean = clear & (covered == covered[clear].min())
            self.on_ocean = bool(ocean.any())
            self.on_land = not self.on_ocean and bool(land.any())
            best = int(np.argmax(ocean if self.on_ocean else land)) if (
                self.on_ocean or self.on_land) else 0
            patch = self.get_bbox_patch()
            if patch is not None and self._ocean_color is not None:
                patch.set_facecolor(getattr(ax, "_land_color", self._ocean_color)
                                    if self.on_land else self._ocean_color)
            self.set_position(ax.transData.inverted().transform(centers[best]))
            self._box = (centers[best] - size / 2, centers[best] + size / 2)
            self._placed_for = key
        super().draw(renderer)


def add_graticule(ax, latitudes=NORTHERN_LATITUDES, color=CU["light_gray"], alpha=0.6,
                  label_longitude=-30, label_color=None):
    """Faint latitude circles and meridians, each one labeled.

    Thin and light so the lines read as reference marks, not as data. Meridians
    share the latitude spacing and are labeled where they leave the frame
    (rectangular or, if set before this call, round). On polar maps each latitude circle
    is labeled once, wholly over ocean, at the longitude nearest
    ``label_longitude`` (the Atlantic by default) where the label clears land:
    on the line, with a box in the ocean colour interrupting the line behind
    it, or else just beside it. On maps of observation locations it also
    clears the markers, over land (in the land colour) where no ocean place
    does (OceanLabel). On other maps, latitudes are labeled at the frame.
    """
    import cartopy.crs as ccrs
    import pyproj
    from matplotlib.ticker import FixedLocator

    origin = _projection(pyproj.CRS(ax.projection.proj4_init))[1]
    polar = abs(origin.get("Latitude of natural origin", 0.0)) == 90
    longitudes = graticule_longitudes(latitudes)
    # Meridians crossing a round boundary diagonally are "geo" labels to Cartopy.
    # Label only meridians there too: with True, Cartopy adds a latitude label
    # at the 180° seam on top of the meridian label.
    sides = ["top", "bottom", "left", "right"]
    if not _rectangular_frame(ax):
        sides.append("geo")
    lines = ax.gridlines(
        crs=ccrs.PlateCarree(),
        draw_labels=dict.fromkeys(sides, "x") if polar else True,
        x_inline=False,
        y_inline=False,
        xlocs=FixedLocator(longitudes),
        ylocs=FixedLocator(latitudes),
        color=color,
        alpha=alpha,
        linewidth=MIN_LINEWIDTH,
        zorder=2,
    )
    label = {
        "size": plt.rcParams["font.size"] - 2,
        "color": label_color or (CU["dark_gray"] if color == CU["light_gray"] else color),
    }
    lines.xlabel_style, lines.ylabel_style = dict(label), dict(label)
    inline = []
    if polar:
        knockout = {
            "boxstyle": "square,pad=0.15",
            "facecolor": ax.get_facecolor(),
            "edgecolor": "none",
        }
        inline = [OceanLabel(ax, lat, label_longitude, bbox=knockout, **label) for lat in latitudes]
        for text in inline:
            text.siblings = inline
    ax._graticule = (tuple(latitudes), tuple(longitudes))
    ax._graticule_labels = (lines, inline)
    return lines


def unlabeled_gridlines(ax):
    """Gridlines from ``add_graticule`` without a visible label; call after drawing.

    Only lines that cross the map frame need one. Latitude labels inside the
    frame count only if they found their place over ocean or, on maps of
    observation locations, over land (OceanLabel).
    """
    import cartopy.crs as ccrs

    frame = _frame(ax)

    def crosses_frame(longitudes, latitudes):
        xy = ax.projection.transform_points(ccrs.PlateCarree(), longitudes, latitudes)[:, :2]
        xy = ax.transData.transform(xy[np.isfinite(xy).all(axis=1)])
        return bool(frame.contains_points(xy).any())

    around, along = np.linspace(-180, 180, 721), np.linspace(-89.5, 89.5, 359)
    lines, inline = ax._graticule_labels
    figure_box = ax.figure.bbox
    renderer = ax.figure.canvas.get_renderer()

    def shown(artist):
        if not artist.get_visible() or not artist.get_text():
            return False
        extent = artist.get_window_extent(renderer)
        return (
            extent.x0 >= figure_box.x0 - 1
            and extent.x1 <= figure_box.x1 + 1
            and extent.y0 >= figure_box.y0 - 1
            and extent.y1 <= figure_box.y1 + 1
        )

    def within_frame(artist):
        return frame.contains_points(artist.get_window_extent(renderer).corners()).all()

    texts = {a.get_text() for a in lines.label_artists if shown(a)}
    texts |= {a.get_text() for a in inline
              if (a.on_ocean or a.on_land) and shown(a) and within_frame(a)}
    latitudes, longitudes = ax._graticule
    wanted = [
        latitude_label(v) for v in latitudes if crosses_frame(around, np.full_like(around, v))
    ] + [longitude_label(v) for v in longitudes if crosses_frame(np.full_like(along, v), along)]
    return [text for text in wanted if text not in texts]


def add_scale_bar(ax, length_km=1000, where=(0.05, 0.05), color=CU["black"]):
    """A scale bar in projected metres, placed at axes fraction ``where``."""
    x0, x1, y0, y1 = ax.get_extent()
    x, y = x0 + where[0] * (x1 - x0), y0 + where[1] * (y1 - y0)
    ax.plot(
        [x, x + 1e3 * length_km],
        [y, y],
        transform=ax.projection,
        color=color,
        linewidth=1.5,
        solid_capstyle="butt",
        zorder=5,
    )
    ax.text(
        x + 500 * length_km,
        y + 0.012 * (y1 - y0),
        f"{length_km:g} km",
        transform=ax.projection,
        ha="center",
        va="bottom",
        color=color,
        size=plt.rcParams["font.size"] - 1,
        zorder=5,
    )
    ax._scale_bar = length_km


def scale_error(crs, latitude, longitude=0.0):
    """Largest departure (fraction) of meridian or parallel scale from 1 at a point."""
    import pyproj

    factors = pyproj.Proj(pyproj.CRS(crs)).get_factors(longitude, latitude)
    return max(abs(factors.meridional_scale - 1), abs(factors.parallel_scale - 1))


def furniture_caption(axes):
    """Caption sentences for the gridlines and scale bar drawn on ``axes``."""
    import pyproj

    drawn = [ax for ax in axes if hasattr(ax, "_graticule") and hasattr(ax, "_scale_bar")]
    if not drawn:
        return ""
    ax = drawn[0]
    latitudes, longitudes = ax._graticule
    step = abs(longitudes[1] - longitudes[0]) if len(longitudes) > 1 else 360
    crs = pyproj.CRS(ax.projection.proj4_init)
    origin = _projection(crs)[1].get("Latitude of natural origin", 0.0)
    ordered = sorted(latitudes, key=lambda lat: abs(lat - origin))
    near, far = ordered[0], ordered[-1]
    hemisphere = ("N" if min(latitudes) > 0 else "S" if max(latitudes) < 0 else "")
    if hemisphere:
        circles = f"{', '.join(f'{abs(lat):g}°' for lat in latitudes)}{hemisphere}"
    else:
        circles = ", ".join(latitude_label(lat) for lat in latitudes)
    return (
        f"Thin labeled gray lines mark latitudes {circles} and meridians every {step:g}°. "
        f"The {ax._scale_bar:g}-km scale bar is "
        f"exact at the projection center; along meridians and parallels the scale differs "
        f"from it by up to {100 * scale_error(crs, near):.0f}% at {latitude_label(near)} and "
        f"{100 * scale_error(crs, far):.0f}% at {latitude_label(far)}."
    )


def elevation_caption(axes):
    """Caption sentence for the elevation contours drawn on ``axes``."""
    drawn = [ax for ax in axes if hasattr(ax, "_elevation_source")]
    if not drawn:
        return ""
    levels = ", ".join(f"{v:g}" for v in drawn[0]._elevation_levels)
    return (
        f"Gray contours show surface elevation (0 m, thicker, and {levels} m) from "
        f"{drawn[0]._elevation_source}."
    )


def background_caption(axes):
    """Caption sentence for the map background drawn on ``axes``."""
    elevation = elevation_caption(axes)
    if elevation:
        return elevation
    return STOCK_CAPTION if any(hasattr(ax, "_stock_background") for ax in axes) else ""


def _geo_axes(fig):
    try:
        from cartopy.mpl.geoaxes import GeoAxes
    except ImportError:  # no cartopy, so no maps
        return []
    return [ax for ax in fig.axes if isinstance(ax, GeoAxes)]


def _check_maps(fig, geo_axes, caption):
    """Map rules of save_figure; adds the projection and background to ``caption``."""
    for ax in geo_axes:
        check_projection(ax)
    maps = sorted({describe_projection(ax.projection) for ax in geo_axes})
    if not caption.projection:
        caption.projection = "Map projection: " + "; ".join(maps) + "."
    if not caption.background:
        caption.background = background_caption(geo_axes)
        if not caption.background:
            raise ValueError(
                "maps need ETOPO 2022 elevation contours or the labeled preliminary "
                "background (add_map_background)"
            )
    if not all(hasattr(ax, "_graticule") and hasattr(ax, "_scale_bar") for ax in geo_axes):
        raise ValueError("maps need latitude-longitude gridlines and a scale bar")
    fig.canvas.draw()
    for ax in geo_axes:
        missing = unlabeled_gridlines(ax)
        if missing:
            raise ValueError(f"every map gridline needs a visible label; missing {missing}")
    caption.projection = " ".join([caption.projection, furniture_caption(geo_axes)])
