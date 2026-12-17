"""Tests of the figure conventions (scripts/figure_style.py and share/mplstyle)."""

import sys
from pathlib import Path

import matplotlib
import matplotlib.pyplot as plt
import numpy as np
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'scripts'))
matplotlib.use('Agg')

import figure_style as fs  # noqa: E402


@pytest.mark.parametrize(
    ("journal", "width"), [(j, w) for j in fs.WIDTHS for w in fs.WIDTHS[j]]
)
def test_width_styles_match_journal_widths(journal, width):
    fs.use_style(width, journal)
    assert plt.rcParams["figure.figsize"][0] == pytest.approx(fs.WIDTHS[journal][width], abs=1e-3)
    assert plt.rcParams["pdf.fonttype"] == 42
    assert plt.rcParams["font.size"] == 8 and plt.rcParams["legend.fontsize"] == 7


def test_fonts_follow_the_priority_order():
    fs.use_style()
    assert plt.rcParams["font.sans-serif"][:5] == [
        "Helvetica", "Arial", "Nimbus Sans", "Liberation Sans", "Helvetica Neue"]


def test_style_cycle_matches_line_colors_and_dashes():
    fs.use_style()
    cycle = plt.rcParams["axes.prop_cycle"].by_key()
    assert [c.lstrip("#").upper() for c in cycle["color"]] == [
        c.lstrip("#").upper() for c in fs.LINE_COLORS
    ]
    assert list(map(str, cycle["linestyle"])) == list(map(str, fs.DASHES))
    assert [fs.line_style(i) for i in range(6)] == [
        {"color": c, "ls": d} for c, d in zip(fs.LINE_COLORS, fs.DASHES)
    ]


def test_dark_theme_does_not_leak_into_later_figures():
    fs.use_style(dark=True)
    assert plt.rcParams["axes.facecolor"] == fs.BACKGROUND
    fs.use_style()
    assert plt.rcParams["axes.facecolor"] == "white"


@pytest.mark.parametrize("deficiency", [None, "protanopia", "deuteranopia", "tritanopia"])
def test_line_colors_stay_distinct_with_color_vision_deficiencies(deficiency):
    assert fs.min_color_difference(fs.LINE_COLORS, deficiency) >= 20
    assert fs.min_color_difference([*fs.DARK_LINE_COLORS, fs.BACKGROUND], deficiency) >= 20


def test_line_colors_contrast_with_their_background():
    assert all(fs.contrast_ratio(c) >= 3 for c in fs.LINE_COLORS)
    assert fs.contrast_ratio(fs.CU["gold"]) < 3  # CU Gold: fills only on white
    assert all(fs.contrast_ratio(c, fs.BACKGROUND) >= 3 for c in fs.DARK_LINE_COLORS)


def test_line_styles_stay_distinct_beyond_six_series():
    styles = [tuple(map(str, fs.line_style(i).values())) for i in range(36)]
    assert len(set(styles)) == 36


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("m/s", "m s$^{-1}$"),
        ("W/m^2", "W m$^{-2}$"),
        ("kg/m2/s", "kg m$^{-2}$ s$^{-1}$"),
        ("1/s", "s$^{-1}$"),
        ("percent of qsaturation guess", "%"),
        ("K", "K"),
        ("hPa", "hPa"),
    ],
)
def test_units_use_negative_exponents(text, expected):
    assert fs.units(text) == expected


def test_panel_letters_continue_after_z():
    letters = fs.panel_letters(28)
    assert letters[:3] == ["a", "b", "c"] and letters[25:] == ["z", "aa", "ab"]


def test_colormap_kind_follows_lightness():
    assert fs.colormap_kind(fs.colormap(fs.SEQUENTIAL)) == "sequential"
    assert fs.colormap_kind(fs.colormap(fs.DIVERGING)) == "diverging"
    for cmap in (plt.get_cmap("jet"), fs.colormap("CET_R1"), fs.colormap("CET_I1")):
        with pytest.raises(ValueError, match="lightness"):
            fs.colormap_kind(cmap)


def test_running_mean_text_states_the_window():
    assert fs.running_mean_text(8, 6, 32).startswith(
        "Thick lines are centered 8-day running means of the 6-hourly values, drawn where "
        "all 32 cycles"
    )


def _line_figure(**line):
    fig, ax = fs.subplots(row_height=1.5)
    ax.plot([0, 1], [0, 1], label="series", **line)
    return fig


def test_save_figure_writes_png_pdf_and_caption(tmp_path):
    fig = _line_figure()
    fig.suptitle("Operational title")
    caption = fs.Caption(summary="A test figure.", statistics="No statistics.")
    fs.save_figure(fig, tmp_path / "test.png", caption, allow_title=True, statistics=True)
    assert (tmp_path / "test.txt").read_text() == "A test figure. No statistics.\n"
    assert (tmp_path / "test.png").stat().st_size > 0
    assert (tmp_path / "test.pdf").read_bytes().startswith(b"%PDF")
    fs.save_figure(fig, tmp_path / "numbered", caption, number=2, allow_title=True)
    assert (tmp_path / "numbered.txt").read_text().startswith("FIG. 2. A test figure.")


def test_save_figure_formats_follow_the_environment(tmp_path, monkeypatch):
    monkeypatch.setenv("SCORE_FIGURE_FORMATS", "png")
    fs.save_figure(_line_figure(), tmp_path / "only_png.png", fs.Caption("Test."))
    assert sorted(p.name for p in tmp_path.iterdir()) == ["only_png.png", "only_png.txt"]


def test_save_figure_enforces_conventions(tmp_path):
    caption = fs.Caption(summary="Test.")
    with pytest.raises(ValueError, match="width"):
        fs.save_figure(plt.figure(figsize=(5, 3)), tmp_path / "a", caption)
    titled = _line_figure()
    titled.suptitle("Title")
    with pytest.raises(ValueError, match="caption"):
        fs.save_figure(titled, tmp_path / "b", caption)
    with pytest.raises(ValueError, match="statistics"):
        fs.save_figure(_line_figure(), tmp_path / "c", caption, statistics=True)
    with pytest.raises(ValueError, match="0.25 pt"):
        fs.save_figure(_line_figure(lw=0.1), tmp_path / "d", caption)
    with pytest.raises(ValueError, match="CU Gold"):
        fs.save_figure(_line_figure(color=fs.CU["gold"]), tmp_path / "e", caption)
    assert not list(tmp_path.iterdir())


def _mesh_figure(cmap, vmin, vmax, extend=None):
    fig, ax = fs.subplots(row_height=2)
    mesh = ax.pcolormesh(np.linspace(-1, 1, 20).reshape(4, 5), cmap=cmap, vmin=vmin, vmax=vmax)
    if extend:
        fig.colorbar(mesh, ax=ax, extend=extend)
    return fig


@pytest.mark.parametrize(
    ("cmap", "match"), [("jet", "colorCET"), (fs.colormap("CET_R1"), "lightness")]
)
def test_colormaps_must_be_colorcet_and_follow_the_data(tmp_path, cmap, match):
    with pytest.raises(ValueError, match=match):
        fs.save_figure(_mesh_figure(cmap, -1, 1), tmp_path / "x", fs.Caption("Test."))


def test_diverging_colormaps_are_centered_and_mark_clipped_data(tmp_path):
    diverging, caption = fs.colormap(fs.DIVERGING), fs.Caption("Test.")
    with pytest.raises(ValueError, match="centered on zero"):
        fs.save_figure(_mesh_figure(diverging, -0.5, 1, "both"), tmp_path / "x", caption)
    with pytest.raises(ValueError, match="extend='both'"):
        fs.save_figure(_mesh_figure(diverging, -0.5, 0.5, "max"), tmp_path / "x", caption)
    fs.save_figure(_mesh_figure(diverging, -0.5, 0.5, "both"), tmp_path / "x", caption)


def test_colorbar_marks_clipped_data():
    fig, ax = fs.subplots(row_height=2)
    mesh = ax.pcolormesh(np.linspace(0, 2, 20).reshape(4, 5), cmap=fs.colormap(fs.SEQUENTIAL),
                         vmin=0, vmax=1)
    assert fs.colorbar(mesh, ax=ax).extend == "max"


def test_long_series_are_rasterized_in_the_pdf(tmp_path):
    fig, ax = fs.subplots(row_height=1.5)
    x = np.arange(60000)
    (dense,) = ax.plot(x, np.sin(x / 500), lw=fs.MIN_LINEWIDTH)
    (short,) = ax.plot([0, 60000], [0, 0], lw=0.5)
    fs.save_figure(fig, tmp_path / "dense", fs.Caption("Test."), formats="pdf")
    assert dense.get_rasterized() and not short.get_rasterized()
    assert (tmp_path / "dense.pdf").stat().st_size < 1_000_000


# ---- maps: need cartopy and the Natural Earth 1:50m land and coastlines ----


@pytest.fixture
def natural_earth():
    pytest.importorskip("cartopy")
    import cartopy.io.shapereader as shapereader

    try:
        for name in ("land", "coastline"):
            shapereader.natural_earth("50m", "physical", name)
    except Exception as error:  # offline without the cartopy data
        pytest.skip(f"Natural Earth 1:50m data not available: {error}")


def _polar_map(projection="northern_hemisphere", extent=(-180, 180, 30, 90)):
    import cartopy.crs as ccrs

    fig = fs.new_figure("intermediate")
    ax = fig.add_subplot(1, 1, 1, projection=fs.cartopy_projection(projection))
    ax.set_extent(extent, ccrs.PlateCarree())
    fs.add_map_background(ax)
    return fig, ax


def test_polar_maps_use_the_ease_grid():
    pyproj = pytest.importorskip("pyproj")
    pytest.importorskip("cartopy")
    import cartopy.crs as ccrs

    for name, code in (("northern_hemisphere", 6931), ("southern_hemisphere", 6932)):
        crs = fs.projection_crs(name)
        assert crs.to_epsg() == code and fs.ease_grid(crs)
        projection = fs.cartopy_projection(name)
        assert fs.ease_grid(projection)
        lat = 70 if code == 6931 else -70
        expected = pyproj.Transformer.from_crs(4326, code, always_xy=True).transform(-150, lat)
        assert np.allclose(projection.transform_point(-150, lat, ccrs.PlateCarree()), expected)
    assert fs.describe_projection(fs.projection_crs("northern_hemisphere")).startswith(
        "NSIDC EASE-Grid 2.0 North (EPSG:6931)")
    assert fs.is_polar(ccrs.NorthPolarStereo()) and not fs.ease_grid(ccrs.NorthPolarStereo())


def test_polar_map_is_saved_with_its_caption(tmp_path, natural_earth):
    fig, ax = _polar_map()
    fs.add_graticule(ax)
    fs.add_scale_bar(ax)
    fs.save_figure(fig, tmp_path / "polar", fs.Caption("Map."), number=1)
    text = (tmp_path / "polar.txt").read_text()
    assert text.startswith("FIG. 1. Map. Map projection: NSIDC EASE-Grid 2.0 North")
    assert "latitudes 30°, 45°, 60°, 75°N and meridians every 15°" in text
    assert "up to 1% at 75°N and 15% at 30°N" in text
    assert "Natural Earth" in text and "preliminary" in text and "ETOPO 2022" in text
    for label in ax._graticule_labels[1]:
        assert label.on_ocean


def test_polar_labels_do_not_hide_observations(natural_earth):
    import cartopy.crs as ccrs
    import shapely

    # sea-ice observations over all the ocean north of 55°N, as in SOCA icec diagnostics
    fig, ax = _polar_map(extent=(-180, 180, 45, 90))
    fs.add_graticule(ax, latitudes=(60, 75))
    lon, lat = np.meshgrid(np.arange(-180.0, 180, 1), np.arange(55.0, 90, 0.5))
    lon, lat = lon.ravel(), lat.ravel()
    xy = ax.projection.transform_points(ccrs.PlateCarree(), lon, lat)[:, :2]
    ocean = ~shapely.contains_xy(fs._projected_land(ax), xy[:, 0], xy[:, 1])
    ax.scatter(lon[ocean], lat[ocean], c=lat[ocean], s=2, transform=ccrs.PlateCarree())
    fig.canvas.draw()
    markers = ax.transData.transform(xy[ocean])
    for label in ax._graticule_labels[1]:
        box = label.get_bbox_patch().get_window_extent()
        assert label.on_ocean or label.on_land
        assert not ((markers > box.min) & (markers < box.max)).all(axis=1).any()
    seventy_five = ax._graticule_labels[1][1]
    assert seventy_five.on_land  # no unobserved ocean on 75°N: over Greenland instead
    assert seventy_five.get_bbox_patch().get_facecolor() == matplotlib.colors.to_rgba("#EDEDED")
    assert not fs.unlabeled_gridlines(ax)


def test_maps_need_gridlines_a_scale_bar_and_a_background(tmp_path, natural_earth):
    fig, ax = _polar_map()
    with pytest.raises(ValueError, match="scale bar"):
        fs.save_figure(fig, tmp_path / "bare", fs.Caption("Map."))
    import cartopy.crs as ccrs

    fig = fs.new_figure("single")
    ax = fig.add_subplot(1, 1, 1, projection=fs.cartopy_projection("global"))
    ax.set_global()
    with pytest.raises(ValueError, match="elevation"):
        fs.save_figure(fig, tmp_path / "x", fs.Caption("Map."))
    assert ccrs  # imported for the projection above


def test_polar_maps_must_use_the_ease_grid(tmp_path, natural_earth):
    import cartopy.crs as ccrs

    fig = fs.new_figure("intermediate")
    ax = fig.add_subplot(1, 1, 1, projection=ccrs.NorthPolarStereo())
    ax.set_extent([-180, 180, 45, 90], ccrs.PlateCarree())
    fs.add_map_background(ax)
    fs.add_graticule(ax, latitudes=(45, 60, 75))
    fs.add_scale_bar(ax)
    with pytest.raises(ValueError, match="EASE-Grid 2.0"):
        fs.save_figure(fig, tmp_path / "stereo", fs.Caption("Map."))


def _mercator_map(scatter):
    import cartopy.crs as ccrs

    fig = fs.new_figure("full", height=3.5)
    ax = fig.add_subplot(1, 1, 1, projection=ccrs.Mercator(central_longitude=180))
    ax.set_extent([-180, 180, -70, 70], ccrs.PlateCarree())
    fs.add_map_background(ax)
    if scatter:
        lon = np.linspace(-175, 175, 50)
        artist = ax.scatter(lon, np.zeros_like(lon), c=np.sin(np.radians(lon)), s=2, vmin=-1,
                            vmax=1, cmap=fs.colormap(fs.DIVERGING), transform=ccrs.PlateCarree())
    else:
        artist = ax.pcolormesh(np.arange(-180, 181, 60), np.arange(-60, 61, 60), np.zeros((2, 6)),
                               vmin=0, vmax=1, cmap=fs.colormap(fs.SEQUENTIAL),
                               transform=ccrs.PlateCarree())
    fs.colorbar(artist, ax=ax, orientation="horizontal", shrink=0.5)
    fs.add_graticule(ax, latitudes=(-60, -30, 0, 30, 60))
    fs.add_scale_bar(ax, length_km=2000)
    return fig, ax


def test_mercator_is_only_for_maps_of_observation_locations(tmp_path, natural_earth):
    fig, _ = _mercator_map(scatter=True)
    fs.save_figure(fig, tmp_path / "locations", fs.Caption("Map."))
    assert "Mercator projection (central meridian 180°E)" in (tmp_path / "locations.txt").read_text()
    fig, ax = _mercator_map(scatter=False)
    with pytest.raises(ValueError, match="equal-area"):
        fs.save_figure(fig, tmp_path / "gridded", fs.Caption("Map."))
    fs.keep_projection(ax, "production movie map")
    fs.save_figure(fig, tmp_path / "kept", fs.Caption("Map."))


def test_elevation_contours_replace_the_preliminary_background(tmp_path, natural_earth):
    xr = pytest.importorskip("xarray")
    import cartopy.crs as ccrs

    lat, lon = np.arange(-89.5, 90, 5.0), np.arange(-179.5, 180, 5.0)
    hills = 3000 * np.exp(-((lat[:, None] - 72) / 8) ** 2 - ((lon[None] + 40) / 15) ** 2)
    elevation = xr.DataArray(hills, {"lat": lat, "lon": lon}, ("lat", "lon"),
                             attrs={"source": "Test DEM (2022)"})
    fig = fs.new_figure("intermediate")
    ax = fig.add_subplot(1, 1, 1, projection=fs.cartopy_projection("northern_hemisphere"))
    ax.set_extent([-180, 180, 30, 90], ccrs.PlateCarree())
    fs.add_map_background(ax, elevation)
    fs.add_graticule(ax)
    fs.add_scale_bar(ax)
    fs.save_figure(fig, tmp_path / "etopo", fs.Caption("Map."))
    text = (tmp_path / "etopo.txt").read_text()
    assert "surface elevation (0 m, thicker, and 500, 1000, 2000, 3000 m) from Test DEM (2022)" in text
    assert "preliminary" not in text
