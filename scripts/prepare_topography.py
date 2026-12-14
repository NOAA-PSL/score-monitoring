#!/usr/bin/env python

"""Prepare the ETOPO 2022 surface elevation that the maps draw as their background.

The maps of map_sfc.py and map_soca_diags.py draw surface elevation contours
from ETOPO 2022 (NOAA NCEI, doi:10.25921/fd45-gt74) instead of stock
coastlines (figure_style.add_map_background). They read a small grid made once
by this script from the global ETOPO 2022 v1 60 arc-second ice-surface grid:

1. Download the 60 arc-second surface elevation netCDF (ETOPO 2022 v1,
   "surface" = top of the ice sheets) from NOAA NCEI, e.g.
   https://www.ngdc.noaa.gov/thredds/fileServer/global/ETOPO2022/60s/60s_surface_elev_netcdf/ETOPO_2022_v1_60s_N90W180_surface.nc
   This link could not be verified when this script was written (no network);
   check the current link at
   https://www.ncei.noaa.gov/products/etopo-global-relief-model

2. Block-average it to --resolution degrees (default 0.25):

       prepare_topography.py ETOPO_2022_v1_60s_N90W180_surface.nc \\
           --output etopo2022_surface_0.25deg.nc

   The input must be the global grid: variable z(lat, lon) of 10800 x 21600
   values in metres on regular 1/60-degree coordinates. Reading it needs about
   1 GB of memory. The raw download can be deleted afterwards.

3. Name the output in the environment variable SCORE_TOPOGRAPHY of the map
   tasks (e.g. in the workflow's .env file):

       SCORE_TOPOGRAPHY = '/path/to/etopo2022_surface_0.25deg.nc'

Without SCORE_TOPOGRAPHY, or if its file is missing, the maps draw
figure_style's preliminary Natural Earth background, labeled as such in their
captions, and warn once per process.
"""

import argparse
import os
import warnings

import numpy as np

import figure_style

TOPOGRAPHY_VARIABLE = "SCORE_TOPOGRAPHY"
ETOPO_SHAPE = (10800, 21600)  # (lat, lon) of the global 60 arc-second grid
ETOPO_STEP = 1 / 60  # degrees
METRES = {"m", "meter", "meters", "metre", "metres"}


def open_surface(ds):
    """The ETOPO 2022 60 arc-second surface elevation ``z`` of ``ds``, checked."""
    surface = ds["z"]
    if surface.dims != ("lat", "lon") or surface.shape != ETOPO_SHAPE:
        raise ValueError(
            f"expected the global ETOPO 2022 60 arc-second grid z(lat, lon) of shape "
            f"{ETOPO_SHAPE}, got z{surface.dims} of shape {surface.shape}"
        )
    if surface.attrs.get("units") not in METRES:
        raise ValueError(f"expected elevation in metres, got units {surface.attrs.get('units')!r}")
    for axis, span in (("lat", 180), ("lon", 360)):
        values = surface[axis].values
        steps = np.diff(values)
        if not (np.allclose(steps, ETOPO_STEP) or np.allclose(steps, -ETOPO_STEP)):
            raise ValueError(f"{axis} is not a regular {ETOPO_STEP:.6g}-degree grid")
        if not np.isclose(np.ptp(values) + ETOPO_STEP, span):
            raise ValueError(f"{axis} does not span {span} degrees")
    return surface


def coarsen(elevation, resolution):
    """Block means of ``elevation`` over squares of about ``resolution`` degrees."""
    step = float(abs(elevation["lat"][1] - elevation["lat"][0]))
    factor = max(1, round(resolution / step))
    return elevation.coarsen(lat=factor, lon=factor, boundary="trim").mean()


def prepare(source, output, resolution=0.25):
    """Write the elevation of ETOPO 2022 file ``source``, coarsened, to netCDF ``output``."""
    import xarray as xr

    with xr.open_dataset(source) as ds:
        elevation = coarsen(open_surface(ds), resolution).astype("float32")
    elevation.attrs = {
        "long_name": "surface elevation (top of the ice sheets)",
        "units": "m",
        "source": figure_style.ETOPO_REFERENCE,
        "comment": f"block means of the 60 arc-second grid over {resolution:g}-degree squares",
    }
    elevation["lat"].attrs = {"units": "degrees_north"}
    elevation["lon"].attrs = {"units": "degrees_east"}
    elevation.to_dataset(name="z").to_netcdf(output)
    return elevation


_topography = {}  # elevation (or None) by path, read once per process


def load_topography(path=None):
    """The surface elevation (m) prepared by this script and named by $SCORE_TOPOGRAPHY.

    Read once per process. Returns None, with a warning (once), if the variable
    is unset or names a missing file: figure_style.add_map_background then draws
    the labeled preliminary Natural Earth background.
    """
    path = path or os.environ.get(TOPOGRAPHY_VARIABLE, "")
    if path not in _topography:
        _topography[path] = _read_topography(path)
    return _topography[path]


def _read_topography(path):
    if not path or not os.path.isfile(path):
        problem = "is not set" if not path else f"names a missing file ({path})"
        warnings.warn(
            f"{TOPOGRAPHY_VARIABLE} {problem}: maps get the preliminary Natural Earth "
            "background instead of ETOPO 2022 elevation contours (see prepare_topography.py)",
            stacklevel=4,
        )
        return None
    import xarray as xr

    with xr.open_dataset(path) as ds:
        elevation = ds["z"].load()
    if (
        elevation.dims != ("lat", "lon")
        or elevation.attrs.get("units") not in METRES
        or elevation.attrs.get("source") != figure_style.ETOPO_REFERENCE
    ):
        raise ValueError(
            f"{path} is not a surface elevation grid from prepare_topography.py: need z(lat, lon) "
            f"in m with source {figure_style.ETOPO_REFERENCE!r}"
        )
    return elevation


def map_topography(ax, margin=1.0):
    """load_topography() cut to the latitudes of map ``ax`` (plus ``margin`` degrees), or None.

    Call after the map extent is set; the cut makes the contours quicker to draw.
    """
    elevation = load_topography()
    if elevation is None:
        return None
    import cartopy.crs as ccrs

    south, north = ax.get_extent(ccrs.PlateCarree())[2:]
    lat = elevation["lat"].values
    return elevation.isel(lat=np.flatnonzero((lat >= south - margin) & (lat <= north + margin)))


def main(argv=None):
    parser = argparse.ArgumentParser(
        description="Block-average the global ETOPO 2022 60 arc-second surface elevation "
        "for the map backgrounds (SCORE_TOPOGRAPHY).",
        epilog="See the module docstring for the download link.",
    )
    parser.add_argument("source", help="ETOPO 2022 v1 60 arc-second surface elevation netCDF")
    parser.add_argument("--output", required=True, help="netCDF file to write")
    parser.add_argument("--resolution", type=float, default=0.25,
                        help="grid spacing of the output in degrees (default: 0.25)")
    args = parser.parse_args(argv)
    elevation = prepare(args.source, args.output, args.resolution)
    print(f"wrote {args.output}: z{elevation.dims} {elevation.shape}; "
          f"set {TOPOGRAPHY_VARIABLE}={os.path.abspath(args.output)}")


if __name__ == "__main__":
    main()
