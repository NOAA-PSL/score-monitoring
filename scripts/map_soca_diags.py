#!/usr/bin/env python

"""Script to download data from an S3 bucket, process it and render  maps.

The maps of the SOCA observation-minus-background (O − B) follow
figure_style: observation locations on Mercator maps (polar sea ice maps on
NSIDC EASE-Grid 2.0), ETOPO 2022 elevation contours as background
(prepare_topography.py, $SCORE_TOPOGRAPHY), labeled gridlines, a scale bar,
colorCET colour maps, AMS widths, and a caption (.txt) and PDF next to each
PNG. The surface maps of the sst_* files are movie frames, drawn with the dark
theme.
"""

import re
import sys
from datetime import datetime
from dotenv import load_dotenv
import os
import pathlib
import pandas as pd

import boto3
from botocore import UNSIGNED
from botocore.client import Config
from botocore.errorfactory import ClientError
import cartopy.crs as ccrs
from matplotlib import pyplot as plt
from netCDF4 import Dataset
import numpy as np
from matplotlib.colors import BoundaryNorm

import figure_style
import prepare_topography

NETCDF_FILL_VALUE = 9.969209968386869e+36

MEAN_SLP = 101325 # Pa
EARTH_RADIUS = 6.37 * 10**6 # meters

# Ocean maps of observation locations: Mercator, without the polar caps.
MERCATOR = ccrs.Mercator(central_longitude=200)
MERCATOR_EXTENT = [-180, 180, -80, 80]
# Surface maps ({base_name}_{datetime}_sfc.png) of the diagnostics files whose
# names start with this feed a movie, so they are drawn with the dark theme.
MOVIE_FRAME_PREFIX = 'sst_'
# AMS width and height (in) of the maps.
SURFACE_SIZE = ('full', 4.75)
POLAR_SIZE = ('intermediate', 5.0)
DEPTH_SIZE = ('full', 5.75)


def add_map_furniture(ax, latitudes, scale_km, scale_where, dark=False):
    """Background, labeled graticule and scale bar of map ``ax``.

    ETOPO 2022 elevation contours ($SCORE_TOPOGRAPHY), else the preliminary
    Natural Earth background; gridlines at ``latitudes``; a ``scale_km`` scale
    bar at axes fraction ``scale_where``. Call after setting the extent.
    """
    elevation = prepare_topography.map_topography(ax)
    if dark:
        figure_style.add_map_background(ax, elevation, land=figure_style.LAND,
                                        coast=figure_style.COAST)
        lines = figure_style.add_graticule(ax, latitudes=latitudes, color=figure_style.MUTED)
        figure_style.add_scale_bar(ax, scale_km, scale_where, color=figure_style.TEXT)
    else:
        figure_style.add_map_background(ax, elevation)
        lines = figure_style.add_graticule(ax, latitudes=latitudes)
        figure_style.add_scale_bar(ax, scale_km, scale_where)
    if not figure_style.is_polar(ax.projection):
        # one label per line: meridians at the bottom, latitudes on the left
        lines.top_labels = lines.right_labels = False
    return lines


def variable_units(rootgrp, var):
    """Units of SOCA variable ``var`` (attribute of its ombg or ObsValue variable), typeset
    with negative exponents; '' if unknown or dimensionless."""
    for group in ('ombg', 'ObsValue'):
        variables = rootgrp.groups[group].variables if group in rootgrp.groups else {}
        units = getattr(variables[var], 'units', None) if var in variables else None
        if units not in (None, '', '1'):
            return figure_style.units(units)
    return ''


def plain_units(units):
    """``units`` from variable_units with Unicode superscripts instead of mathtext, for captions."""
    superscripts = str.maketrans('-0123456789', '⁻⁰¹²³⁴⁵⁶⁷⁸⁹')
    return re.sub(r'\$\^\{(-?\d+)\}\$', lambda match: match.group(1).translate(superscripts),
                  units)


def experiment():
    """The monitored experiment, for captions."""
    name = os.getenv('EXPERIMENT_NAME')
    return f'experiment {name}' if name else 'the monitored experiment'


def arrows_text(cbar):
    """Caption sentence on the colorbar arrows (figure_style.colorbar) that mark clipped data."""
    return {
        'neither': '',
        'min': ' The arrow on the colorbar marks values below its range.',
        'max': ' The arrow on the colorbar marks values above its range.',
        'both': ' The arrows on the colorbar mark values beyond its range.',
    }[cbar.extend]


def blank_panel(ax, text):
    """Replace map panel ``ax`` of an empty depth bin by a note ``text``."""
    fig = ax.figure
    spec = ax.get_subplotspec()
    fig.delaxes(ax)
    note = fig.add_subplot(spec)
    note.set_axis_off()
    note.text(0.5, 0.5, text, ha='center', va='center', transform=note.transAxes)
    return note

class SurfaceMapper(object):
    """Handles retrieval, processing, and visualization of SOCA diags.
    """
    def __init__(self, input_cycle, input_env):
        """
        Args:
            input_cycle (str): Cycle time in YYYYMMDDTHH format.
            input_env (str): Path to .env file relative to script's parent directory.
            integrate (bool): Whether to accumulate running totals across cycles.
        """
        load_dotenv(os.path.join(pathlib.Path(__file__).parent.parent.resolve(), input_env))

        self.initial_cycle_point = os.getenv("CYLC_WORKFLOW_INITIAL_CYCLE_POINT")
        self.work_dir = os.getenv('CYLC_TASK_WORK_DIR')
        self.share_dir = os.getenv('CYLC_WORKFLOW_SHARE_DIR')
        
        self.parse_datetime(input_cycle)
        self.get_bucket()

    def parse_datetime(self, input_cycle):
        """Parse and store input cycle datetime information.
        """
        self.datetime_obj = datetime.strptime(input_cycle, "%Y%m%dT%H")
        self.datetime_str = self.datetime_obj.strftime("%Y%m%d%H")
        self.cycle_str = self.datetime_obj.strftime("%Y-%m-%d %H:%M:%S")
        self.initial_cycle_point_datetime_obj = datetime.strptime(self.initial_cycle_point, "%Y%m%dT%H")
        self.initial_cycle_point_str = self.initial_cycle_point_datetime_obj.strftime("%Y-%m-%d %H:%M:%S")
    
    def get_bucket(self):
        """Initialize an S3 bucket resource using credentials from environment or unsigned access.
        """
        aws_access_key_id = os.getenv('AWS_ACCESS_KEY_ID')
        aws_secret_access_key = os.getenv('AWS_SECRET_ACCESS_KEY')
        
        if aws_access_key_id == '' or aws_access_key_id == None:
            # move forward with unsigned request
            s3_config_signature_version = UNSIGNED
        else:
            s3_config_signature_version = 's3v4'

        s3 = boto3.resource(
            's3',
            aws_access_key_id=aws_access_key_id,    
            aws_secret_access_key=aws_secret_access_key, 
            config=Config(signature_version=s3_config_signature_version)
        )

        self.bucket = s3.Bucket(os.getenv('STORAGE_LOCATION_BUCKET'))

    # def download_output_files(self, soca_diags_file_names):
    def download_output_files(self, soca_diags_file_names=None):
        """Download files from the S3 bucket to the working directory.
        """
        soca_diags_key = os.getenv('SOCA_DIAGS_KEY') 

        if soca_diags_key == '' or soca_diags_key == None:
            prefix = self.datetime_obj.strftime(os.getenv('STORAGE_LOCATION_KEY') + "/")
        else:
            prefix = self.datetime_obj.strftime(os.getenv('STORAGE_LOCATION_KEY') + "/" + soca_diags_key + "/")

        self.dest_file_path = list()
        
        # -----------------------------
        # NEW: auto-discover files if not provided
        # -----------------------------
        if soca_diags_file_names is None:
            soca_diags_file_names = [
                os.path.basename(obj.key)
                for obj in self.bucket.objects.filter(Prefix=prefix)
                if obj.key.endswith((".nc", ".nc4"))
            ]

            soca_diags_file_names.sort()

        self.dest_file_path = []

        for target_file_name_idx, target_file_name in enumerate(soca_diags_file_names):
            dest_path = os.path.join(self.work_dir, target_file_name)
            self.dest_file_path.append(dest_path)

            try:
                self.bucket.download_file(prefix + target_file_name, dest_path)

            except ClientError as err:
                error_code = err.response["Error"]["Code"]

                if error_code in ["404", "NoSuchKey", "NotFound"]:
                    print(f"WARNING: {target_file_name} not found at {prefix}")
                    continue

                print(err)
                raise err

    def depth_caption(self, var, base_name, file_name, statistic, fixed_limit, units, cbar):
        """Caption of the maps of the O − B mean or standard deviation (``statistic``) by depth."""
        bounds = cbar.norm.boundaries
        units_text = f" {plain_units(units)}" if units else ""
        if statistic == 'mean':
            what, how = 'Mean', 'the mean'
            automatic = 'largest absolute location means'
        else:
            what, how = 'Standard deviation', 'the sample standard deviation (N − 1)'
            automatic = 'largest location standard deviations'
        limits = ('fixed limits' if fixed_limit
                  else f'the 95th percentile of the {automatic} of the bins')
        single = ('; locations with a single observation have no standard deviation and are not '
                  'drawn' if statistic == 'std' else '')
        return figure_style.Caption(
            summary=(f"{what} of the observation minus background (O − B) of {var} at the "
                     f"locations of the {base_name} observations, cycle {self.cycle_str} UTC, in "
                     "four depth bins: 1–10 m (top left), 10–100 m (top right), 100–500 m "
                     "(bottom left) and 500 m and deeper (bottom right)."),
            details=(f"A location is a distinct longitude–latitude pair. Colors in "
                     f"{len(bounds) - 1} bins from {figure_style.signed(bounds[0], '.3g')} to "
                     f"{bounds[-1]:.3g}{units_text} ({limits}).{arrows_text(cbar)} Panels of "
                     "depth bins without observations say so; observations shallower than 1 m "
                     "are not shown."),
            statistics=(f"Each dot is {how} of O − B over the observations at the location and "
                        "in the depth bin that passed quality control (EffectiveQC0 = 0)"
                        f"{single}. Panel titles give the largest and smallest {statistic} of "
                        "each bin."),
            data=f"Data: SOCA diagnostics file {file_name} of {experiment()}.",
        )

    def map_soca_obs(self, soca_obs_dir='soca_diags_mapper', max_size=100):
        """ figure mapper function

        Maps O − B at the observation locations of each SOCA diagnostics file:
        files without depth get a surface map per variable (the sst_* ones are
        dark movie frames), files with depth maps of the mean and standard
        deviation in depth bins.
        """
        soca_obs_path = pathlib.Path(self.work_dir).parent / soca_obs_dir
        soca_diag_files = list(soca_obs_path.glob('*.nc')) + list(soca_obs_path.glob('*.nc4'))
        
        ## parameters for depth binning and colorbar limits
        depth_bins = [
            ("1–10 m", (1,10)),
            ("10–100 m", (10,100)),
            ("100–500 m", (100,500)),
            ("500+ m", (500,np.inf)),
        ]
        sfc_colorbar_limits = {
            "seaIceFraction": 0.5,
            "absoluteDynamicTopography": 0.5,
            "seaSurfaceTemperature": 1.0,
        }
        depth_T_colorbar_limits = {
            "mean": 1,
            "std": 0.5,
        }
        depth_s_colorbar_limits = {
            "mean": 0.5,
            "std": 0.25,
        }



        
        soca_obs_exist = bool(soca_diag_files)
        if not soca_obs_exist:
            print(f"No SOCA diagnostic files found in {soca_obs_path}")
            return  # or skip processing
        
        ## loop through files
        for soca_diag_file in soca_diag_files:
            print(soca_diag_file.name)
            rootgrp = Dataset(soca_diag_file)
            
            try:
            
                meta_grp = rootgrp.groups['MetaData']
                ombg_grp = rootgrp.groups['ombg']
                # obsvalue_grp = rootgrp.groups['ObsValue']
                effectiveQC0_grp = rootgrp.groups['EffectiveQC0']

                lats = meta_grp.variables['latitude'][:]
                lons = meta_grp.variables['longitude'][:]
                has_depth = 'depth' in meta_grp.variables
            except KeyError:
                continue
            if not has_depth:
                print(f"{soca_diag_file.name}: no depth variable → plotting surface map")
    
            depths = meta_grp.variables['depth'][:] if has_depth else None

            ## loop through variables in ombg group 
            valid_geo = np.isfinite(lons) & np.isfinite(lats)
            for var, ombg in ombg_grp.variables.items():
                print(var)
                # obsvals = obsvalue_grp[var][:] + 273.15 if var=='waterTemperature' else obsvalue_grp[var][:]
                ombg_vals = ombg[:]
                effQC0_vals = effectiveQC0_grp[var][:]
                ombg_arr = np.where(effQC0_vals==0, ombg_vals, np.nan)
                
                try:
                    print(var, "RAW min/max:", np.nanmin(ombg_vals[valid_geo]), np.nanmax(ombg_vals[valid_geo]))
                    print(var, "QC min/max:", np.nanmin(ombg_arr[valid_geo]), np.nanmax(ombg_arr[valid_geo]))
                except ValueError:
                    continue
                # relative_errs = (-1 * ombg[:]) / obsvals

                # =========================================================
                # CASE 1: NO DEPTH → SIMPLE SCATTER
                # =========================================================
                if not has_depth:
                    base_name = soca_diag_file.stem
                    # the sst_*_sfc.png maps are movie frames: dark theme
                    dark = base_name.startswith(MOVIE_FRAME_PREFIX)
                    ## determine projection based on variable type and hemisphere 
                    if var == 'seaIceFraction':
                        ## determine hermisphere based on latitude (mean)
                        lat_mean = np.nanmean(lats[valid_geo])
                        if lat_mean >= 0:
                            hemisphere = "NH"
                        else:
                            hemisphere = "SH"

                        ## polar maps use NSIDC EASE-Grid 2.0 of the hemisphere
                        if hemisphere == "NH":
                            projection = figure_style.cartopy_projection('northern_hemisphere')
                        elif hemisphere == "SH":
                            projection = figure_style.cartopy_projection('southern_hemisphere')
                        size = POLAR_SIZE
                    else:
                        projection = MERCATOR
                        size = SURFACE_SIZE
                    fig = figure_style.new_figure(size[0], height=size[1], dark=dark)
                    ax = fig.add_subplot(1, 1, 1, projection=projection)

                ## plotting parameters and styling
                    markersize=2
                    if var == 'seaIceFraction':
                        if hemisphere == "NH":
                            ax.set_extent([-180, 180, 45, 90], ccrs.PlateCarree())
                            latitudes = (60, 75)
                        elif hemisphere == "SH":
                            ax.set_extent([-180, 180, -90, -45], ccrs.PlateCarree())
                            latitudes = (-75, -60)
                        add_map_furniture(ax, latitudes, 1000, (0.05, 0.05), dark)
                    else:
                        ax.set_extent(MERCATOR_EXTENT, ccrs.PlateCarree())
                        add_map_furniture(ax, (-60, -30, 0, 30, 60), 2000, (0.5, 0.3), dark)

                    if var in sfc_colorbar_limits:
                        limit = sfc_colorbar_limits[var]
                        limit_text = 'a fixed limit'
                    else:
                        print('the var is not in the predefined colorbar limits list, using automatic limit')
                        limit = np.percentile(np.abs(ombg_arr[valid_geo]), 95)
                        limit_text = 'the 95th percentile of |O − B|'

                    nlevels = 21  # odd number so 0 sits in center
                    bounds = np.linspace(-limit, limit, nlevels)
                    cmap = figure_style.colormap(figure_style.DIVERGING)
                    norm = BoundaryNorm(
                        bounds,
                        ncolors=cmap.N,
                        clip=False
                    )

                    sc = ax.scatter(
                        lons[valid_geo],
                        lats[valid_geo],
                        c=ombg_arr[valid_geo],
                        s=markersize,
                        cmap=cmap,
                        norm=norm,
                        transform=ccrs.PlateCarree()
                    )
                    ## put the max and min values in the title for quick reference (after QC filtering)
                    vmin=np.nanmin(ombg_arr[valid_geo])
                    vmax=np.nanmax(ombg_arr[valid_geo])
                    ax.set_title(figure_style.wrap(
                        f"{base_name}, {self.datetime_str} (max: {vmax:.2f}, min: {vmin:.2f}), OmB",
                        0.75 * fig.get_figwidth()))
                    units = variable_units(rootgrp, var)
                    cbar = figure_style.colorbar(sc, ax=ax, orientation="horizontal",
                                shrink=0.6,
                                pad=0.02, fraction=0.05)
                    cbar.set_ticks(np.linspace(-limit, limit, 5))
                    cbar.set_label(f"Obs − Background ({units})" if units else "Obs − Background")

                    outfile = os.path.join(
                        self.work_dir,
                        f"{base_name}_{self.datetime_str}_sfc.png"
                    )

                    units_text = f" {plain_units(units)}" if units else ""
                    caption = figure_style.Caption(
                        summary=(f"Observation minus background (O − B) of {var} at the "
                                 f"locations of the {base_name} observations, cycle "
                                 f"{self.cycle_str} UTC."),
                        details=(f"Observations that passed quality control (EffectiveQC0 = 0) "
                                 f"are colored in {nlevels - 1} bins from −{limit:.3g} to "
                                 f"{limit:.3g}{units_text} ({limit_text})."
                                 f"{arrows_text(cbar)}"),
                        statistics=(f"The title gives the largest and smallest O − B of the "
                                    f"{np.isfinite(ombg_arr[valid_geo]).sum()} "
                                    "quality-controlled observations."),
                        data=f"Data: SOCA diagnostics file {soca_diag_file.name} of {experiment()}.",
                    )
                    figure_style.save_figure(fig, outfile, caption, allow_title=True,
                                             statistics=True)
                    plt.close(fig)

                    continue  # IMPORTANT: skip depth logic (things below are skipped if no depth variable)
                # =========================================================
                # CASE 2: DEPTH EXISTS → BIN + MEAN/STD
                # =========================================================
                else:
                    markersize = 15
                    # observation locations: Mercator maps, light theme (not movie frames)
                    fig_mean = figure_style.new_figure(DEPTH_SIZE[0], height=DEPTH_SIZE[1])
                    axes_mean = fig_mean.subplots(
                        2, 2,
                        subplot_kw={"projection": MERCATOR}
                    )
                    fig_std = figure_style.new_figure(DEPTH_SIZE[0], height=DEPTH_SIZE[1])
                    axes_std = fig_std.subplots(
                        2, 2,
                        subplot_kw={"projection": MERCATOR}
                    )

                    axes_mean = axes_mean.flatten()
                    axes_std = axes_std.flatten()

                    has_any_depth_data = False


                    all_mean_max_vals = []
                    all_std_max_vals = []
                    depth_results = []

                    for (label, (zmin, zmax)) in depth_bins:

                        # -------------------------
                        # depth mask
                        # -------------------------
                        depth_mask = (
                            (depths >= zmin) &
                            (depths < zmax) &
                            valid_geo
                        )

                        if not np.any(depth_mask):
                            depth_results.append((label, None))
                            print(f"{soca_diag_file.name}, {var}, {label}: no valid data in this depth range → skipping this subplot")
                            continue
                        has_any_depth_data = True


                        df = pd.DataFrame({
                            "lon": lons[depth_mask],
                            "lat": lats[depth_mask],
                            "ombg": ombg_arr[depth_mask]
                        })

                        ## calculate mean and std
                        agg = df.groupby(["lon", "lat"]).agg(
                            mean_ombg=("ombg", "mean"),
                            std_ombg=("ombg", "std"),
                            nobs=("ombg", "size")
                        ).reset_index()

                        ### save the agg results for this depth bin to use in plotting loop below,
                        # and also to calculate global colorbar limits across all subplots
                        depth_results.append((label, agg))
                        
                        if agg["mean_ombg"].notna().any():
                            all_mean_max_vals.append(np.nanmax(np.abs(agg["mean_ombg"])))
                        if agg["std_ombg"].notna().any():
                            all_std_max_vals.append(np.nanmax(agg["std_ombg"]))


                    
                    ### before plotting 4 subplots
                    ### calculated the shared plot colorbar limits based on global min/max across subplots
                    if len(all_mean_max_vals) == 0 or len(all_std_max_vals) == 0:
                        print(f"{soca_diag_file.name}, {var}: no depth data in any bin")
                        plt.close(fig_mean)
                        plt.close(fig_std)
                        continue

                    if var == 'waterTemperature':
                        limit_mean = depth_T_colorbar_limits['mean']
                        limit_std = depth_T_colorbar_limits['std']
                    elif var == 'salinity':
                        limit_mean = depth_s_colorbar_limits['mean']
                        limit_std = depth_s_colorbar_limits['std']
                    else:
                        print('Depth figs: the var is not in the predefined waterTemperature limits list, using automatic limit')
                        limit_mean = np.percentile(np.abs(all_mean_max_vals), 95)
                        limit_std = np.percentile(np.abs(all_std_max_vals), 95)
                        
                    nlevels = 21
                    cmap_mean = figure_style.colormap(figure_style.DIVERGING)
                    bound_mean = np.linspace(-limit_mean, limit_mean, nlevels)
                    norm_mean = BoundaryNorm(
                        bound_mean,
                        ncolors=cmap_mean.N,
                        clip=False
                    )
                    
                    cmap_std = figure_style.colormap(figure_style.SEQUENTIAL)
                    bound_std = np.linspace(0, limit_std, nlevels)
                    norm_std = BoundaryNorm(
                        bound_std,
                        ncolors=cmap_std.N,
                        clip=False
                    )
                    ## plotting loop for each depth bin subplot
                    maps_mean, maps_std = [], []
                    for i, ((ax_mean, ax_std), (label, agg)) in enumerate(zip(zip(axes_mean, axes_std), depth_results)):
                        if agg is None:
                            # maps mark observation locations, so a bin without any gets a note
                            blank_panel(ax_mean, f"{label}: no data")
                            blank_panel(ax_std, f"{label}: no data")
                            continue

                        # -------------------------
                        # map styling
                        # -------------------------
                        for ax in [ax_mean, ax_std]:
                            ax.set_extent(MERCATOR_EXTENT, ccrs.PlateCarree())
                            add_map_furniture(ax, figure_style.GLOBAL_LATITUDES, 5000, (0.5, 0.3))
                        maps_mean.append(ax_mean)
                        maps_std.append(ax_std)


                        # -------------------------
                        # MEAN PLOT
                        # -------------------------
                        sc_mean = ax_mean.scatter(
                            agg["lon"], agg["lat"],
                            c=agg["mean_ombg"],
                            s=markersize,
                            cmap=cmap_mean,
                            norm=norm_mean,
                            transform=ccrs.PlateCarree()
                        )
                        if agg["mean_ombg"].notna().any():
                            vmin_mean=np.nanmin(agg["mean_ombg"])
                            vmax_mean=np.nanmax(agg["mean_ombg"])
                        else:
                            vmin_mean, vmax_mean = np.nan, np.nan
                        ax_mean.set_title(label + f" (max: {vmax_mean:.2f}, min: {vmin_mean:.2f})")

                        # -------------------------
                        # STD PLOT
                        # -------------------------
                        sc_std = ax_std.scatter(
                            agg["lon"], agg["lat"],
                            c=agg["std_ombg"],
                            s=markersize,
                            cmap=cmap_std,
                            norm=norm_std,
                            transform=ccrs.PlateCarree()
                        )
                        if agg["std_ombg"].notna().any():
                            vmin_std = np.nanmin(agg["std_ombg"])
                            vmax_std = np.nanmax(agg["std_ombg"])
                        else:
                            vmin_std, vmax_std = np.nan, np.nan
                        ax_std.set_title(label + f" (max: {vmax_std:.2f}, min: {vmin_std:.2f})")



                
                    # =========================================================
                    # SAVE OUTPUTS
                    # =========================================================

                    base_name = soca_diag_file.stem
                    if not has_any_depth_data:
                        print(f"{soca_diag_file.name}: no valid depth data")
                        plt.close(fig_mean)
                        plt.close(fig_std)
                        continue

                    # the arrows of the shared colorbars mark data clipped in any panel
                    plotted = [agg for _, agg in depth_results if agg is not None]
                    units = variable_units(rootgrp, var)
                    units_label = f" ({units})" if units else ""
                    cbar_mean = figure_style.colorbar(
                                    sc_mean, values=pd.concat([agg["mean_ombg"] for agg in plotted]),
                                    ax=maps_mean,
                                    orientation="horizontal",
                                    shrink=0.6,
                                    pad=0.02, fraction=0.05)
                    cbar_mean.set_ticks(np.linspace(-limit_mean, limit_mean, 5))
                    cbar_mean.set_label(f"Mean (Obs − Background){units_label}")

                    cbar_std = figure_style.colorbar(
                                    sc_std, values=pd.concat([agg["std_ombg"] for agg in plotted]),
                                    ax=maps_std,
                                    orientation="horizontal",
                                    shrink=0.6,
                                    pad=0.02, fraction=0.05)
                    cbar_std.set_ticks(np.linspace(0, limit_std, 5))
                    cbar_std.set_label(f"Std (Obs − Background){units_label}")

                    title_width = fig_mean.get_figwidth()
                    fig_mean.suptitle(figure_style.wrap(
                        f"{var}, {base_name}, {self.datetime_str}, Mean OmB", title_width))
                    fig_std.suptitle(figure_style.wrap(
                        f"{var}, {base_name}, {self.datetime_str}, Std OmB", title_width))

                    for fig, cbar, statistic in ((fig_mean, cbar_mean, 'mean'),
                                                 (fig_std, cbar_std, 'std')):
                        figure_style.save_figure(
                            fig,
                            os.path.join(self.work_dir,
                                         f"{base_name}_{self.datetime_str}_Depth_{statistic}.png"),
                            self.depth_caption(var, base_name, soca_diag_file.name, statistic,
                                               var in ('waterTemperature', 'salinity'),
                                               units, cbar),
                            allow_title=True, statistics=True)

                    plt.close(fig_mean)
                    plt.close(fig_std)
                rootgrp.close()        

                
def run():
    """Run the SurfaceMapper with command-line arguments.
    """
    surface_mapper = SurfaceMapper(sys.argv[1], sys.argv[2])
    
    # for plotting all diags downloaded during score-hv/score-db harvesting
    # surface_mapper.map_soca_obs(soca_obs_dir='store_data_soca_obsfit')
    
    surface_mapper.download_output_files()
    surface_mapper.map_soca_obs(soca_obs_dir='soca_diags_mapper')

def main():
    """Main entry point.
    """
    run()

if __name__=='__main__':
    main()
