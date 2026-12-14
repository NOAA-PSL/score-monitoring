#!/usr/bin/env python

"""Script to download FV3 surface data from an S3 bucket, process it,
optionally accumulate averages, and render surface radiation maps.

The maps follow figure_style: AMS widths, colorCET colour maps, ETOPO 2022
elevation contours as background (prepare_topography.py, $SCORE_TOPOGRAPHY),
labeled gridlines, a scale bar, and a caption (.txt) and PDF next to each PNG.
The per-cycle maps in the task work directory are movie frames, drawn with the
dark theme; the summary maps in the share directory are light. As production
movie maps they keep their projections (Mercator, polar Lambert azimuthal
equal-area, Equal Earth) and extents.
"""

import sys
import shutil
from datetime import datetime
from datetime import timedelta
from dotenv import load_dotenv
import os
import pathlib
import subprocess

import boto3
from botocore import UNSIGNED
from botocore.client import Config
from botocore.errorfactory import ClientError
import cartopy.crs as ccrs
from matplotlib import pyplot as plt
from matplotlib import patheffects
from matplotlib.colors import ListedColormap
from netCDF4 import Dataset
import cftime
import numpy as np
import xarray as xr
from pyproj import CRS
from pyproj import Transformer

import figure_style
import prepare_topography

NETCDF_FILL_VALUE = 9.969209968386869e+36

MEAN_SLP = 101325 # Pa
EARTH_RADIUS = 6.37 * 10**6 # meters
SHARE_DATA_FILE = 'fv3sfc.nc'
APPEND_FILE_BASE = 'fv3.nc'

import xarray as xr
import numpy as np
from pyproj import CRS, Transformer

NETCDF_FILL_VALUE = 9.969209968386869e+36

# The production movie maps keep their established projections.
KEPT_PROJECTION = 'production movie map (fv3gfs_sfc_mapper)'
# AMS width and height (in) of each kind of map; movie frames keep one size.
MERCATOR_SIZE = ('full', 5.5)
EQUAL_EARTH_SIZE = ('full', 4.0)  # with a colorbar below
POLAR_SIZE = ('intermediate', 4.0)  # with a colorbar on the right
# Graticule latitudes (evenly spaced, each labeled), scale bar length (km) and
# scale bar place (axes fraction, over ocean) of each kind of map.
MERCATOR_GRID = ((-60, -30, 0, 30, 60), 2000, (0.55, 0.3))
EQUAL_EARTH_GRID = (figure_style.GLOBAL_LATITUDES, 2000, (0.6, 0.25))
NORTH_GRID = ((60, 75), 1000, (0.05, 0.05))
SOUTH_GRID = ((-75, -60), 1000, (0.05, 0.05))


def colormap(name, dark=False):
    """colorCET colormap ``name``; on dark movie frames without its darkest fifth,
    so that the lowest values stand out from the dark background."""
    cmap = figure_style.colormap(name)
    if not dark:
        return cmap
    return ListedColormap(cmap(np.linspace(0.2, 1, 256)), name=f'cet_{name}_dark')


def new_map(size, projection, dark=False):
    """A map axes on a new figure of AMS ``size`` (width name, height in inches)."""
    fig = figure_style.new_figure(size[0], height=size[1], dark=dark)
    return fig.add_subplot(1, 1, 1, projection=projection)


def add_map_furniture(ax, grid, dark=False):
    """Background, labeled graticule and scale bar of a production map.

    ETOPO 2022 elevation contours ($SCORE_TOPOGRAPHY), else the preliminary
    Natural Earth background; gridlines at the latitudes of ``grid`` and its
    scale bar, outlined in the map's background colour so that it shows on any
    data. The map keeps its projection. Call after setting the extent.
    """
    latitudes, scale_km, scale_where = grid
    figure_style.keep_projection(ax, KEPT_PROJECTION)
    elevation = prepare_topography.map_topography(ax)
    if dark:
        figure_style.add_map_background(ax, elevation, land=figure_style.LAND,
                                        coast=figure_style.COAST)
        lines = figure_style.add_graticule(ax, latitudes=latitudes, color=figure_style.MUTED)
    else:
        figure_style.add_map_background(ax, elevation)
        lines = figure_style.add_graticule(ax, latitudes=latitudes)
    furniture = set(ax.get_children())
    figure_style.add_scale_bar(ax, scale_km, scale_where,
                               color=figure_style.TEXT if dark else figure_style.CU['black'])
    for artist in set(ax.get_children()) - furniture:
        artist.set_path_effects([patheffects.withStroke(linewidth=2.5,
                                                        foreground=ax.get_facecolor())])
    if not figure_style.is_polar(ax.projection):
        # one label per line: meridians at the bottom, latitudes on the left
        lines.top_labels = lines.right_labels = False
    return lines


def set_title(ax, text):
    """Operational title of map ``ax``, wrapped to fit."""
    ax.set_title(figure_style.wrap(text, 0.75 * ax.figure.get_figwidth()))


def save_map(ax, path, caption, statistics=False):
    """Check and save the figure of map ``ax`` (PNG at ``path``, PDF, caption), then close it."""
    figure_style.save_figure(ax.figure, path, caption, allow_title=True, statistics=statistics)
    plt.close(ax.figure)


def experiment():
    """The monitored experiment, for captions."""
    name = os.getenv('EXPERIMENT_NAME')
    return f'experiment {name}' if name else 'the monitored experiment'


def arrows_text(cbar):
    """Caption sentence on the colorbar arrows (figure_style.colorbar) that mark clipped data."""
    return {
        'neither': '',
        'min': 'The arrow on the colorbar marks values below its range.',
        'max': 'The arrow on the colorbar marks values above its range.',
        'both': 'The arrows on the colorbar mark values beyond its range.',
    }[cbar.extend]


def sea_ice_error_text(region, time_label):
    """Caption text on the sea ice cover error maps (map_sea_ice_hemi)."""
    return (
        f"Error of the {region} sea ice cover simulated by FV3, valid {time_label} UTC: FV3 "
        "sea ice concentration minus the sea ice extent field of the passive-microwave sea ice "
        "concentration climate data record (CDR), remapped to the model grid, where the model "
        "exceeds the CDR by at least 0.05. FV3 land cells, cells without CDR data and cells "
        "where both are below 0.15 (open water) are left out; cells where both exceed 0.15 "
        "count as agreement (zero error)."
    )


SUPERSCRIPTS = str.maketrans('-0123456789', '⁻⁰¹²³⁴⁵⁶⁷⁸⁹')


def watts(value):
    """``value`` W for captions, e.g. '2.08 × 10¹² W'."""
    mantissa, exponent = f'{value:.2e}'.split('e')
    return f"{float(mantissa):g} × 10{str(int(exponent)).translate(SUPERSCRIPTS)} W"


def radiation_layers(sw_max_val, luminosity_scalar, dark=False, ocean=False):
    """Caption text on the shading of map_surface (and of view_surface over ocean and ice)."""
    white = luminosity_scalar * sw_max_val
    text = (
        f"Gray shading: reflected (upward) shortwave power, from {'dark gray' if dark else 'black'} "
        f"at 0 W to white at {watts(white)} ({100 * luminosity_scalar:.0f}% of its largest value, "
        f"{watts(sw_max_val)}) and above. Where it is positive but at most 0.05% of the largest "
        "value (twilight), green to yellow (colorCET L5) shows it, and where it is zero (night), "
        "blue to magenta to yellow (colorCET L8) shows the upward longwave power, each from its "
        "smallest to its largest value."
    )
    if ocean:
        text += (
            " Over ocean and sea ice (FV3 land mask 0 and 2), reflected shortwave power between "
            "5% and 95% of the white level is shaded from dark blue to white (colorCET CBL3) and "
            "from dark cyan to white (colorCET CBTL3) instead."
        )
    return text


def generate_file4ncremap(inputfilename, outputfilename):
    """
    Generate an ncremap-ready NetCDF file from input sea ice data.
    Adds lat/lon coordinates, computes cdr_seaice_ext variable,
    and preserves fill values and masking.
    """

    # Open both main and supplementary datasets
    with xr.open_dataset(inputfilename) as main_ds, xr.open_dataset(
        inputfilename, group="cdr_supplementary") as supp_ds:

        # Extract surface type mask if available
        if "surface_type_mask" in supp_ds:
            mask = supp_ds["surface_type_mask"]
        else:
            raise KeyError("surface_type_mask not found in 'cdr_supplementary' group")

        # Define projection from CRS attributes
        crs = CRS.from_wkt(main_ds["crs"].crs_wkt)
        print("Projection CRS:", crs)
        print("Geodetic CRS:", crs.geodetic_crs)

        proj = Transformer.from_crs(crs, crs.geodetic_crs, always_xy=True)

        # Build coordinate grids
        x2d, y2d = np.meshgrid(main_ds["x"].values, main_ds["y"].values)
        x2d_masked = np.ma.masked_invalid(x2d)
        y2d_masked = np.ma.masked_invalid(y2d)

        # Convert projected coordinates to lat/lon
        lon, lat = proj.transform(x2d_masked, y2d_masked)

        # Add lat/lon variables
        main_ds["lon"] = (("y", "x"), lon)
        main_ds["lat"] = (("y", "x"), lat)

        # Assign fill values and replace NaNs
        for var in ["lat", "lon"]:
            main_ds[var].attrs["_FillValue"] = NETCDF_FILL_VALUE
            main_ds[var] = main_ds[var].fillna(NETCDF_FILL_VALUE)

        # === Compute cdr_seaice_ext ===
        conc = main_ds["cdr_seaice_conc"]
        stdev = main_ds["cdr_seaice_conc_stdev"]
        fill_value = conc.attrs.get("_FillValue", NETCDF_FILL_VALUE)

        # Apply threshold rules
        ext = xr.where(conc - 2 * stdev > 0.15, 1.0,
                       xr.where(conc + 2 * stdev < 0.15, 0.0, conc))

        # Mask out non-open-ocean (surface_type_mask != 50)
        ext = ext.where(mask < 150)

        # Replace NaNs with fill value
        ext = ext.fillna(fill_value)

        # Add new variable to dataset
        main_ds["cdr_seaice_ext"] = ext
        main_ds["cdr_seaice_ext"].attrs.update({
            "long_name": "Sea Ice Extent (thresholded concentration ±2stdev)",
            "units": "1",
            "description": "1 where (conc - 2*stdev > 0.15); 0 where (conc + 2*stdev < 0.15); conc otherwise; masked where surface_type_mask != 50",
            "_FillValue": fill_value,
        })

        # Save to output file
        main_ds.to_netcdf(outputfilename)
        print(f"Saved processed dataset to {outputfilename}")

class SurfaceMapper(object):
    """Handles retrieval, processing, accumulation, and visualization of FV3 surface radiation data.
    """
    def __init__(self, input_cycle, input_env, integrate=True,
                 sw_exposure=0.7 # 0 to 1
                 ):
        """
        Initialize the SurfaceMapper.

        Args:
            input_cycle (str): Cycle time in YYYYMMDDTHH format.
            input_env (str): Path to .env file relative to script's parent directory.
            integrate (bool): Whether to accumulate running totals across cycles.
        """
        load_dotenv(os.path.join(pathlib.Path(__file__).parent.parent.resolve(), input_env))

        self.initial_cycle_point = os.getenv("CYLC_WORKFLOW_INITIAL_CYCLE_POINT")
        self.work_dir = os.getenv('CYLC_TASK_WORK_DIR')
        self.share_dir = os.getenv('CYLC_WORKFLOW_SHARE_DIR')
        self.integrate = integrate
        self.luminosity_scalar = 1. - sw_exposure
        
        self.parse_datetime(input_cycle)
        self.get_bucket()
        self.download_output_files()
        self.process_ref_data()
        self.clean_output_files()
        
        self.total_file_path = os.path.join(self.share_dir, SHARE_DATA_FILE)
        if self.integrate:
            self.update_running_total_file(var_list=[self.sw_ave_var,
                                                     self.swd_ave_var,
                                                     self.lw_ave_var,
                                                     self.lw_ave_var_cstoa,
                                                     self.sw_ave_var_cstoa,
                                                     self.lw_ave_var_toa,
                                                     self.sw_ave_var_toa],
                                           time_var='time',
                                           append=False,
                                           )

    def parse_datetime(self, input_cycle):
        """Parse and store input cycle datetime information.
        """
        self.datetime_obj = datetime.strptime(input_cycle, "%Y%m%dT%H")
        self.datetime_str = self.datetime_obj.strftime("%Y%m%d%H")
        self.cycle_str = self.datetime_obj.strftime("%Y-%m-%d %H:%M:%S")
        self.initial_cycle_point_datetime_obj = datetime.strptime(self.initial_cycle_point, "%Y%m%dT%H")
        self.initial_cycle_point_str = self.initial_cycle_point_datetime_obj.strftime("%Y-%m-%d %H:%M:%S")

    def process_ref_data(self):
        """
        """
        if self.do_nh_sea_ice:
            self.ref_file_path_clean_nh = os.path.join(self.work_dir, 'sic_nh_ref.nc')
            generate_file4ncremap(self.ref_file_path_nh, self.ref_file_path_clean_nh)
        if self.do_sh_sea_ice:
            self.ref_file_path_clean_sh = os.path.join(self.work_dir, 'sic_sh_ref.nc')
            generate_file4ncremap(self.ref_file_path_sh, self.ref_file_path_clean_sh)
    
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

    def download_output_files(self):
        """Download surface files (e.g. flux output) from the S3 bucket to the working directory.
        """
        fv3atm_file_key = os.getenv('FV3ATM_FILE_KEY')
        fv3sfc_file_name = os.getenv('FV3SFC_FILE_NAME')
        fv3sfc_file_name1 = os.getenv('FV3SFC_FILE_NAME1')
        ref_file_name_nh = os.getenv('REF_FILE_NAME_NH')
        ref_file_name_sh = os.getenv('REF_FILE_NAME_SH')
        
        replay_offset = os.getenv('REPLAY_OFFSET')
        effective_dt = self.datetime_obj
        
        if replay_offset not in [None, '']:
            effective_dt = self.datetime_obj + timedelta(hours = int(replay_offset))

        if ref_file_name_nh is None:
            self.do_nh_sea_ice = False
        else:
            self.do_nh_sea_ice = True

        if ref_file_name_sh is None:
            self.do_sh_sea_ice = False
        else:
            self.do_sh_sea_ice = True

        if fv3atm_file_key == '' or fv3atm_file_key == None:
            prefix = effective_dt.strftime(os.getenv('STORAGE_LOCATION_KEY') + "/")
        else:
            prefix = effective_dt.strftime(os.getenv('STORAGE_LOCATION_KEY') + "/" + fv3atm_file_key + "/")

        self.dest_file_path = list()
        for fv3sfc_file_idx, fv3sfc_file in enumerate([fv3sfc_file_name, fv3sfc_file_name1]):
            target_file_name = datetime.strftime(effective_dt,
                                                 format = fv3sfc_file)
            self.dest_file_path.append(os.path.join(self.work_dir, target_file_name))
            
            try:
                self.bucket.download_file(prefix + target_file_name, self.dest_file_path[fv3sfc_file_idx])
            except ClientError as err:
                if err.response['Error']['Code'] == "404":
                    print(f"File {target_file_name} not found at {prefix}")
                    print(err)
                    raise err
                else:
                    print(err)
                    raise err

        if self.do_nh_sea_ice:
            ref_target_file_name_nh = datetime.strftime(
                effective_dt,
                format = ref_file_name_nh)

            self.ref_file_path_nh = os.path.join(self.work_dir,
                                                 ref_target_file_name_nh)

        if self.do_sh_sea_ice:
            ref_target_file_name_sh = datetime.strftime(
                effective_dt,
                format = ref_file_name_sh)

            self.ref_file_path_sh = os.path.join(self.work_dir,
                                                 ref_target_file_name_sh)

    def clean_output_files(self,
                           fv3atm_lon_var = 'grid_xt',
                           fv3atm_lat_var = 'grid_yt',
                           fv3atm_lw_var = 'ulwrf',
                           fv3atm_sw_var = 'uswrf',
                           fv3atm_sw_ave_var = 'uswrf_ave',
                           fv3atm_lw_ave_var = 'ulwrf_ave',
                           fv3atm_land_mask = 'land',
                           fv3atm_icec_var = 'icec',
                           fv3atm_icetk_var = 'icetk',
                           fv3cstoa_lw_ave_var = 'csulftoa',
                           fv3cstoa_sw_ave_var = 'csusftoa',
                           fv3toa_lw_ave_var = 'ulwrf_avetoa',
                           fv3toa_sw_ave_var = 'uswrf_avetoa',
                           fv3pwv_var = 'pwat',
                           fv3lhtfl_var = 'lhtfl_ave',
                           fv3shtfl_var = 'shtfl_ave',
                           fv3pressfc_var = 'pressfc',
                           fv3sfc_t_var = 'tmpsfc',
                           fv3atm_t2m_var = 'tmp2m',
                           fv3atm_swd_ave_var = 'dswrf_ave',
                           fv3snowcover_var = 'snowc_ave',
                           fv3snowdepth_var = 'snod',
                           fv3precip_rate_var = 'prateb_ave',
                           fv3_10m_u_wind_var = 'ugrd10m',
                           fv3_10m_v_wind_var = 'vgrd10m',
                           fv3soil_t1_var = 'soilt1',
                           fv3soil_w1_var = 'soilw1',
                           ):
        """Regrid and clean downloaded NetCDF surface files using `ncremap`.

        Args:
            fv3atm_lon_var (str): Name of longitude variable.
            fv3atm_lat_var (str): Name of latitude variable.
            fv3atm_lw_var (str): Longwave flux variable.
            fv3atm_sw_var (str): Shortwave flux variable.
            fv3atm_sw_ave_var (str): Averaged shortwave flux variable.
            fv3atm_lw_ave_var (str): Averaged longwave flux variable.
        """
        self.lon_var = fv3atm_lon_var
        self.lat_var = fv3atm_lat_var
        self.lw_var = fv3atm_lw_var
        self.sw_var =fv3atm_sw_var
        self.lw_ave_var = fv3atm_lw_ave_var
        self.sw_ave_var =fv3atm_sw_ave_var
        self.land_mask = fv3atm_land_mask
        self.icec = fv3atm_icec_var
        self.icetk = fv3atm_icetk_var
        self.pwv_var = fv3pwv_var
        self.lhtfl_var = fv3lhtfl_var
        self.shtfl_var = fv3shtfl_var
        self.pressfc_var = fv3pressfc_var
        self.sfc_t_var = fv3sfc_t_var
        self.t2m_var = fv3atm_t2m_var
        self.swd_ave_var = fv3atm_swd_ave_var
        self.snow_cover_var = fv3snowcover_var
        self.snow_depth_var = fv3snowdepth_var
        self.precip_rate_var = fv3precip_rate_var
        self.u_wind_10m_var = fv3_10m_u_wind_var
        self.v_wind_10m_var = fv3_10m_v_wind_var
        self.soil_t1_var = fv3soil_t1_var
        self.soil_w1_var = fv3soil_w1_var
        
        # top of atmosphere variables
        self.lw_ave_var_cstoa = fv3cstoa_lw_ave_var
        self.sw_ave_var_cstoa = fv3cstoa_sw_ave_var
        self.lw_ave_var_toa = fv3toa_lw_ave_var
        self.sw_ave_var_toa = fv3toa_sw_ave_var
        
        self.rgr_file_path = list()
        self.rgr_file_path_icec = list()
        
        for file_path_idx, file_path in enumerate(self.dest_file_path):
            base, ext = os.path.splitext(file_path)
            self.rgr_file_path.append(f"{base}_rgr{ext}")
            self.rgr_file_path_icec.append(f"{base}_rgr_icec{ext}")
            
            if self.integrate:
                cmd = f'ncremap -v {self.soil_t1_var},{self.soil_w1_var},{self.u_wind_10m_var},{self.v_wind_10m_var},{self.precip_rate_var},{self.snow_cover_var},{self.snow_depth_var},{self.swd_ave_var},{self.t2m_var},{self.sfc_t_var},{self.shtfl_var},{self.lhtfl_var},{self.pressfc_var},{self.pwv_var},{self.lw_var},{self.sw_var},{self.lw_ave_var},{self.sw_ave_var},{self.land_mask},{self.lw_ave_var_cstoa},{self.sw_ave_var_cstoa},{self.lw_ave_var_toa},{self.sw_ave_var_toa} -R "--rgr lat_nm_in={self.lat_var} --rgr lon_nm_in={self.lon_var}" -d {file_path} {file_path} {self.rgr_file_path[file_path_idx]}'
            else:
                cmd = f'ncremap -v {self.lw_var},{self.sw_var},{self.land_mask} -R "--rgr lat_nm_in={self.lat_var} --rgr lon_nm_in={self.lon_var}" -d {file_path} {file_path} {self.rgr_file_path[file_path_idx]}'
            
            subprocess.run(cmd, check=True, shell=True)
            if self.do_nh_sea_ice or self.do_sh_sea_ice:
                cmd2 = f'ncremap -a conserve -v {self.icetk},{self.icec},{self.land_mask} -R "--rgr lat_nm_in={self.lat_var} --rgr lon_nm_in={self.lon_var}" -d {file_path} {file_path} {self.rgr_file_path_icec[file_path_idx]}'
                subprocess.run(cmd2, check=True, shell=True)
        
        if self.do_nh_sea_ice:
            ref_base_nh, ref_ext_nh = os.path.splitext(self.ref_file_path_clean_nh)
            self.ref_unpacked_file_path_nh = f"{ref_base_nh}_unpacked{ref_ext_nh}"
            self.ref_rgr_file_path_nh = f"{ref_base_nh}_rgr{ref_ext_nh}"
            cmd1_nh = f'ncpdq -U {self.ref_file_path_clean_nh} {self.ref_unpacked_file_path_nh}'
            subprocess.run(cmd1_nh, check=True, shell=True)
            cmd2_nh = f'ncremap -a conserve -v cdr_seaice_ext -R "--rgr lat_nm_in=lat --rgr lon_nm_in=lon" -d {file_path} {self.ref_unpacked_file_path_nh} {self.ref_rgr_file_path_nh}'
            subprocess.run(cmd2_nh, check=True, shell=True)
            os.remove(self.ref_file_path_clean_nh)
            os.remove(self.ref_unpacked_file_path_nh)
        
        if self.do_sh_sea_ice:
            ref_base_sh, ref_ext_sh = os.path.splitext(self.ref_file_path_clean_sh)
            self.ref_unpacked_file_path_sh = f"{ref_base_sh}_unpacked{ref_ext_sh}"
            self.ref_rgr_file_path_sh = f"{ref_base_sh}_rgr{ref_ext_sh}"
            cmd1_sh = f'ncpdq -U {self.ref_file_path_clean_sh} {self.ref_unpacked_file_path_sh}'
            subprocess.run(cmd1_sh, check=True, shell=True)
            cmd2_sh = f'ncremap -a conserve -v cdr_seaice_ext -R "--rgr lat_nm_in=lat --rgr lon_nm_in=lon" -d {file_path} {self.ref_unpacked_file_path_sh} {self.ref_rgr_file_path_sh}'
            subprocess.run(cmd2_sh, check=True, shell=True)
            os.remove(self.ref_file_path_clean_sh)
            os.remove(self.ref_unpacked_file_path_sh)
                
        for file_path in self.dest_file_path:
            os.remove(file_path)

    def update_running_total_file(self, var_list, time_var='time',
                                  append=False):
        """Accumulate specified variables over time into a persistent NetCDF file.

        Args:
            total_file_path (str): Path to persistent NetCDF output.
            var_list (list): List of variable names to accumulate.
            time_var (str): Name of the time variable in the NetCDF file.
        """
        for file_path in self.rgr_file_path:
            with Dataset(file_path, 'r+') as ds:
                time = ds.variables[time_var]
                time_dt = cftime.num2date(time[0], units=time.units, calendar=time.calendar)

                if time_dt.strftime("%Y%m%dT%H") == self.initial_cycle_point_datetime_obj.strftime("%Y%m%dT%H"):
                    create_share_file = True
                    if not append:
                        shutil.copy(file_path, self.total_file_path)
                
                else:
                    create_share_file = False
                    if append:
                        units_corr = self.initial_cycle_point_datetime_obj.strftime("hours since %Y-%m-%d %H:%M:%S")
                        time_corr = cftime.date2num(time_dt, units=units_corr, calendar=time.calendar)
                        time[0] = time_corr
                        time.units = units_corr
                    
                    else:
                        with Dataset(self.total_file_path, 'r+') as dest:
                            for var_name in var_list:
                                dest.variables[var_name][:] += ds.variables[var_name][:]
                            
            if append:
                for var_name in var_list:
                    append_file_path = os.path.join(self.share_dir, f"{var_name}_{APPEND_FILE_BASE}")
                
                    if create_share_file:
                        subprocess.run(
                                    ["ncks", "-v", var_name, "--mk_rec_dmn", time_var, file_path, append_file_path],
                                    check=True
                                    )
                            
                    else:
                        subprocess.run(
                            ["ncrcat", "-O", append_file_path, file_path, append_file_path],
                            check=True
                            )
                
                os.remove(file_path)

    def map_surface(self, lon, lat, sw_vals, sw_max_val, sw_dark_vals, lw_vals,
                    sea_ice = False, surface_contours=True, use_albedo=False, albedo_vals=None,
                    projection=ccrs.Mercator(central_longitude=180.,
                                                   #min_latitude=-70.,
                                                   #max_latitude=70.
                                                   ),
                    dark=False):
        """Render a surface radiation plot with shortwave and longwave components.

        Each map gets its own figure in the figure style (MERCATOR_SIZE,
        EQUAL_EARTH_SIZE or POLAR_SIZE), keeps its production projection and
        extent, and has its background, labeled graticule and scale bar
        (add_map_furniture).

        Args:
            lon (ndarray): Longitudes.
            lat (ndarray): Latitudes.
            sw_vals (ndarray): Shortwave flux values.
            sw_max_val (float): Maximum shortwave flux value for scaling.
            sw_dark_vals (ndarray): Masked shortwave values for highlighting.
            lw_vals (ndarray): Longwave flux values.
            dark (bool): Draw a movie frame (dark theme).
        """
        if sea_ice:
            ax_nh = new_map(POLAR_SIZE, ccrs.LambertAzimuthalEqualArea(
                    central_longitude=0., central_latitude=90.0), dark)
            ax_nh.set_extent([-180, 180, 50, 90], crs=ccrs.PlateCarree())    
            ax_sh = new_map(POLAR_SIZE, ccrs.LambertAzimuthalEqualArea(
                    central_longitude=0., central_latitude=-90.0), dark)
            ax_sh.set_extent([-180, 180, -90, -50], crs=ccrs.PlateCarree())
            
            ax_list = [ax_nh, ax_sh]
            grids = [NORTH_GRID, SOUTH_GRID]
        
        else:
            mercator = isinstance(projection, ccrs.Mercator)
            ax_global = new_map(MERCATOR_SIZE if mercator else EQUAL_EARTH_SIZE, projection, dark)
            ax_global.set_global()
            ax_list = [ax_global]
            grids = [MERCATOR_GRID if mercator else EQUAL_EARTH_GRID]
        
        for ax, grid in zip(ax_list, grids):
            add_map_furniture(ax, grid, dark)

            if use_albedo:
                self.albedo_mesh = ax.pcolormesh(lon,
                              lat,
                              albedo_vals.filled(0),
                              cmap=colormap('CET_L1', dark),
                              vmin=0,
                              vmax=0.9,
                              shading='nearest',
                              rasterized=True,
                              antialiased=False,
                              zorder=0.1,
                              transform=ccrs.PlateCarree()
                )
            
            else:
            
                ax.pcolormesh(lon,
                              lat,
                              sw_vals,
                              cmap=colormap('CET_L1', dark),
                              vmin=0,
                              vmax=self.luminosity_scalar*sw_max_val,
                              shading='nearest',
                              rasterized=True,
                              antialiased=False,
                              zorder=0.1,
                              transform=ccrs.PlateCarree()
                )
        
                ax.pcolormesh(lon,
                              lat,
                              sw_dark_vals,
                              cmap=colormap('CET_L5', dark),
                              #vmin=0,
                              #vmax=0.003333*sw_max_val,
                              shading='nearest',
                              rasterized=True,
                              antialiased=False,
                              zorder=0.2,
                              transform=ccrs.PlateCarree()
                )                                      
                ax.pcolormesh(lon,
                              lat,
                              np.ma.masked_where(sw_vals > 0, lw_vals),
                              cmap=colormap('CET_L8', dark),
                              shading='nearest',
                              rasterized=True,
                              #alpha=0.667,
                              antialiased=False,
                              zorder=0.3,
                              transform=ccrs.PlateCarree()
                )
            if surface_contours:
                ax.contour(lon, lat, self.pressfc_data,
                           levels = np.exp(np.linspace(np.log(MEAN_SLP/2), np.log(MEAN_SLP), 6)),
                           colors='#565A5C', linewidths=0.5, alpha=1., zorder=2.1)
        
        if sea_ice:
            return ax_list
        else:
            return ax_list[0]
                                                              
    def view_surface(self):
        """Generate and save plots for each processed NetCDF file.

        The maps fv3sfc_{time}.png are movie frames (dark theme).
        """
        for file_path_idx, file_path in enumerate(self.rgr_file_path):
            rootgrp = Dataset(file_path)
            time = rootgrp.variables['time']
            time_dt = cftime.num2date(time[0],
                                        units=time.units,
                                        calendar=time.calendar)
            time_str = time_dt.strftime("%Y%m%dT%H")
            time_label = time_dt.strftime("%Y-%m-%d %H:%M:%S")
            
            lon = rootgrp.variables[self.lon_var][:]
            lat = rootgrp.variables[self.lat_var][:]
            
            land_mask = rootgrp.variables[self.land_mask][0,:,:]
            
            lw_vals = (EARTH_RADIUS**2 * rootgrp.variables['area'][:] *
                          rootgrp.variables[self.lw_var][0,:,:])
            lw_max_val = np.ma.max(lw_vals)
            
            sw_vals = (EARTH_RADIUS**2 * rootgrp.variables['area'][:] *
                       rootgrp.variables[self.sw_var][0,:,:])
                       
            sw_max_val = np.ma.max(sw_vals)
            
            sw_dark_vals = np.ma.masked_where(sw_vals > 0.0005 * sw_max_val,
                                              sw_vals)
            np.ma.masked_where(sw_dark_vals == 0, sw_dark_vals, copy=False)
        
            self.pressfc_data = rootgrp.variables[self.pressfc_var][0,:,:]
            ax = self.map_surface(lon, lat, sw_vals, sw_max_val, sw_dark_vals, lw_vals, dark=True)
            
            sw_vals_sea = np.ma.masked_where(land_mask != 0, sw_vals)
            np.ma.masked_where(sw_vals_sea < 0.05 * self.luminosity_scalar * sw_max_val,
                               sw_vals_sea, copy=False)
            np.ma.masked_where(sw_vals_sea > 0.95 * self.luminosity_scalar * sw_max_val,
                               sw_vals_sea, copy=False)
            
            ax.pcolormesh(lon,
                          lat,
                          sw_vals_sea,
                          cmap=colormap('CET_CBL3', dark=True),
                          vmin=0.05*self.luminosity_scalar*sw_max_val,
                          vmax=0.95*self.luminosity_scalar*sw_max_val,
                          shading='nearest',
                          rasterized=True,
                          antialiased=False,
                          zorder=1.1,
                          transform=ccrs.PlateCarree()
            )
            '''
            sw_vals_land = np.ma.masked_where(land_mask != 1 ,sw_vals)
            np.ma.masked_where(sw_vals_land < 0.6 * self.luminosity_scalar * sw_max_val,
                               sw_vals_land, copy=False)
            np.ma.masked_where(sw_vals_land > 0.85 * self.luminosity_scalar * sw_max_val,
                               sw_vals_land, copy=False)
            ax.pcolormesh(lon,
                          lat,
                          sw_vals_land,
                          cmap=cc.cm.CET_L10,
                          vmin=0.6*self.luminosity_scalar*sw_max_val,
                          vmax=0.85*self.luminosity_scalar*sw_max_val,
                          shading='nearest',
                          rasterized=True,
                          zorder=1,
                          transform=ccrs.PlateCarree()
            )
            '''
            sw_vals_ice = np.ma.masked_where(land_mask != 2 ,sw_vals)
            np.ma.masked_where(sw_vals_ice < 0.05 * self.luminosity_scalar * sw_max_val,
                               sw_vals_ice, copy=False)
            np.ma.masked_where(sw_vals_ice > 0.95 * self.luminosity_scalar * sw_max_val,
                               sw_vals_ice, copy=False)
            
            ax.pcolormesh(lon,
                          lat,
                          sw_vals_ice,
                          cmap=colormap('CET_CBTL3', dark=True),
                          vmin=0.05*self.luminosity_scalar*sw_max_val,
                          vmax=0.95*self.luminosity_scalar*sw_max_val,
                          shading='nearest',
                          rasterized=True,
                          antialiased=False,
                          zorder=1.2,
                          transform=ccrs.PlateCarree()
            )
            
            set_title(ax, time_label)
            caption = figure_style.Caption(
                summary=(f"Upward shortwave and longwave radiation at the surface simulated by "
                         f"FV3, valid {time_label} UTC, as power per grid cell (flux times "
                         "cell area, in W)."),
                details=radiation_layers(sw_max_val, self.luminosity_scalar, dark=True,
                                         ocean=True),
                data=(f"Data: FV3 output file "
                      f"{os.path.basename(self.dest_file_path[file_path_idx])} of {experiment()}."),
            )
            save_map(ax, os.path.join(self.work_dir, f'fv3sfc_{time_str}.png'), caption)
        
            rootgrp.close()
            
        if self.integrate:
            self.view_surface_ave()
    
    def view_surface_ave(self):
        """Generate and save a plot of the accumulated average surface radiation.
        """
        rootgrp = Dataset(os.path.join(self.share_dir, SHARE_DATA_FILE))
        
        lon = rootgrp.variables[self.lon_var][:]
        lat = rootgrp.variables[self.lat_var][:]
        
        lw_ave_vals = (EARTH_RADIUS**2 * rootgrp.variables['area'][:] *
                       rootgrp.variables[self.lw_ave_var][0,:,:])
        lw_ave_max_val = np.ma.max(lw_ave_vals)
        
        sw_ave_vals = (EARTH_RADIUS**2 * rootgrp.variables['area'][:] *
                       rootgrp.variables[self.sw_ave_var][0,:,:])
        sw_ave_max_val = np.ma.max(sw_ave_vals)
        
        sw_ave_dark_vals = np.ma.masked_where(sw_ave_vals > 0.0005 * sw_ave_max_val,
                                              sw_ave_vals)
        np.ma.masked_where(sw_ave_dark_vals == 0, sw_ave_dark_vals, copy=False)
    
        ax = self.map_surface(lon, lat, sw_ave_vals, sw_ave_max_val, sw_ave_dark_vals, lw_ave_vals)
        
        set_title(ax, f'start: {self.initial_cycle_point_str}; end: {self.cycle_str}')
        save_map(ax, os.path.join(self.share_dir, f'fv3sfc.png'),
                 self.accumulated_caption('at the surface', sw_ave_max_val))
    
        rootgrp.close()

    def accumulated_caption(self, level, sw_max_val):
        """Caption of the maps of the radiation summed since the initial cycle."""
        return figure_style.Caption(
            summary=(f"Upward shortwave and longwave radiation {level} simulated by FV3: "
                     "time-averaged fluxes summed over the output files of the cycles from "
                     f"{self.initial_cycle_point_str} to {self.cycle_str} UTC, as power per "
                     "grid cell (flux times cell area, in W)."),
            details=radiation_layers(sw_max_val, self.luminosity_scalar),
            data=f"Data: FV3 output of {experiment()}, summed in {SHARE_DATA_FILE}.",
        )

    def albedo_text(self, dark=False):
        """Caption text on the surface albedo shading under the maps of map_pwv and map_sea_ice."""
        return (
            "Gray shading: surface albedo, the upward over the downward shortwave flux at the "
            "surface (time-averaged fluxes summed over the output files of the cycles from "
            f"{self.initial_cycle_point_str} to {self.cycle_str} UTC), from "
            f"{'dark gray' if dark else 'black'} at 0 to white at 0.9 and above."
        )
    
    def view_toa_ave(self, clearsky=False, return_ax=False, sea_ice=False,
                     projection=ccrs.Mercator(central_longitude=180.)):
        """Generate and save a plot of the accumulated average TOA radiation.
        """
        rootgrp = Dataset(os.path.join(self.share_dir, SHARE_DATA_FILE))
        
        lon = rootgrp.variables[self.lon_var][:]
        lat = rootgrp.variables[self.lat_var][:]
        
        if clearsky:
            lw_varname = self.lw_ave_var_cstoa
            sw_varname = self.sw_ave_var_cstoa
            figname = 'fv3toa_cs.png'
        else:
            lw_varname = self.lw_ave_var_toa
            sw_varname = self.sw_ave_var_toa
            figname = 'fv3toa.png'
        
        lw_ave_vals = (EARTH_RADIUS**2 * rootgrp.variables['area'][:] *
                       rootgrp.variables[lw_varname][0,:,:])
        lw_ave_max_val = np.ma.max(lw_ave_vals)
        
        sw_ave_vals = (EARTH_RADIUS**2 * rootgrp.variables['area'][:] *
                       rootgrp.variables[sw_varname][0,:,:])
        sw_ave_max_val = np.ma.max(sw_ave_vals)
        
        sw_ave_dark_vals = np.ma.masked_where(sw_ave_vals > 0.0005 * sw_ave_max_val,
                                              sw_ave_vals)
        np.ma.masked_where(sw_ave_dark_vals == 0, sw_ave_dark_vals, copy=False)
    
        ax = self.map_surface(lon, lat, sw_ave_vals, sw_ave_max_val, sw_ave_dark_vals, lw_ave_vals, sea_ice=sea_ice,
                              projection=projection, surface_contours=False)
        
        rootgrp.close()
            
        if return_ax:
            return ax
        else:
            set_title(ax, f'start: {self.initial_cycle_point_str}; end: {self.cycle_str}')
            level = ('at the top of the atmosphere under clear skies' if clearsky
                     else 'at the top of the atmosphere')
            save_map(ax, os.path.join(self.share_dir, figname),
                     self.accumulated_caption(level, sw_ave_max_val))
            
    def view_sfc_albedo(self, return_ax=False, sea_ice=False,
                     projection=ccrs.Mercator(central_longitude=180.), dark=False):
        """Generate and save a plot of the accumulated surface albedo (fv3sfc_albedo.png),
        or return its map(s) as the base of other maps (``return_ax``; ``dark`` for movie frames).
        """
        rootgrp = Dataset(os.path.join(self.share_dir, SHARE_DATA_FILE))
        
        lon = rootgrp.variables[self.lon_var][:]
        lat = rootgrp.variables[self.lat_var][:]
        albedo_vals = rootgrp.variables[self.sw_ave_var][0,:,:] / rootgrp.variables[self.swd_ave_var][0,:,:]
    
        ax = self.map_surface(lon, lat, None, None, None, None, sea_ice=sea_ice,
                              use_albedo=True, albedo_vals=albedo_vals,
                              projection=projection, surface_contours=False, dark=dark)
        
        rootgrp.close()
            
        if return_ax:
            return ax
        else:
            figure_style.colorbar(self.albedo_mesh, ax=ax, orientation='horizontal',
                                  shrink=0.6).set_label('surface albedo')
            set_title(ax, f'start: {self.initial_cycle_point_str}; end: {self.cycle_str}')
            caption = figure_style.Caption(
                summary=("Surface albedo simulated by FV3: the upward over the downward "
                         "shortwave flux at the surface, time-averaged fluxes summed over the "
                         f"output files of the cycles from {self.initial_cycle_point_str} to "
                         f"{self.cycle_str} UTC."),
                details="Cells without downward shortwave flux are shown as 0.",
                data=f"Data: FV3 output of {experiment()}, summed in {SHARE_DATA_FILE}.",
            )
            save_map(ax, os.path.join(self.share_dir, f'fv3sfc_albedo.png'), caption)
        
    def map_pwv(self):
        """Map precipitable water vapor (fv3pwv_{time}.png) and surface latent heat flux
        (fv3slhf_{time}.png) over the surface albedo; movie frames (dark theme).
        """
        for file_path_idx, file_path in enumerate(self.rgr_file_path):
            rootgrp = Dataset(file_path)
            time = rootgrp.variables['time']
            time_dt = cftime.num2date(time[0],
                                        units=time.units,
                                        calendar=time.calendar)
            time_str = time_dt.strftime("%Y%m%dT%H")
            time_label = time_dt.strftime("%Y-%m-%d %H:%M:%S")
            data = (f"Data: FV3 output file "
                    f"{os.path.basename(self.dest_file_path[file_path_idx])} of {experiment()}; "
                    f"albedo from {SHARE_DATA_FILE}.")
            
            lon = rootgrp.variables[self.lon_var][:]
            lat = rootgrp.variables[self.lat_var][:]
            
            lw_vals = (EARTH_RADIUS**2 * rootgrp.variables['area'][:] *
                          rootgrp.variables[self.lw_var][0,:,:])
            lw_max_val = np.ma.max(lw_vals)
            
            sw_vals = (EARTH_RADIUS**2 * rootgrp.variables['area'][:] *
                       rootgrp.variables[self.sw_var][0,:,:])
                       
            sw_max_val = np.ma.max(sw_vals)
            
            sw_dark_vals = np.ma.masked_where(sw_vals > 0.0005 * sw_max_val,
                                              sw_vals)
            np.ma.masked_where(sw_dark_vals == 0, sw_dark_vals, copy=False)
        
            ax = self.view_sfc_albedo(return_ax=True,
                                   projection=
                                      ccrs.EqualEarth(
                                          central_longitude=180.0, globe=None),
                                   dark=True)
            
            pwv = rootgrp.variables[self.pwv_var][0,:,:]
            lhtfl = rootgrp.variables[self.lhtfl_var][0,:,:]
            np.ma.masked_where(pwv < 15, pwv, copy=False)
            np.ma.masked_where(lhtfl < 45, lhtfl, copy=False)
            
            # Plot PWV
            pcm = ax.pcolormesh(
                lon,
                lat,
                pwv,
                cmap=colormap(figure_style.SEQUENTIAL, dark=True),
                vmin=15,
                vmax=60,
                shading='nearest',
                rasterized=True,
                antialiased=False,
                zorder=1.1,
                transform=ccrs.PlateCarree()
            )

            # Add colorbar (arrows mark values beyond its range)
            cbar = figure_style.colorbar(
                pcm,
                ax=ax,
                orientation='horizontal',
                #pad=0.02,
                shrink=0.6
            )
            cbar.set_label('precipitable water vapor (mm)')
            cbar.set_ticks(np.arange(15, 61, 5))
            
            set_title(ax, time_label)
            caption = figure_style.Caption(
                summary=(f"Precipitable water vapor simulated by FV3, valid {time_label} UTC, "
                         "where it is at least 15 mm."),
                details=f"{self.albedo_text(dark=True)} {arrows_text(cbar)}",
                data=data,
            )
            save_map(ax, os.path.join(self.work_dir, f'fv3pwv_{time_str}.png'), caption)
            
            # Plot latent heat flux
            ax = self.view_sfc_albedo(return_ax=True,
                                   projection=
                                      ccrs.EqualEarth(
                                          central_longitude=180.0, globe=None),
                                   dark=True)
            
            pcm = ax.pcolormesh(
                lon,
                lat,
                lhtfl,
                cmap=colormap('CET_CBTL1', dark=True),
                vmin=50,
                vmax=300,
                shading='nearest',
                rasterized=True,
                antialiased=False,
                zorder=1.1,
                transform=ccrs.PlateCarree()
            )

            # Add colorbar (arrows mark values beyond its range)
            cbar = figure_style.colorbar(
                pcm,
                ax=ax,
                orientation='horizontal',
                #pad=0.02,
                shrink=0.6
            )
            cbar.set_label(f"surface latent heat flux ({figure_style.units('W/m^2')})")
            cbar.set_ticks(np.arange(50, 301, 50))
            
            set_title(ax, time_label)
            caption = figure_style.Caption(
                summary=("Surface latent heat flux simulated by FV3 (time-averaged output), "
                         f"valid {time_label} UTC, where it is at least 45 W m⁻²."),
                details=f"{self.albedo_text(dark=True)} {arrows_text(cbar)}",
                data=data,
            )
            save_map(ax, os.path.join(self.work_dir, f'fv3slhf_{time_str}.png'), caption)
        
            rootgrp.close()

    def map_soca_obs(self, soca_obs_dir='store_data_soca_obsfit', max_size=100):
        """Map the relative error of the background at the SOCA ocean observations over the
        clear-sky TOA radiation map (gdas_analysis_ocean_diags.png, light theme).
        """
        soca_obs_path = pathlib.Path(self.work_dir).parent / soca_obs_dir
        soca_diag_files = list(soca_obs_path.glob('*.nc')) + list(soca_obs_path.glob('*.nc4'))
        
        ax = self.view_toa_ave(clearsky=True, return_ax=True)
        soca_obs_exist = False
        plotted_errs = []
        for soca_diag_file in soca_diag_files:
            rootgrp = Dataset(soca_diag_file)
            meta_grp = rootgrp.groups['MetaData']
            ombg_grp = rootgrp.groups['ombg']
            obsvalue_grp = rootgrp.groups['ObsValue']
            
            lats = meta_grp.variables['latitude'][:]
            lons = meta_grp.variables['longitude'][:]
            depths = meta_grp.variables['depth'][:]
            for var, ombg in ombg_grp.variables.items():
                
                if var=='waterTemperature':
                    marker='o'
                    obsvals = obsvalue_grp[var][:] + 273.15
                else:
                    marker = '+'
                    obsvals = obsvalue_grp[var][:]
                    
                relative_errs = (-1 * ombg[:]) / obsvals
                
                sc = ax.scatter(x=lons, y=lats, c=relative_errs, edgecolors=figure_style.CU['black'],
                               label=var, vmin=-0.025, vmax=0.025,
                               s=np.clip(max_size / (depths + 0.01), 5, max_size),
                               alpha=0.9,
                               transform=ccrs.PlateCarree(),
                               zorder=1.1,
                               cmap=figure_style.colormap(figure_style.DIVERGING))
                plotted_errs.append(np.ma.ravel(relative_errs))
                soca_obs_exist = True

            rootgrp.close()
        
        if soca_obs_exist:
            ax.legend(loc='lower left', frameon=True)  # framed, to stay legible over the data
            cbar = figure_style.colorbar(sc, values=np.ma.concatenate(plotted_errs), ax=ax,
                                         orientation='vertical', shrink=0.7)
            cbar.set_label('relative error')
            set_title(ax, self.cycle_str)
            caption = figure_style.Caption(
                summary=("Relative error of the background at the ocean observations of the "
                         f"GDAS ocean analysis (SOCA), cycle {self.cycle_str} UTC: background "
                         "minus observation, divided by the observation (water temperature in "
                         "K)."),
                details=("Marker area falls with observation depth (100/(depth + 0.01) square "
                         "points, between 5 and 100); the legend names the observed variables. "
                         "Behind them is the clear-sky top-of-atmosphere radiation of "
                         f"fv3toa_cs.png (see its caption). {arrows_text(cbar)}"),
                data=f"Data: SOCA diagnostics files in {soca_obs_dir} of {experiment()}.",
            )
            save_map(ax, os.path.join(self.work_dir, f'gdas_analysis_ocean_diags.png'), caption)

        plt.close(ax.figure)
        
    def sea_ice_caption(self, summary, file_path_idx, hemisphere, reference=False):
        """Caption of the sea ice maps of map_sea_ice (movie frames)."""
        data = (f"Data: FV3 output file {os.path.basename(self.dest_file_path[file_path_idx])} "
                f"of {experiment()}")
        details = self.albedo_text(dark=True)
        if reference:
            ref_file_path = self.ref_file_path_nh if hemisphere == 'nh' else self.ref_file_path_sh
            data += f"; CDR file {os.path.basename(ref_file_path)}"
            details = (
                "The CDR extent field is 1 where the CDR concentration minus twice its standard "
                "deviation exceeds 0.15, 0 where the concentration plus twice its standard "
                f"deviation is below 0.15, and the concentration otherwise. {details}"
            )
        return figure_style.Caption(summary=summary, details=details, data=data + ".")
        
    def map_sea_ice(self):
        """Map the sea ice of each hemisphere: error against the passive-microwave
        CDR, model concentration, CDR extent and model thickness (movie frames, dark theme).
        """       
        if self.do_nh_sea_ice:
            rootgrp_ref_nh = Dataset(self.ref_rgr_file_path_nh)
            ref_gridcell_areas_nh = rootgrp_ref_nh.variables['area'][:]
            ref_sic_cdr_nh = rootgrp_ref_nh.variables['cdr_seaice_ext'][0,:,:]
            
        if self.do_sh_sea_ice:
            rootgrp_ref_sh = Dataset(self.ref_rgr_file_path_sh)
            ref_gridcell_areas_sh = rootgrp_ref_sh.variables['area'][:]
            ref_sic_cdr_sh = rootgrp_ref_sh.variables['cdr_seaice_ext'][0,:,:]
        
        for file_path_idx, file_path in enumerate(self.rgr_file_path_icec):
            rootgrp = Dataset(file_path)
            
            time = rootgrp.variables['time']
            time_dt = cftime.num2date(time[0],
                                        units=time.units,
                                        calendar=time.calendar)
            time_str = time_dt.strftime("%Y%m%dT%H")
            time_label = time_dt.strftime("%Y-%m-%d %H:%M:%S")
            
            lon = rootgrp.variables[self.lon_var][:]
            lat = rootgrp.variables[self.lat_var][:]
            
            gridcell_areas = rootgrp.variables['area'][:]
            sic_model = np.ma.masked_where(rootgrp.variables[self.land_mask][0,:,:] == 1,
                                           rootgrp.variables[self.icec][0,:,:])
                                                       
            ax_list = self.view_sfc_albedo(return_ax=True, sea_ice=True, dark=True)
            ax_list_model = self.view_sfc_albedo(return_ax=True, sea_ice=True, dark=True)
            ax_list_cdr = self.view_sfc_albedo(return_ax=True, sea_ice=True, dark=True)
            
            ax_list_sea_ice_tk = self.view_sfc_albedo(return_ax=True, sea_ice=True, dark=True)

            if self.do_nh_sea_ice:
                assert np.allclose(gridcell_areas, ref_gridcell_areas_nh)
                pmesh_nh = self.map_sea_ice_hemi(ax_list[0], lon, lat,
                                      ref_sic_cdr_nh,
                                      sic_model,
                                      )
                set_title(ax_list[0], f'Arctic sea ice cover fractional error ({time_label})')
                #rootgrp_ref_nh.close()
            
                save_map(ax_list[0], os.path.join(self.work_dir, f'fv3nhsic_{time_str}.png'),
                         self.sea_ice_caption(
                             f"{sea_ice_error_text('Arctic', time_label)} "
                             f"{arrows_text(pmesh_nh.colorbar)}",
                             file_path_idx, 'nh', reference=True))
            plt.close(ax_list[0].figure)
                
            if self.do_sh_sea_ice:
                assert np.allclose(gridcell_areas, ref_gridcell_areas_sh)
                
                pmesh_sh = self.map_sea_ice_hemi(ax_list[1], lon, lat,
                                      ref_sic_cdr_sh,
                                      sic_model,
                                      )
                set_title(ax_list[1], f'Antarctic sea ice cover fractional error ({time_label})')
                #rootgrp_ref_sh.close()    
        
                save_map(ax_list[1], os.path.join(self.work_dir, f'fv3shsic_{time_str}.png'),
                         self.sea_ice_caption(
                             f"{sea_ice_error_text('Antarctic', time_label)} "
                             f"{arrows_text(pmesh_sh.colorbar)}",
                             file_path_idx, 'sh', reference=True))
            plt.close(ax_list[1].figure)
            #rootgrp.close()

            if self.do_nh_sea_ice:
                assert np.allclose(gridcell_areas, ref_gridcell_areas_nh)
                pmesh_nh = self.map_sea_ice_hemi(ax_list_model[0], lon, lat,
                                      ref_sic_cdr_nh,
                                      sic_model,
                                      model_only=True,
                                      cdr_only=False
                                      )
                set_title(ax_list_model[0], f'Model Arctic SIC ({time_label})')
                #rootgrp_ref_nh.close()

                save_map(ax_list_model[0],
                         os.path.join(self.work_dir, f'modelfv3nhsic_{time_str}.png'),
                         self.sea_ice_caption(
                             f"Arctic sea ice concentration simulated by FV3, valid {time_label} "
                             "UTC, where nonzero; land cells are left out. "
                             f"{arrows_text(pmesh_nh.colorbar)}", file_path_idx, 'nh'))
            plt.close(ax_list_model[0].figure)

            if self.do_sh_sea_ice:
                assert np.allclose(gridcell_areas, ref_gridcell_areas_sh)

                pmesh_sh = self.map_sea_ice_hemi(ax_list_model[1], lon, lat,
                                      ref_sic_cdr_sh,
                                      sic_model,
                                      model_only=True,
                                      cdr_only=False
                                      )
                set_title(ax_list_model[1], f'Model Antarctic SIC ({time_label})')
                #rootgrp_ref_sh.close()

                save_map(ax_list_model[1],
                         os.path.join(self.work_dir, f'modelfv3shsic_{time_str}.png'),
                         self.sea_ice_caption(
                             f"Antarctic sea ice concentration simulated by FV3, valid "
                             f"{time_label} UTC, where nonzero; land cells are left out. "
                             f"{arrows_text(pmesh_sh.colorbar)}", file_path_idx, 'sh'))
            plt.close(ax_list_model[1].figure)

            if self.do_nh_sea_ice:
                assert np.allclose(gridcell_areas, ref_gridcell_areas_nh)
                pmesh_nh = self.map_sea_ice_hemi(ax_list_cdr[0], lon, lat,
                                      ref_sic_cdr_nh,
                                      sic_model,
                                      model_only=False,
                                      cdr_only=True
                                      )
                set_title(ax_list_cdr[0], f'PM Arctic SIE ({time_label})')
                #rootgrp_ref_nh.close()

                save_map(ax_list_cdr[0], os.path.join(self.work_dir, f'pmnhsie_{time_str}.png'),
                         self.sea_ice_caption(
                             "Arctic sea ice extent field of the passive-microwave sea ice "
                             "concentration climate data record (CDR) for the FV3 output valid "
                             f"{time_label} UTC, remapped to the model grid, where nonzero. "
                             f"{arrows_text(pmesh_nh.colorbar)}", file_path_idx, 'nh',
                             reference=True))
            plt.close(ax_list_cdr[0].figure)

            if self.do_sh_sea_ice:
                assert np.allclose(gridcell_areas, ref_gridcell_areas_sh)

                pmesh_sh = self.map_sea_ice_hemi(ax_list_cdr[1], lon, lat,
                                      ref_sic_cdr_sh,
                                      sic_model,
                                      model_only=False,
                                      cdr_only=True
                                      )
                set_title(ax_list_cdr[1], f'PM Antarctic SIE ({time_label})')
                #rootgrp_ref_sh.close()

                save_map(ax_list_cdr[1], os.path.join(self.work_dir, f'pmshsie_{time_str}.png'),
                         self.sea_ice_caption(
                             "Antarctic sea ice extent field of the passive-microwave sea ice "
                             "concentration climate data record (CDR) for the FV3 output valid "
                             f"{time_label} UTC, remapped to the model grid, where nonzero. "
                             f"{arrows_text(pmesh_sh.colorbar)}", file_path_idx, 'sh',
                             reference=True))
            plt.close(ax_list_cdr[1].figure)
            
            if self.do_nh_sea_ice:
                pmesh_nh = self.map_sea_ice_hemi_tk(ax_list_sea_ice_tk[0], lon, lat,
                                                    rootgrp.variables[self.icetk][0,:,:])
                                                    
                set_title(ax_list_sea_ice_tk[0], f'Model Arctic sea ice thickness ({time_label})')
                save_map(ax_list_sea_ice_tk[0],
                         os.path.join(self.work_dir, f'fv3nhsitk_{time_str}.png'),
                         self.sea_ice_caption(
                             f"Arctic sea ice thickness simulated by FV3, valid {time_label} UTC, "
                             f"where nonzero. {arrows_text(pmesh_nh.colorbar)}",
                             file_path_idx, 'nh'))
            plt.close(ax_list_sea_ice_tk[0].figure)

            if self.do_sh_sea_ice:
                pmesh_sh = self.map_sea_ice_hemi_tk(ax_list_sea_ice_tk[1], lon, lat,
                                                    rootgrp.variables[self.icetk][0,:,:])
                                                    
                set_title(ax_list_sea_ice_tk[1],
                          f'Model Antarctic sea ice thickness ({time_label})')
                save_map(ax_list_sea_ice_tk[1],
                         os.path.join(self.work_dir, f'fv3shsitk_{time_str}.png'),
                         self.sea_ice_caption(
                             f"Antarctic sea ice thickness simulated by FV3, valid {time_label} "
                             f"UTC, where nonzero. {arrows_text(pmesh_sh.colorbar)}",
                             file_path_idx, 'sh'))
            plt.close(ax_list_sea_ice_tk[1].figure)
            
    def map_sea_ice_hemi_tk(self, ax, lon, lat, icetk):
        """Plot the sea ice thickness where nonzero, with its colorbar."""
        pmesh = ax.pcolormesh(
            lon,
            lat,
            np.ma.masked_where(icetk == 0, icetk),
            cmap=colormap('CET_L7', figure_style.is_dark(ax.figure)),
            vmin=0,
            vmax=5.,
            shading='nearest',
            rasterized=True,
            antialiased=False,
            alpha=1,
            zorder=1.1,
            transform=ccrs.PlateCarree()
        )
        
        cbar = figure_style.colorbar(pmesh, ax=ax, shrink=0.85)
        cbar.set_ticks(np.arange(0, 5.25, 0.5))
        cbar.set_label('Sea ice thickness (m)')
                       
        return pmesh
    
    def map_sea_ice_hemi(self, ax, lon, lat, sic_cdr_hemi, sic_model, model_only=False, cdr_only=False):
        """
        Compare modeled and observed sea ice concentration (SIC) over a hemisphere.
        Masks open water, normalizes binary ice regions, and plots the difference field
        (diverging colors centered on zero), or the model or CDR field alone.
        """
        dark = figure_style.is_dark(ax.figure)
        
        # 1. Mask where both SIC_model and SIC_CDR < 0.15 (open water)
        mask_both_zero = (np.ma.filled(sic_model, 1) < 0.15) & (np.ma.filled(sic_cdr_hemi, 1) < 0.15)
        model_combined_mask = mask_both_zero | np.ma.getmaskarray(sic_model)
        cdr_combined_mask = mask_both_zero | np.ma.getmaskarray(sic_cdr_hemi)

        sic_model_masked = np.ma.masked_where(model_combined_mask, sic_model)
        sic_cdr_masked = np.ma.masked_where(cdr_combined_mask, sic_cdr_hemi)

        """
        # 2. Replace masked elements of SIC_CDR with 0 where SIC_model >= 0.15
        sic_cdr_fixed = np.ma.where(
            (sic_model_masked >= 0.15) & sic_cdr_masked.mask,
            0,
            sic_cdr_masked
        )
        """
        if not model_only and not cdr_only:
            # 3. Replace elements of both fields with 1 where both > 0.15
            both_ice = (np.ma.filled(sic_model_masked, 0) > 0.15) & (np.ma.filled(sic_cdr_masked, 0) > 0.15)
            sic_cdr_fixed   = np.ma.where(both_ice, 1.0, sic_cdr_masked)
            sic_model_fixed = np.ma.where(both_ice, 1.0, sic_model_masked)
            
            # 4. Compute difference (SIC)
            hemi_sie_diff = np.ma.masked_where(sic_model_fixed.mask | sic_cdr_fixed.mask,
                                           sic_model_fixed - sic_cdr_fixed)

            # 5. Plot
            pmesh = ax.pcolormesh(
                lon,
                lat,
                np.ma.masked_where(hemi_sie_diff < 0.05, hemi_sie_diff),
                cmap=figure_style.colormap(figure_style.DIVERGING),
                vmin=-0.5,
                vmax=0.5,
                shading='nearest',
                rasterized=True,
                antialiased=False,
                alpha=1,
                zorder=1.1,
                transform=ccrs.PlateCarree()
            )

            # 6. Colorbar
            cbar = figure_style.colorbar(pmesh, ax=ax, shrink=0.85)
            cbar.set_ticks(np.arange(-0.5, 0.51, 0.1))
            cbar.set_label('Fractional error')
        else:
            if model_only:
                to_plot = sic_model
            elif cdr_only:
                to_plot = sic_cdr_hemi
                        # 5. Plot
            pmesh = ax.pcolormesh(
                lon,
                lat,
                np.ma.masked_where(to_plot == 0, to_plot),
                cmap=colormap('CET_CBTL3', dark),
                vmin=0.,
                vmax=1.,
                shading='nearest',
                rasterized=True,
                antialiased=False,
                alpha=1,
                zorder=1.1,
                transform=ccrs.PlateCarree()
            )

            # 6. Colorbar
            cbar = figure_style.colorbar(pmesh, ax=ax, shrink=0.85)
            cbar.set_ticks(np.arange(0, 1.1, 0.1))
            cbar.set_label('Sea ice fraction')

        return pmesh
                
def run(append=True):
    """Run the SurfaceMapper with command-line arguments.
    """
    surface_mapper = SurfaceMapper(sys.argv[1], sys.argv[2])
    surface_mapper.view_surface()
    surface_mapper.view_toa_ave()
    surface_mapper.view_toa_ave(clearsky=True)
    #surface_mapper.map_soca_obs()
    surface_mapper.map_pwv()
    
    if surface_mapper.do_nh_sea_ice or surface_mapper.do_sh_sea_ice:
        surface_mapper.map_sea_ice()
    
    if append:
        surface_mapper.update_running_total_file(var_list=[
                                           #surface_mapper.pwv_var,
                                           #surface_mapper.lhtfl_var,
                                           #surface_mapper.shtfl_var,
                                           #surface_mapper.sfc_t_var,
                                           surface_mapper.t2m_var,
                                           surface_mapper.snow_cover_var,
                                           surface_mapper.snow_depth_var,
                                           #surface_mapper.precip_rate_var,
                                           #surface_mapper.u_wind_10m_var,
                                           #surface_mapper.v_wind_10m_var,
                                           surface_mapper.soil_t1_var,
                                           surface_mapper.soil_w1_var
                                       ],
                                       time_var='time',
                                       append=True)

def main():
    """Main entry point.
    """
    run()

if __name__=='__main__':
    main()
