"""Tests of the maps of map_sfc.py and map_soca_diags.py, of prepare_topography.py and
of the movie captions of make_movie.py.

The mappers read netCDF files from S3; here they read small in-memory datasets
(FakeDataset). Where their S3, dotenv, netCDF4 and cftime packages are not
installed, they are imported with stand-ins (import_mapper).
"""

import importlib
import sys
import types
import warnings
from datetime import datetime, timedelta
from pathlib import Path

import matplotlib
import numpy as np
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'scripts'))
matplotlib.use('Agg')

import matplotlib.pyplot as plt  # noqa: E402

import figure_style as fs  # noqa: E402
import make_movie  # noqa: E402
import prepare_topography  # noqa: E402


def _num2date(value, units, calendar='standard'):
    unit, _, origin = units.partition(' since ')
    return datetime.fromisoformat(origin.strip()) + timedelta(**{unit: float(value)})


STAND_INS = (
    ('boto3', {}),
    ('botocore', {'UNSIGNED': object()}),
    ('botocore.client', {'Config': object}),
    ('botocore.errorfactory', {'ClientError': Exception}),
    ('dotenv', {'load_dotenv': lambda *args, **kwargs: None}),
    ('netCDF4', {'Dataset': None}),
    ('cftime', {'num2date': _num2date}),
)


def import_mapper(name):
    """Import mapper script ``name``, with stand-ins for the packages in STAND_INS that are
    not installed. The stand-ins leave sys.modules afterwards, so that other packages
    (xarray) do not take them for the real ones."""
    added = []
    for module_name, attributes in STAND_INS:
        try:
            importlib.import_module(module_name)
        except ImportError:
            module = types.ModuleType(module_name)
            module.__dict__.update(attributes)
            sys.modules[module_name] = module
            added.append(module_name)
    try:
        return importlib.import_module(name)
    finally:
        for module_name in added:
            del sys.modules[module_name]


class FakeVariable:
    """A netCDF4 variable: indexing gives masked arrays; attributes are its netCDF attributes."""

    def __init__(self, data, **attributes):
        self.data = np.ma.asarray(data)
        self.__dict__.update(attributes)

    def __getitem__(self, key):
        return self.data[key]


class FakeDataset:
    """A netCDF4 Dataset or group held in memory."""

    def __init__(self, variables=None, groups=None):
        self.variables = {
            name: value if isinstance(value, FakeVariable) else FakeVariable(value)
            for name, value in (variables or {}).items()
        }
        self.groups = groups or {}

    def __getitem__(self, name):
        return self.variables[name]

    def close(self):
        pass


def _opener(datasets):
    return lambda path, *args, **kwargs: datasets[str(path)]


@pytest.fixture
def natural_earth():
    pytest.importorskip('cartopy')
    import cartopy.io.shapereader as shapereader

    try:
        for name in ('land', 'coastline'):
            shapereader.natural_earth('50m', 'physical', name)
    except Exception as error:  # offline without the cartopy data
        pytest.skip(f'Natural Earth 1:50m data not available: {error}')


def _elevation(step=2.0):
    """Synthetic surface elevation (m) in the format of prepare_topography's output."""
    xr = pytest.importorskip('xarray')
    lat = np.arange(-90 + step / 2, 90, step)
    lon = np.arange(-180 + step / 2, 180, step)
    hills = 3000 * np.exp(-((lat[:, None] - 72) / 8) ** 2 - ((lon[None] + 40) / 15) ** 2)
    ridge = 2500 * np.exp(-((lat[:, None] + 20) / 25) ** 2 - ((lon[None] + 68) / 4) ** 2)
    antarctica = np.where(np.abs(lat[:, None] + 80) < 10, 2000.0, -1000.0)
    return xr.DataArray(
        (antarctica + hills + ridge).astype('float32'), {'lat': lat, 'lon': lon},
        ('lat', 'lon'), attrs={'units': 'm', 'source': fs.ETOPO_REFERENCE})


@pytest.fixture
def topography(tmp_path, monkeypatch):
    """$SCORE_TOPOGRAPHY names a prepared elevation file; the per-process cache is empty."""
    path = tmp_path / 'topography.nc'
    _elevation().to_dataset(name='z').to_netcdf(path)
    monkeypatch.setenv(prepare_topography.TOPOGRAPHY_VARIABLE, str(path))
    monkeypatch.setattr(prepare_topography, '_topography', {})
    return path


@pytest.fixture
def saved(monkeypatch):
    """Figures saved with figure_style.save_figure, by PNG name; only PNGs are written."""
    monkeypatch.setenv('SCORE_FIGURE_FORMATS', 'png')
    monkeypatch.setenv('EXPERIMENT_NAME', 'test-experiment')
    records = {}
    save_figure = fs.save_figure

    def record(fig, path, caption, **kwargs):
        result = save_figure(fig, path, caption, **kwargs)
        records[Path(path).name] = fig
        return result

    monkeypatch.setattr(fs, 'save_figure', record)
    return records


def _maps(fig):
    from cartopy.mpl.geoaxes import GeoAxes

    return [ax for ax in fig.axes if isinstance(ax, GeoAxes)]


def _caption(directory, png):
    assert (directory / png).stat().st_size > 0
    return (directory / png).with_suffix('.txt').read_text()


# ---- prepare_topography ----


def _etopo(path, step, units='meters'):
    xr = pytest.importorskip('xarray')
    lat = np.arange(-90 + step / 2, 90, step)
    lon = np.arange(-180 + step / 2, 180, step)
    z = np.add.outer(lat, lon / 1000)
    xr.DataArray(z, {'lat': lat, 'lon': lon}, ('lat', 'lon'),
                 attrs={'units': units}).to_dataset(name='z').to_netcdf(path)
    return z


@pytest.fixture
def small_etopo(monkeypatch):
    """A 10-degree grid stands in for the 60 arc-second ETOPO 2022 grid."""
    monkeypatch.setattr(prepare_topography, 'ETOPO_SHAPE', (18, 36))
    monkeypatch.setattr(prepare_topography, 'ETOPO_STEP', 10.0)


def test_prepare_topography_block_averages_the_etopo_grid(tmp_path, small_etopo):
    xr = pytest.importorskip('xarray')
    z = _etopo(tmp_path / 'etopo.nc', 10.0)
    output = tmp_path / 'topography.nc'
    prepare_topography.main([str(tmp_path / 'etopo.nc'), '--output', str(output),
                             '--resolution', '20'])
    with xr.open_dataset(output) as ds:
        elevation = ds['z'].load()
    assert elevation.dims == ('lat', 'lon') and elevation.shape == (9, 18)
    assert elevation.attrs['units'] == 'm'
    assert elevation.attrs['source'] == fs.ETOPO_REFERENCE
    assert np.allclose(elevation['lat'], np.arange(-80, 90, 20))
    assert np.allclose(elevation, z.reshape(9, 2, 18, 2).mean(axis=(1, 3)), atol=1e-4)


@pytest.mark.parametrize(('step', 'units', 'match'), [
    (10.0, 'feet', 'metres'),
    (20.0, 'm', 'grid'),
])
def test_prepare_topography_needs_the_global_etopo_grid(tmp_path, small_etopo, step, units, match):
    xr = pytest.importorskip('xarray')
    _etopo(tmp_path / 'etopo.nc', step, units)
    with xr.open_dataset(tmp_path / 'etopo.nc') as ds, pytest.raises(ValueError, match=match):
        prepare_topography.open_surface(ds)


def test_maps_fall_back_to_the_preliminary_background_with_one_warning(monkeypatch):
    monkeypatch.delenv(prepare_topography.TOPOGRAPHY_VARIABLE, raising=False)
    monkeypatch.setattr(prepare_topography, '_topography', {})
    with pytest.warns(UserWarning, match='SCORE_TOPOGRAPHY is not set'):
        assert prepare_topography.load_topography() is None
    with warnings.catch_warnings():
        warnings.simplefilter('error')
        assert prepare_topography.load_topography() is None


def test_topography_is_read_once_and_cut_to_the_map(topography):
    pytest.importorskip('cartopy')
    import cartopy.crs as ccrs

    elevation = prepare_topography.load_topography()
    assert elevation.attrs['source'] == fs.ETOPO_REFERENCE
    assert prepare_topography.load_topography() is elevation
    fig = fs.new_figure('single')
    ax = fig.add_subplot(1, 1, 1, projection=fs.cartopy_projection('northern_hemisphere'))
    ax.set_extent([-180, 180, 50, 90], ccrs.PlateCarree())
    cut = prepare_topography.map_topography(ax)
    south = ax.get_extent(ccrs.PlateCarree())[2]
    assert cut['lat'].min() >= south - 1 and cut['lat'].max() > 88
    assert cut.sizes['lon'] == elevation.sizes['lon']
    plt.close(fig)


# ---- map_sfc (fv3gfs_sfc_mapper) ----

LON = np.arange(0.0, 360.0, 3.0)
LAT = np.linspace(-88.0, 88.0, 60)  # cell edges off the poles, as on the FV3 Gaussian grids
TIME = FakeVariable([6.0], units='hours since 2025-01-01 00:00:00', calendar='standard')


def _surface_fields():
    lon, lat = np.meshgrid(LON, LAT)
    rlat, rlon = np.radians(lat), np.radians(lon)
    sun = np.clip(np.cos(rlat) * np.cos(rlon - np.pi / 2), 0, None)  # sun over 90°E
    clouds = 0.3 + 0.25 * np.sin(3 * rlon) ** 2 * np.cos(2 * rlat) ** 2
    land = np.where((np.abs(lat) < 60) & (np.sin(2 * rlon) > 0.5), 1.0, 0.0)
    land = np.where((np.abs(lat) > 70) & (land == 0), 2.0, land)
    icec = np.clip((np.abs(lat) - 62) / 15, 0, 1) * (land != 1)
    return {
        'area': np.radians(3.0) * np.radians(LAT[1] - LAT[0]) * np.cos(rlat),
        'land': land,
        'ulwrf': 120 + 300 * np.cos(rlat) ** 2 + 20 * np.sin(rlon),
        'uswrf': 1000 * sun * clouds,
        'dswrf_ave': 1100 * sun + 1,
        'pressfc': 101325 - 30000 * np.exp(-((lat - 35) / 8) ** 2 - ((lon - 85) / 10) ** 2),
        'pwat': 70 * np.cos(rlat) ** 3 * (0.8 + 0.2 * np.sin(4 * rlon)),
        'lhtfl_ave': 350 * np.cos(rlat) ** 4 * (0.6 + 0.4 * np.cos(2 * rlon)),
        'icec': icec,
        'icetk': 4 * icec,
        'cdr_seaice_ext': np.ma.masked_where(land == 1, np.clip(icec - 0.2 * np.cos(rlon), 0, 1)),
    }


@pytest.fixture
def surface_mapper(tmp_path, monkeypatch):
    """map_sfc.SurfaceMapper of cycle 2025-01-01 06 UTC reading synthetic regridded files."""
    map_sfc = import_mapper('map_sfc')
    fields = _surface_fields()
    cube = {name: values[None] for name, values in fields.items() if name != 'area'}
    grid = {'grid_xt': LON, 'grid_yt': LAT, 'area': fields['area']}
    work, share = tmp_path / 'fv3gfs_sfc_mapper', tmp_path / 'share'
    work.mkdir(), share.mkdir()
    datasets = {
        str(work / 'sfcf006_rgr.nc'): FakeDataset({**grid, 'time': TIME, **cube}),
        str(work / 'sfcf006_rgr_icec.nc'): FakeDataset({**grid, 'time': TIME, **cube}),
        str(share / map_sfc.SHARE_DATA_FILE): FakeDataset({
            **grid,
            'uswrf_ave': cube['uswrf'], 'dswrf_ave': cube['dswrf_ave'],
            'ulwrf_ave': cube['ulwrf'], 'csulftoa': 1.1 * cube['ulwrf'],
            'csusftoa': 0.8 * cube['uswrf'], 'ulwrf_avetoa': 0.9 * cube['ulwrf'],
            'uswrf_avetoa': 1.2 * cube['uswrf'],
        }),
        **{str(work / f'sic_{pole}_ref_rgr.nc'): FakeDataset(
            {**grid, 'cdr_seaice_ext': cube['cdr_seaice_ext']}) for pole in ('nh', 'sh')},
    }
    monkeypatch.setattr(map_sfc, 'Dataset', _opener(datasets))
    mapper = map_sfc.SurfaceMapper.__new__(map_sfc.SurfaceMapper)
    mapper.work_dir, mapper.share_dir = str(work), str(share)
    mapper.integrate, mapper.luminosity_scalar = True, 0.3
    mapper.initial_cycle_point = '20250101T00'
    mapper.parse_datetime('20250101T06')
    mapper.dest_file_path, mapper.do_nh_sea_ice, mapper.do_sh_sea_ice = [], False, False
    mapper.clean_output_files()  # sets the variable names; nothing to regrid
    mapper.dest_file_path = [str(work / 'sfcf006.nc')]
    mapper.rgr_file_path = [str(work / 'sfcf006_rgr.nc')]
    mapper.rgr_file_path_icec = [str(work / 'sfcf006_rgr_icec.nc')]
    mapper.do_nh_sea_ice = mapper.do_sh_sea_ice = True
    mapper.ref_file_path_nh, mapper.ref_file_path_sh = 'sic_nh_20250101.nc', 'sic_sh_20250101.nc'
    mapper.ref_rgr_file_path_nh = str(work / 'sic_nh_ref_rgr.nc')
    mapper.ref_rgr_file_path_sh = str(work / 'sic_sh_ref_rgr.nc')
    return map_sfc, mapper, work, share, datasets


def _kept(fig, map_sfc):
    maps = _maps(fig)
    assert maps and all(ax._keep_projection == map_sfc.KEPT_PROJECTION for ax in maps)
    return maps[0]


def test_surface_frames_are_dark_and_summaries_light(surface_mapper, saved, topography,
                                                     natural_earth):
    map_sfc, mapper, work, share, _ = surface_mapper
    mapper.view_surface()  # the frame, then the summary fv3sfc.png
    mapper.view_toa_ave()
    mapper.view_toa_ave(clearsky=True)
    mapper.view_sfc_albedo()
    frame = saved['fv3sfc_20250101T06.png']
    assert fs.is_dark(frame) and fs.is_mercator(_kept(frame, map_sfc).projection)
    for name in ('fv3sfc.png', 'fv3toa.png', 'fv3toa_cs.png', 'fv3sfc_albedo.png'):
        ax = _kept(saved[name], map_sfc)
        assert not fs.is_dark(saved[name]) and fs.is_mercator(ax.projection)
    assert frame.get_size_inches() == pytest.approx((fs.WIDTHS['ams']['full'],
                                                     map_sfc.MERCATOR_SIZE[1]))
    text = _caption(work, 'fv3sfc_20250101T06.png')
    assert text.startswith('Upward shortwave and longwave radiation at the surface simulated by '
                           'FV3, valid 2025-01-01 06:00:00 UTC')
    assert 'Mercator projection (central meridian 180°E)' in text
    assert 'contours show surface elevation' in text and fs.ETOPO_REFERENCE in text
    assert 'Data: FV3 output file sfcf006.nc of experiment test-experiment.' in text
    assert 'from 2025-01-01 00:00:00 to 2025-01-01 06:00:00 UTC' in _caption(share, 'fv3toa_cs.png')


def test_pwv_and_latent_heat_frames(surface_mapper, saved, topography, natural_earth):
    map_sfc, mapper, work, _, _ = surface_mapper
    mapper.map_pwv()
    for name in ('fv3pwv_20250101T06.png', 'fv3slhf_20250101T06.png'):
        fig = saved[name]
        ax = _kept(fig, map_sfc)
        assert fs.is_dark(fig) and 'Equal Earth' in fs.describe_projection(ax.projection)
        data = [c for c in ax.collections if c.get_cmap().name.endswith('_dark')]
        assert data and all(fs.is_colorcet(c.get_cmap()) for c in data)
    text = _caption(work, 'fv3pwv_20250101T06.png')
    assert 'Precipitable water vapor simulated by FV3, valid 2025-01-01 06:00:00 UTC' in text
    assert 'Equal Earth projection (central meridian 180°E)' in text
    assert 'W m⁻²' in _caption(work, 'fv3slhf_20250101T06.png')


def test_sea_ice_frames_are_dark_polar_maps(surface_mapper, saved, topography, natural_earth):
    map_sfc, mapper, work, _, _ = surface_mapper
    mapper.map_sea_ice()
    kinds = (('fv3', 'sic'), ('modelfv3', 'sic'), ('pm', 'sie'), ('fv3', 'sitk'))
    names = [f'{kind}{hemisphere}{suffix}_20250101T06.png'
             for kind, suffix in kinds for hemisphere in ('nh', 'sh')]
    assert sorted(saved) == sorted(names)
    for name in names:
        ax = _kept(saved[name], map_sfc)
        assert fs.is_dark(saved[name]) and fs.is_polar(ax.projection)
        assert fs.ease_grid(ax.projection) == ('North' if 'nh' in name else 'South')
    error = saved['fv3nhsic_20250101T06.png'].axes[0]
    diverging = fs.colormap(fs.DIVERGING).name
    mesh = next(c for c in error.collections if c.get_cmap().name == diverging)
    assert mesh.norm.vmin == -mesh.norm.vmax
    text = _caption(work, 'fv3shsic_20250101T06.png')
    assert 'Error of the Antarctic sea ice cover' in text and 'CDR file sic_sh_20250101.nc' in text
    assert 'latitudes 75°, 60°S' in text


def test_ocean_diagnostics_over_the_toa_map(surface_mapper, saved, topography, natural_earth):
    map_sfc, mapper, work, _, datasets = surface_mapper
    obs = work.parent / 'store_data_soca_obsfit'
    obs.mkdir()
    (obs / 'ocean_profiles.nc').touch()
    rng = np.random.default_rng(1)
    lat, lon = rng.uniform(-60, 60, 50), rng.uniform(0, 360, 50)
    datasets[str(obs / 'ocean_profiles.nc')] = FakeDataset(groups={
        'MetaData': FakeDataset({'latitude': lat, 'longitude': lon,
                                 'depth': rng.uniform(1, 500, 50)}),
        'ombg': FakeDataset({'waterTemperature': rng.normal(0, 4, 50)}),
        'ObsValue': FakeDataset({'waterTemperature': 15 + 10 * np.cos(np.radians(lat))}),
    })
    mapper.map_soca_obs()
    fig = saved['gdas_analysis_ocean_diags.png']
    ax = _kept(fig, map_sfc)
    assert not fs.is_dark(fig) and fs.has_locations(ax)
    assert 'background minus observation, divided by the observation' in _caption(
        work, 'gdas_analysis_ocean_diags.png')


# ---- map_soca_diags (soca_diags_mapper) ----


def _ioda(lat, lon, var, ombg, units, depth=None, rng=None):
    qc = (rng.uniform(size=lat.size) < 0.1).astype(int)  # a tenth fail quality control
    meta = {'latitude': lat, 'longitude': lon}
    if depth is not None:
        meta['depth'] = depth
    return FakeDataset(groups={
        'MetaData': FakeDataset(meta),
        'ombg': FakeDataset({var: FakeVariable(ombg, units=units)}),
        'EffectiveQC0': FakeDataset({var: qc}),
        'ObsValue': FakeDataset({var: FakeVariable(ombg + 10, units=units)}),
    })


@pytest.fixture
def soca_mapper(tmp_path, monkeypatch):
    """map_soca_diags.SurfaceMapper of cycle 2025-01-01 06 UTC with four diagnostics files."""
    map_soca_diags = import_mapper('map_soca_diags')
    work = tmp_path / 'soca_diags_mapper'
    work.mkdir()
    rng = np.random.default_rng(2)
    n = 420
    lat, lon = rng.uniform(-75, 75, n), rng.uniform(-180, 180, n)
    north, south = rng.uniform(55, 88, n), rng.uniform(-78, -56, n)
    locations = np.repeat(np.arange(n // 6), 6)  # profiles: six observations per location
    depth = np.tile([2.0, 5.0, 30.0, 60.0, 700.0, 900.0], n // 6)  # none in 100–500 m
    datasets = {
        'sst_viirs_n20_l3u.nc': _ioda(lat, lon, 'seaSurfaceTemperature', rng.normal(0, 0.7, n),
                                      'degC', rng=rng),
        'icec_amsr2_north.nc': _ioda(north, lon, 'seaIceFraction', rng.normal(0, 0.3, n), '1',
                                     rng=rng),
        'icec_amsr2_south.nc': _ioda(south, lon, 'seaIceFraction', rng.normal(0, 0.3, n), '1',
                                     rng=rng),
        'insitu_profile_argo.nc': _ioda(lat[locations], lon[locations], 'waterTemperature',
                                        rng.normal(0, 0.8, n), 'degC', depth=depth, rng=rng),
    }
    for name in datasets:
        (work / name).touch()
    monkeypatch.setattr(map_soca_diags, 'Dataset',
                        _opener({str(work / name): data for name, data in datasets.items()}))
    mapper = map_soca_diags.SurfaceMapper.__new__(map_soca_diags.SurfaceMapper)
    mapper.work_dir = str(work)
    mapper.initial_cycle_point = '20250101T00'
    mapper.parse_datetime('20250101T06')
    return map_soca_diags, mapper, work


def test_soca_maps_follow_the_projection_and_movie_rules(soca_mapper, saved, topography,
                                                         natural_earth):
    map_soca_diags, mapper, work = soca_mapper
    mapper.map_soca_obs()
    sst = saved['sst_viirs_n20_l3u_2025010106_sfc.png']
    (ax,) = _maps(sst)
    assert fs.is_dark(sst) and fs.is_mercator(ax.projection) and fs.has_locations(ax)
    assert np.allclose(ax.get_extent(map_soca_diags.ccrs.PlateCarree())[2:], (-80, 80), atol=0.1)
    for hemisphere, name in (('North', 'icec_amsr2_north'), ('South', 'icec_amsr2_south')):
        fig = saved[f'{name}_2025010106_sfc.png']
        (ax,) = _maps(fig)
        assert not fs.is_dark(fig) and fs.ease_grid(ax.projection) == hemisphere
    for statistic in ('mean', 'std'):
        fig = saved[f'insitu_profile_argo_2025010106_Depth_{statistic}.png']
        maps = _maps(fig)
        assert len(maps) == 3 and not fs.is_dark(fig)  # the empty 100–500 m bin is a note
        assert all(fs.is_mercator(ax.projection) and fs.has_locations(ax) for ax in maps)
        assert any(text.get_text() == '100–500 m: no data' for ax in fig.axes for text in ax.texts)
    text = _caption(work, 'sst_viirs_n20_l3u_2025010106_sfc.png')
    assert text.startswith('Observation minus background (O − B) of seaSurfaceTemperature at the '
                           'locations of the sst_viirs_n20_l3u observations, cycle '
                           '2025-01-01 06:00:00 UTC.')
    assert 'from −1 to 1 °C (a fixed limit)' in text
    assert 'Mercator projection (central meridian 200°E)' in text
    assert 'The title gives the largest and smallest O − B of the' in text
    text = _caption(work, 'icec_amsr2_north_2025010106_sfc.png')
    assert 'NSIDC EASE-Grid 2.0 North (EPSG:6931)' in text
    text = _caption(work, 'insitu_profile_argo_2025010106_Depth_std.png')
    assert 'sample standard deviation (N − 1)' in text and 'Panel titles give' in text


# ---- make_movie ----


def _frames(directory, count=3):
    frames = []
    for index in range(count):
        frame = directory / f'fv3pwv_2025010{index + 1}T00.png'
        frame.write_bytes(b'png')
        frames.append(str(frame))
    (directory / 'fv3pwv_20250101T00.txt').write_text('Precipitable water vapor. Map projection: '
                                                      'Equal Earth.\n')
    return frames


def test_movie_caption_gives_the_timeline_and_the_first_caption(tmp_path):
    frames = _frames(tmp_path)
    path = make_movie.write_caption(frames, 2, str(tmp_path / 'pwv.mp4'))
    assert path == str(tmp_path / 'pwv.txt')
    text = Path(path).read_text()
    assert text.startswith('Movie pwv.mp4: 3 frames at 2 frames per second, 1.5 s long, from '
                           'fv3pwv_20250101T00.png (first frame) to fv3pwv_20250103T00.png '
                           '(last frame).\nEach frame is one of the PNG files listed below, '
                           'scaled to 1920 pixels wide and shown for 0.5 s in the order listed.')
    assert 'Caption of the first frame (fv3pwv_20250101T00.png):\nPrecipitable water vapor.' in text
    assert text.endswith(f'0.00 s  {frames[0]}\n0.50 s  {frames[1]}\n1.00 s  {frames[2]}\n')


@pytest.mark.parametrize('status', [0, 256])
def test_make_movie_captions_the_movie_ffmpeg_made(tmp_path, monkeypatch, status):
    frames = _frames(tmp_path)
    movie = tmp_path / 'pwv.mpg'
    commands = []
    monkeypatch.setattr(sys, 'argv', ['make_movie.py', '-r=10', f'-o={movie}', *frames])
    monkeypatch.setattr(make_movie.shutil, 'copyfile', lambda *args: None)
    monkeypatch.setattr(make_movie.os, 'system', lambda command: commands.append(command) or status)
    iglob = make_movie.glob.iglob  # glob.glob uses it too
    monkeypatch.setattr(make_movie.glob, 'iglob', lambda pattern, **kwargs: (
        iter([]) if pattern == '/tmp/img_*.png' else iglob(pattern, **kwargs)))
    make_movie.main()
    # movies 1920 pixels wide (even height) in yuv420p, which browsers play, at the old bitrate
    assert commands == [f'ffmpeg -r 10 -i /tmp/img_%08d.png -vf scale=1920:-2 -pix_fmt yuv420p '
                        f'-b:v 2400k {movie}']
    caption = tmp_path / 'pwv.txt'
    assert caption.exists() == (status == 0)
    if status == 0:
        assert '3 frames at 10 frames per second, 0.3 s long' in caption.read_text()
