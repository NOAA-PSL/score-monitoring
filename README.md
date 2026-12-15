# Score Monitoring Suite 

cylc based workflow software for monitoring reanalysis scout runs and 
experiments

Development on this repo is ongoing and more features will be added. Currently, 
it is able to register database metadata, store all file counts for an aws s3 
bucket, and harvest and store metrics from GSI analysis logs via cylc cycles. 

This repo contains a cylc workflow and python scripts. It is dependent on the 
score-db and score-hv repositories, which have installable python packages.

# Structure

## Cylc Workflow
For the cylc workflow, users should specify the parameters in a flow.cylc file 
prior to runs configured to their use case. The cylc workflow will cycle through a 
given time period and run a file check in aws s3 (via python script) against 
the bucket specified in the .env in the parameters. If the file check fails, 
finds no files, or finds files are less than 30 minutes old, the cylc task will 
fail and retry.  After the file check is done, additional tasks will run such 
as storing file counts or GSI statistics as specified in the suite graph and 
stats parameters.

**Additional Test Workflow:** As part of the validation process for the 
environment setup, the suite includes a lightweight demonstration that tests 
the correct importation and operation of numpy and scipy. This process runs 
corresponding test suites on these libraries, ensuring the environment is 
properly configured for scientific computing tasks. These tests are executed 
on the default platform (e.g., background) and on the "batch_partition",
which should be properly configured in the global.cylc configuration file.
For more information on configuration, refer to:
https://cylc.github.io/cylc-doc/stable/html/reference/config/global.html

For example:

test_numpy: Runs a numpy test suite to check the installation of numpy.
test_scipy: Runs a scipy test suite to check the installation of scipy.
Both tasks are executed as part of the overall Cylc workflow and are run with 
a time limit of 6 hours.

## Python Scripts
Most of the python scripts are called via the cylc suite, except the 
db-registration.py script which must be run independently by the user as 
necessary. db-registration.py should be run on the first time using a specific 
variable in which the metadata must be first stored in the database, prior to 
running the cylc suite. Scripts called via the stats parameter in the cylc 
suite must be titled in the format of db_{stat}.py where stat is the same name 
that is listed under the stats parameter. 

The db-registration script will store the provided metadata into the database 
for experiments, storage locations, file types, and metric types. This metadata 
is requird in the database to store file counts and metrics. Each experiment, 
storage location, file type, and metric type will only need to be registered 
once. Usage of the script is dependent on the users specific use case and must 
be edited for the user defined input prior to each run. It is also possible the 
user may only want to register one type of metadata and in those cases the 
other function calls should be commented out in the main() function. For 
example, if you only need to add a new file type and metric type, you'd edit 
the file type metadata in the register_file_type() function and the metric type 
metadata in the register_metric_type() function and then comment out the 
register_experiment() and register_storage_location() functions from the main() 
function "#register_experiment() and #register_storage_location()".

### Maps and movies
map_sfc.py (task fv3gfs_sfc_mapper) and map_soca_diags.py (task 
soca_diags_mapper) draw their maps with scripts/figure_style.py: AMS figure 
widths, colorCET colour maps, labeled latitude-longitude gridlines, a scale 
bar, and a PDF and a caption (.txt) next to each PNG. The per-cycle maps that 
feed movies (those of map_sfc.py and the sst_* surface maps of 
map_soca_diags.py) use the dark theme. make_movie.py writes the caption of a 
movie (its timeline, frames and the first frame's caption) next to it.

The map background is surface elevation contours from ETOPO 2022. Prepare 
them once from the global 60 arc-second ETOPO 2022 surface elevation netCDF 
(see the download link in scripts/prepare_topography.py) and name the result 
in the environment variable SCORE_TOPOGRAPHY of the map tasks, e.g. in the 
.env file:

```
python scripts/prepare_topography.py ETOPO_2022_v1_60s_N90W180_surface.nc --output etopo2022_surface_0.25deg.nc
SCORE_TOPOGRAPHY = '/path/to/etopo2022_surface_0.25deg.nc'
```

Without SCORE_TOPOGRAPHY, the maps get a preliminary Natural Earth 
background, labeled as such in their captions. Set SCORE_FIGURE_FORMATS=png 
to write the PNGs and captions without the PDFs.

## Observation Usage Dashboard
`scripts/obs_usage_dashboard.py` draws stop-light charts of every satellite
radiance sensor, ozone sensor and conventional (PrepBUFR) data type, one page
per month, with separate figures for each group (see *Figures* below). For
each GSI cycle it compares the **intended** usage in
build_gsinfo (satinfo/ozinfo/convinfo `iuse`) with what GSI **actually did**
according to that cycle's gsistat log. It answers "were the observations we
intend to assimilate staged and assimilated, and the ones we intend to
monitor left unassimilated?"; observation counts are already plotted by
score-plotting. In production a cylc task records every cycle in a small
file archive and the dashboard is drawn from it (see *Production* below);
neither uses score-db. For a quick look at a directory of gsistat logs:

```
python scripts/obs_usage_dashboard.py --gsistat-dir /path/to/gsistats \
    --start 2015-05 --end 2015-05 --title "scout run 1.0" --output-dir dashboard
```

* One gsistat log per cycle is expected, named by the strftime pattern
  `--file-format` (default `$OBS_USAGE_FILE_FORMAT` or
  `gsistats.%Y%m%d%H_control`); `--cycle-hours` sets the cycle interval.
  Missing or unreadable logs are drawn grey.
* `--resolution cycle` (default) draws one column per cycle and one page per
  month. `--resolution month` draws one column per month; a month is only
  green if every cycle was, and cells show how many cycles failed.
* Intent comes from [build_gsinfo-fix](https://github.com/NOAA-PSL/build_gsinfo-fix),
  branch `psl-develop`, using the dated file in effect at each cycle. Use
  `--gsinfo-ref` for another branch, tag or commit, and `--gsinfo` for
  another repository URL (e.g. `https://github.com/NOAA-PSL/build_gsinfo.git`)
  or a local clone (`--gsinfo-ref ''` reads its working tree as-is). Remote
  repositories are cached under `--cache-dir` (default
  `~/.cache/score-monitoring`).
* A satellite sensor is one row: if any intended channel is not assimilated
  the sensor is not green for that cycle. A channel counts as assimilated
  only when its per-channel `nobs_used` is positive **and** its variance is
  positive; GSI prints a negative variance for channels it did not
  assimilate, including channels it switched off after the `RADINFO_READ`
  echo (e.g. no bias-correction coefficients). `--iterations` chooses which GSI
  outer iterations must show assimilation (default: all). An ozone sensor is
  checked as a whole (its `o-g` summary must show obs assimilated in each of
  those iterations); its levels are not checked individually.
* Rows never intended and never used are hidden unless `--show-inactive`.
* Outputs per page: the figures `*_radiance.png`, `*_ozone.png` and
  `*_conventional.png` (`*_conventional_p1.png`, `_p2`, ... when split), each
  with a caption (`*.txt`) next to it (and a vector PDF, `*.pdf`, with
  `--format png pdf`), a
  `*_status.csv` (status per row and column, with failing-cycle counts), an
  `*_evidence.csv` (per-cycle reasons and the gsistat file used) and a
  `*_summary.json` (provenance, counts and the figures written).

| Colour | Status | Meaning |
|---|---|---|
| green | assimilated | intended for assimilation and assimilated |
| red | not used | intended for assimilation but not staged, or staged and not assimilated |
| amber | partial | intended; only some channels, subtypes or iterations assimilated |
| black | unexpected | not intended for assimilation but assimilated |
| turquoise | monitored | intended for monitoring; staged and not assimilated |
| white | unused | not intended and not used |
| grey | missing | gsistat log missing or unreadable |

A ◆ after a row name means the `use` flags in the run's gsistat log differ
from build_gsinfo. The colours follow the figure style guides in priority
order (AMS and AGU accessibility, then CU Boulder, then CIRES): black, white,
CU Boulder light grey (#A2A4A3), CIRES green (#336666) and turquoise
(#3399CC). The brands have no red or amber, so these come from Crameri's
Scientific colour maps, which AGU recommends: lajollaS red (#D0614C) and
bamakoS amber (#E3C961). Every pair stays distinguishable for normal vision
and simulated protanopia, deuteranopia and tritanopia (CIE76 ΔE ≥ 25,
`figure_style.min_color_difference`). Cell text is black or white, whichever
contrasts more with the fill (at least 4.5:1). The change figures use the same
colours, and the legend and caption name every status.

Limitations: build_gsinfo-fix has no dated convinfo before 2022, so earlier
cycles are judged against `convinfo/1900010100` (the merged convinfo), which
also lists platforms not yet launched. Conventional rows cover the types GSI
summarises in gsistat (ps, t, q, uv, gps, pw, sst, tcp); other convinfo
types cannot be checked.

**Figures.** Each page is drawn as separate satellite radiance, ozone and
conventional figures, so the text stays legible at print size. A group too
long for one figure is split into parts (`_p1`, `_p2`, ...); conventional
parts keep each variable (ps, t, q, uv, gps, pw, sst, tcp) whole where it fits, with a gap
between variables.

* Figures follow the shared figure style (`scripts/figure_style.py`,
  `share/mplstyle`) and the [AMS figure guidelines](https://www.ametsoc.org/ams/publications/author-information/figure-information-for-authors/):
  `--width` 3.1667, 4.5, 5.5 or 6.5 in (19, 27, 33 or 39 picas, one column
  to full page; default 6.5), at most 9 in deep, and text at its printed
  size (`--font-size`, default the style's 8 pt; titles 1-2 pt larger,
  legends 1 pt smaller). Each part holds as many rows as fit in 9 in; text
  so large that no row fits is an error. Titles stay in these operational
  figures.
* By default `figure_style.save_figure` checks each figure and writes a
  600 ppi PNG and the caption (`.txt`: what is shown, the status categories,
  the period and resolution, and the archive or logs the records come from);
  with `pdf` in `--format` it adds a vector PDF (fonts embedded, the cells
  rasterized at 600 ppi). `--format` takes any of `png pdf svg eps tif`
  (default `png`, as on the web) and
  `--dpi` sets the resolution of PNG and TIFF files (default 600); other
  formats, and PNGs at another `--dpi`, are written directly. A caption is
  written with every figure.
* Branding follows [CU Boulder](https://www.colorado.edu/imc/cu-boulder-brand/visual-identity)
  and the [CIRES style guide](https://ciresconnect.colorado.edu/cires-style-guide):
  - CIRES dark blue (#333666) titles;
  - CU Boulder dark and light grays (#565A5C, #A2A4A3) for text and rules;
  - CU Gold (#CFB87C) and CIRES turquoise (#3399CC, 50% tint) source strips;
  - CU Boulder light grey and CIRES green and turquoise status colours, with
    Crameri red and amber where the brands have none (see the table above).
* The font is the first installed font of the figure style's list
  (`font.sans-serif` in `share/mplstyle/ams_agu_cu_cires.mplstyle`: Helvetica,
  Arial and their metric clones first). `--font NAME` (`$OBS_USAGE_FONT`)
  picks another font, and `--font-dir` (`$OBS_USAGE_FONT_DIR`) adds `.ttf`
  files, e.g. Arial or Helvetica where they are not installed.

### Production: record every cycle, chart from the archive
The `obs_usage` task of `cylc_scout_gdas_gsi_soca_diags/flow.cylc` runs
`obs_usage_record.py`, which appends one compact record per cycle to a file
archive. A record holds the intent, outcome and failure reasons of every row,
plus provenance. The task is optional (`obs_usage?`), so it never stalls the
workflow. The workflow has two modes, chosen when it is started:

* `full` (default, production): one cycle at a time (`runahead limit = P0`).
  `store_data` downloads, harvests and uploads to score-db, then
  `store_data<stats=gsi_obsfit> => obs_usage?` records the cycle from the
  gsistat log that was just downloaded.
* `catchup` (retrospective analysis, e.g. after fixing an obs config, without
  re-running the monitoring suite): the graph is just `obs_usage?`. Each
  cycle downloads only its gsistat log from S3 and records it. There are no
  file checks, harvesting, mapper or score-db.

  Cycles are independent, so up to `CATCHUP_JOBS` (default 32) run at once:
  a cylc queue caps the concurrent downloads, and a runahead limit of
  4 x `CATCHUP_JOBS` cycles keeps the queue full.

Run a catch-up as its own workflow with the same environment file, so its
records join the stream's archive:

```
cylc vip cylc_scout_gdas_gsi_soca_diags --workflow-name stream1993_catchup \
    --set "MODE='catchup'" --set CATCHUP_JOBS=32 \
    --initial-cycle-point 19930101T00 --final-cycle-point 19961231T18
cylc clean stream1993_catchup   # once finished; the archive is not in cylc-run
```

* A catch-up cycle that fails (e.g. no log in S3) does not retry or hold up
  other cycles; the dashboard shows it grey. While the workflow runs,
  `cylc trigger stream1993_catchup//19930312T06/obs_usage` re-runs it.
  Afterwards, re-record it as below.
* Appends hold an exclusive `flock` for a fraction of a second, so any number
  of concurrent tasks can share the archive. Its directory must be on a
  filesystem with working `flock` across the hosts the tasks run on: local
  disk, NFSv4, or Lustre mounted with `flock`.
* Measured with a local S3 server on 2 CPUs: a catch-up of 124 cycles ran up
  to 23 jobs at once and took 112 s. Each task used about 0.5 CPU-s and
  25 MB of memory, and downloaded its 3.6 MB log in 0.4 s. At scale the
  limit is S3 bandwidth (1988 to present is about 55,000 logs, or 200 GB),
  cylc job submission (about 1 CPU-s per job) or the cores available,
  whichever is slowest; set `CATCHUP_JOBS` to match.

* In `full` mode, the gsistat log already downloaded by
  `store_data_gsi_obsfit` is reused (tasks listed in
  `$OBS_USAGE_GSISTAT_TASKS`). It is only downloaded from S3, into a private
  temporary directory that is always removed, if no such copy exists, as in
  `catchup` mode.
* Environment file: `OBS_USAGE_ARCHIVE_DIR` (required; keep it outside
  `cylc-run` so `cylc clean` cannot remove it) and `EXPERIMENT_NAME` (one
  archive directory per experiment: keep it the same for every install and
  run of a stream). Optional: `OBS_USAGE_GSINFO_URL` and
  `OBS_USAGE_GSINFO_REF` (default build_gsinfo-fix `psl-develop`),
  `OBS_USAGE_ITERATIONS`, `OBS_USAGE_CACHE` and
  `OBS_USAGE_GSINFO_REFRESH_MINUTES` (git fetches at most every 60 minutes).
* Archive layout: `$OBS_USAGE_ARCHIVE_DIR/<EXPERIMENT_NAME>/YYYY/YYYYMM.jsonl.gz`,
  one gzip member per record (`zcat` reads it). Records are only appended,
  never replaced, so every version stays available.
* Re-record or backfill outside cylc with `obs_usage_record.py CYCLE ENV_FILE
  --gsistat FILE --workflow-id NAME_installN/runM`.

**Versions.** For each cycle the dashboard uses the newest record (the most
recently created; the last appended on a tie). Each of these replaces only
the cycles it records, and all other cycles keep their earlier records:
* a rewound run (`runN`);
* a new install (`..._installN`);
* a catch-up workflow.

Strips above the chart show the cylc install/run of every column, and the
workflow name when more than one workflow recorded the page.

`--as-of TIME` draws the version current at an earlier time. `--upto
installN/runM` ignores later installs and runs of any workflow name, so
prefer `--as-of` once catch-up workflows have recorded cycles.
`--compare-as-of` / `--compare-upto` add `*_change` figures (e.g.
`*_radiance_change.png`) and a `*_changes.csv` of what was fixed or got
worse since then (e.g. after correcting an obs config and catching up).

```
python scripts/obs_usage_dashboard.py --archive $OBS_USAGE_ARCHIVE_DIR \
    --experiment $EXPERIMENT_NAME --start 1993-01 --end 1996-12 \
    --resolution month --output-dir dashboard
python scripts/obs_usage_dashboard.py --archive $OBS_USAGE_ARCHIVE_DIR \
    --experiment $EXPERIMENT_NAME --start 1993-01 --end 1996-12 \
    --changed-only --output-dir dashboard
```

The first command draws the monthly overview, the second one page per month
of 6-hourly cycles. `--changed-only` skips pages whose records did not change
since the last run into the same `--output-dir`, so these can run from cron
(e.g. daily) instead of in every cycle.

**Streams.** Each reanalysis stream (1988, 1993, ...) is its own experiment
and gets its own charts. To chart the full period, list the streams oldest
first:

```
python scripts/obs_usage_dashboard.py --archive $OBS_USAGE_ARCHIVE_DIR \
    --experiment stream1988 stream1993@1993 stream1997@1997 ... stream2023@2023 \
    --start 1988-01 --end 2025-12 --resolution month --output-dir dashboard_full
```

`NAME@START` (`YYYY`, `YYYY-MM`, `YYYY-MM-DD` or `YYYYMMDDHH`) uses a stream
from START on, replacing the older stream, so spin-up periods are not shown.
Without a START, the oldest stream that recorded a cycle is used. The source
strip then also shows the experiment.

**Cost.** A record is about 1.2 kB, so 1988-2025 (55,520 cycles) is about
66 MB in 456 monthly files. In `full` mode, recording adds no S3 downloads.
One month of 6-hourly cycles (5 figures) takes about 3 s to draw, a 5-year
monthly overview about 8 s and the 38-year overview about 70 s (260 MB of
memory) as 300 dpi PNGs; 600 ppi PNGs with PDFs took about 2.5
times as long in a test with synthetic records.

# How To Run a Workflow

## Setup

### **1. Install score-db and score-hv**
While some of the functionality of score-monitoring does not require database 
interactions, if using the db related code (most of the scripts and all of the 
data storage functionality), then the score-db and score-hv modules must be 
installed. Before installing the suite-db package, you will need to create a 
.env file in score-db based on the repository example and obtain the database 
password from the administrator. Note that this .env file should be placed with 
the package source code (src/score_db/.env) for pip installs. See the score-db 
[README](https://github.com/NOAA-PSL/score-db?tab=readme-ov-file#installation-and-environment-setup) installation step 5 for more details.

To install, download the packages from 
[score-db](https://github.com/NOAA-PSL/score-db) and 
[score-hv](https://github.com/NOAA-PSL/score-hv). It is highly recommended to 
install the repositoritories into a conda environment.

```
git clone https://github.com/NOAA-PSL/score-db
cd score-db
pip install .
```

```
git clone https://github.com/NOAA-PSL/score-hv
cd score-hv
pip install .
```

### **2. Create the .env file**

The user must define a '.env-*' file in score-monitoring containing the 
appropriate information based on .env-example. The name of the file may be 
anything starting with .env-{user's choice}. This name will be passed into the 
code as a variable in the next step. This information will be referenced 
throughout the suite as needed. 

.env-* file format: 
```
EXPERIMENT_NAME = 'EXAMPLE-EXPERIMENT-NAME'
EXPERIMENT_WALLCLOCK_START = '2023-01-22 09:22:05'
STORAGE_LOCATION_BUCKET = 's3-bucket'
STORAGE_LOCATION_PLATFORM = 'aws_s3'
STORAGE_LOCATION_KEY = 'location/date_format/sub-directories' # no trailing "/"
AWS_ACCESS_KEY_ID = ''
AWS_SECRET_ACCESS_KEY = ''
GSI_FIT_FILE_NAME_FORMAT = 'gsistats.%Y%m%d%H_control'
OBS_USAGE_ARCHIVE_DIR = '~/obs_usage_archive' # obs usage records (obs_usage_record.py); outside cylc-run
```

OBS_USAGE_ARCHIVE_DIR is only needed by the obs_usage task (see
[Observation Usage Dashboard](#observation-usage-dashboard)).
EXPERIMENT_NAME and EXPERIMENT_WALLCLOCK_START are user defined values which 
are used for registering experiments and then referencing that experiment when 
storing other data, including file counts and metrics. Once registered, these 
values need to stay consistent.
STORAGE_LOCATION_BUCKET is the root name of the S3 bucket, this must match what 
is in AWS.
STORAGE_LOCATION_PLATFORM is a metadata value used for referencing the storage 
location for registration and file counts.
STORAGE_LOCATION_KEY is the key location in the S3 bucket beneath the root to 
be used. This will be used for metadata registration and pulling data. The 
value can be an empty string if the top of the S3 bucket is being used and no 
'/' should be in the front of the key or at the end of the key. It should 
include any year, month, and date string replacement values using standard 
format codes (e.g., %Y/%m/%Y%m%d%H for the string formatted as 
[YYYY]/[MM]/[YYYYMMDDHH]). Documentation for Python's datetime format codes are 
provided at 
[https://docs.python.org/3/library/datetime.html#strftime-and-strptime-format-codes](https://docs.python.org/3/library/datetime.html#strftime-and-strptime-format-codes).

### **3. Copy python scripts into workflow directory**
The cylc workflow script calls other python scripts (stored in the scripts 
directory), which contain lower level calls to score-hv and to score-db. To
make a workflow aware of these scripts, first you need to copy them into a bin/ 
folder under a workflow directory. The "install_scripts.sh" bash tool can
be used to safely copy these files to a specified workflow directory. Run it 
from the top of the repository; it also copies the matplotlib style sheets of 
share/mplstyle into bin/style_lib/, where the map scripts (figure_style.py) 
look for them.

```
./install_scripts.sh PATH-TO-WOFKLOW-DIR
```

### **4. Modify the cylc workflow**
The cylc workflow script has four pieces of information that the user should define: 
email, cycle times, .env-* file name, and (if desired) stats to run data 
collection on. These values are found in (or just below) the parameters section 
of the top of the *flow.cylc* file, which is located under a cylc workflow 
directory. An example workflow directory is provided at cylc8_test_flow.

```
# parameters 
{% set MAIL_ADDRESS = 'first.last@noaa.gov' %}
{% set INITIAL_CYCLE_POINT = '20090501T06' %}
{% set FINAL_CYCLE_POINT = '20090503T18' %}
{% set ENV_PATH = '../.env-example' %}
```

Modify each of these values to be appropriate for your user and experiment. The 
email address is used to notify the user of task failures. The ENV_PATH value 
should be relative to the locaion of the *flow.cylc* file, likely starting with 
'../.env-*' if following the example pattern and location of .env-example. 

If desired, the user can change with stats will be stored based on the 
paramater 'stats' found under '[task parameters]'. By default, this list is 
already updated with all current values available. stat values must be 
associated with a script of the form db_{stat}.py in the scripts folder to be 
valid. All values listed under stats will be stored via the store_data step of 
the cylc graph.

```
[task parameters]
	stats = file_count, soca_obsfit
```

### **5. Register relevant information in the database**

If necessary, information may need to be pre-registered into the database for 
your cylc suite to store values correctly. Values which must be pre-regsitered 
in the database include metadata abbout experiments, storage locations, file 
types, and metric types. Each item must only be registered once and does not 
need to be re-registered for each run. 

To register values, update the appropriate function in *db-registration.py* and 
run the script using python3. Values which need to be updated by the user are 
flagged with a comment *#USER DEFINED VARIABLES* and closed with *#END USER 
DEFINED VARIABLES*.  

Experiment metadata will need to be registered once before storing any other 
data connected to the experiment. Experiment name and wallclock start are used 
as references and are pulled from the .env file for consistency.

Storage location metadata will need to registered when using a new bucket for 
the first time or a different key within a bucket for the first time, i.e. if 
changing any of the values referenced in the .env instead of the script.

File type metadata will need to be registered if a different file type is being 
used for the file count script.

Metric type metadata will need to be registered when harvesting new metrics, 
such as using the inc_logs script or when a new harvester functionality is 
added.

Depending on which values need to be registered, the user must first 
comment/uncomment function calls in the main() function as found below: 

```
    #USER SHOULD COMMENT / UNCOMMENT CALLS AS APPROPRIATE
    register_experiment("USER DEFINED INPUT FOR EXPERIMENT DESCRIPTION")
    register_storage_location()
    register_file_type()
    register_metric_type()
```

In order to run the script, the anaconda3 module must be active. If needed, 
please see the steps to load modules in step 6. 

Registration is run by calling the db-registration.py script with the .env file 
written in step 2 in place of the .env-example.

```
python db-registration.py ../.env-example
```

## Running a Workflow 

### **6. Install the workflow** 

Install a workflow by running the 'install' command after confirming the 
flow.cylc script is valid. 

```
cylc validate PATH-TO-WORKFLOW-DIRECTORY
cylc install PATH-TO-WORKFLOW-DIRECTORY
```

### **7. Run the workflow**
Once installed, a workflow can be run using cylc commands. For the full list of 
commands to use, see the Cylc documentation.

```
cylc play WORKFLOW
```

### **8. Monitor the workflow**
While a workflow is running, you have the option to monitor the process using 
cylc's terminal user interface, or by checking the files in the job output 
folders. 

```
cylc tui WORKFLOW
```

### **9. Handling failures**
Some failures are expected in the design of a workflow, particularly if files 
have not populated in the source storage location. 

If the storage location does not contain any files or if any of the files are 
less than 30 minutes old, the FILE CHECK task will purposely fail and retry. 
This will continue for a specified number of trys to allow files to populate 
over time as necessary before the suite will completely fail. 

If one of the store data tasks fails, they will also retry. If the calls to 
score-db fail, then the task will also fail. 

If a task fails, the job.out and job.err file outputs in the cylc work output 
folders will contain print out data that can be useful in diagnosing additional 
issues. You can read the logs under the cylc-run directory under the name of 
the example-suite.

For example, looking up the logs of the file_check would be under:

```
cd $HOME/cylc-run/WORKFLOW/run1/log/job/CYCLE_TIME/file_check/NN/
cat job.out
cat job.err
```
where CYCLE_TIME is the cycle you'd like to see such as 20050101T00.

### **10. Stop the workflow**
If you need to stop a workflow while it's running, you can call the cylc stop 
command. 

```
cylc stop WORKFLOW
```

If you need a workflow to stop immediately and stop any running tasks at the 
--now flags. One --now will stop after the task completes and two --now --now 
flags will interrupt the currently running task to stop immediately.

```
cylc stop --now --now WORKFLOW
```