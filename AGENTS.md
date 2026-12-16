# AGENTS.md

Read this at the start of every session; Copilot and other coding agents load
it automatically. It describes how SCORE runs on the cloud cluster and the
rules for working there. Task status belongs in issues, not here.

## SCORE cloud cluster (shared section)

Keep this section identical in NOAA-PSL/score-monitoring and
NOAA-PSL/score-plotting.

### Storage: what survives a crash

- **Persistent:** `/media/darr`. It holds:
  - the source checkouts (`/media/darr/src`);
  - each user's own source code and scripts (`/media/darr/share/$USER`),
    which are kept there instead of in home;
  - micromamba (`/media/darr/bin/micromamba`, root prefix
    `/media/darr/opt/micromamba`) and its environments;
  - the site configuration (`/media/darr/etc`);
  - the results (`/media/darr/results`, `/media/darr/results_beta`).

  Cylc run directories are on `/media/f_input_reanal_prod_data` (see below).

  `/media/darr` is nearly full (98 %, about 100 GB free, in December 2026).
  Check `df -h /media/darr` before writing large output, keep scratch output
  small, and remove it when done.
- **Ephemeral:** home directories and crontabs are destroyed when the cluster
  crashes or is rebuilt. Home holds only:
  - `~/.bashrc` and `~/.bash_profile`;
  - `~/cylc-run` (the links to the run directories);
  - git and editor settings (`~/.gitconfig`, `~/.vim`), which users restore
    with their own setup scripts;
  - logs of sbatch jobs started from cron.

  Never keep anything that must survive in home, and never edit the profiles
  there.

### The login node

- It has little memory. If a process exhausts it, the whole cluster crashes
  and home is wiped.
- Use it only for git, the scheduler (`sbatch`, `squeue`, `sacct`,
  `scancel`) and short log reads (`grep`, `tail`). Never run score-db
  queries, plotting, test suites or other heavy Python there.
- Everything else runs as a Slurm job on a compute node, as in production.
  The partitions are:
  - `medmem`: always on;
  - `batch`: autoscaled, takes about 5 minutes to boot;
  - `bigmem`.
- Email does not work. Use `--mail-type=NONE` and an empty `MAILTO`, and
  check jobs with `sacct`, `squeue` and their logs.

### Recovery after a crash

- After a rebuild, the maintainer runs one of the setup scripts in
  `/media/darr/etc`. Each script runs `micromamba shell init`, which writes
  the micromamba block into `~/.bashrc`. It then appends `module load gnu`
  and a `micromamba activate` line to `~/.bash_profile`; the two SCORE
  scripts also append the Cylc settings below.
  - `append_bashrc_install_score.bash`: the micromamba in `/media/darr`;
    activates `darr_score_sqlalchemy1_env` (production).
  - `append_bashrc.bash`: the same, but activates `darr_sqlalchemy1_env`. It
    also appends `. ~/.bashrc` to `~/.bash_profile`, which its comment says
    is needed on contrib.
  - `append_bashrc_user.bash`: a personal micromamba under
    `/media/darr/share/$USER`; activates `darr_replay_eval_env`. Not for
    SCORE, and no Cylc settings.

  None of them activates `darr_score_sqlalchemy1_dev_env`. Users keep their
  own copies under `/media/darr/share/$USER` (at the top level or in
  `scripts/`), and a copy can differ from the one in `/media/darr/etc`. The
  maintainer's copy of `append_bashrc_install_score.bash`, for example,
  activates `darr_score_sqlalchemy1_dev_env` and also appends `. ~/.bashrc`.
  Check which environment `~/.bash_profile` actually activates. Copies whose
  `PROJECT_DIR` is not `/media/darr` (for example `/contrib/$USER`) are for
  other systems. The scripts append rather than replace, so running one twice
  duplicates the lines. Agents never run them, because they edit the profiles
  in home.
- `~/.bash_profile` does three things:
  - activates the environment;
  - sets `CYLC_SITE_CONF_PATH=/media/darr/etc/cylc`;
  - sources `/media/darr/etc/bash_completion.d/cylc-bash-completion`.
- The site `global.cylc` (in `$CYLC_SITE_CONF_PATH`) sets
  `[install][symlink dirs][[localhost]] run = /media/f_input_reanal_prod_data`.
  Installed workflows therefore run on persistent storage, but `~/cylc-run`
  itself, the links, is in home.
- **Crontab:** score-plotting keeps its crontab block in git (`cron/crontab`,
  installed with `cron/install.sh`). An hourly line copies the whole crontab
  to `$SCORE_PLOTTING_RESULTS/logs/crontab.txt`. After a rebuild, restore it
  with `crontab /media/darr/results_beta/logs/crontab.txt` (score-plotting
  `cron/README.md`). `install.sh` also saves the previous crontab to
  `~/.local/state/score-plotting/`, but that is in home, so it is not a
  backup.

### Environments

- `darr_score_sqlalchemy1_env`: production. A teammate's harvest
  (score-monitoring workflows calling score-hv) runs in it. Don't modify the
  environment, its packages or the harvest.
- `darr_score_sqlalchemy1_dev_env`: development. score-plotting jobs and
  score-monitoring development use it.
- The SCORE packages are installed with `pip install`, not as editable
  installs. Jobs import the copy in `site-packages`, not the checkout, so
  reinstall after changing a checkout. Deployments don't use `PYTHONPATH`.
- Database credentials come from the `.env` installed with score-db. Never
  print, copy or commit it.

### On-prem web server

- A script on the on-prem server pulls the figures from the cluster into the
  live web folder once a day.
- Don't edit or run that pull script, don't write to the live web folder, and
  don't check the public website. The maintainer checks the public figures by
  hand, so automated checks stop at the on-prem web folder.
- Home on the on-prem server has a 100 GB quota, and most of it is used. Put
  test output only in `~/f_input_reanal_prod/web_monitor_staging`, and keep
  it small.

### Working with the maintainer

- The maintainer runs every cluster and on-prem command. Give one paste-ready
  command or short block at a time, labelled **cluster login**,
  **Slurm compute** or **on-prem**, then wait for the (redacted) output. Ask
  before submitting a job or transferring files.
- Never ask for credentials, SSH details, `.env` contents or full logs. Ask
  for a targeted `grep` or `tail` instead.
- Open draft PRs. Keep release integration separate from human review:
  - Merge a PR only when the maintainer has specifically authorized that
    merge, its checks pass, and its head and scope still match what was
    reviewed. Otherwise stop and report the blocker.
  - Never merge into `main` or `develop`. Other branches (`rc/*`,
    `production`, review branches) are eligible only when specifically
    authorized.
  - Land with a merge commit (`--no-ff`). Never squash, rebase or rewrite
    history, and preserve existing commits and authorship.
  - Split large changes into ordinary dependent PRs, each based on the
    previous PR's branch. Don't use GitHub Stacks.
  - Don't merge a topic again just to clear its draft when the target
    already contains it. After a cutover, list which drafts are superseded
    on their intended base and which still serve as short, ordered review
    PRs. Don't bulk-close or retarget them.
- Don't deploy, change installed checkouts, cron, Cylc workflows or the
  production harvest unless the maintainer asks. The maintainer does the
  live cutover and checks the first scheduled pull in the on-prem web
  folder.
- These repositories are public. Never commit email addresses, IP addresses,
  usernames, hostnames or SSH key names; use placeholders such as
  `<USER>@<CLUSTER>`.
- Ongoing work is tracked in issues, for example score-plotting#30 and
  score-monitoring#48. Read the newest handoff before resuming.
- GSI radiance stat names are misleading. `variance` is the observation-error
  standard deviation in K, negative for passive channels. `sqrt_bias` is the
  RMS of the departure after bias correction. Never rename the score-db keys
  (`{sensor}_{stat}_GSIstage_{N}`). See the glossary comment in
  score-plotting#30.

## score-monitoring

- The production harvest is a teammate's set of Cylc workflows, which call
  score-hv and write to score-db. It runs in `darr_score_sqlalchemy1_env`.
  Unless the maintainer asks, don't stop, reinstall, edit or re-run those
  workflows, and don't write to their outputs.
- `/media/darr/src/score-monitor-beta` (`rc/production-2026-12-11`) is the
  checkout that score-plotting's obs-usage dashboard job uses
  (`SCORE_MONITORING_DIR`).
- Cylc run directories are under `/media/f_input_reanal_prod_data/cylc-run/`
  (set by the site `global.cylc`, see above). Job logs are in
  `~/cylc-run/WORKFLOW/runN/log/job/CYCLE/TASK/NN/`.
- Installed workflows on 2026-12-16, under that directory:
  - `score-monitoring/cylc_scout_v2/scout_<stream>_gdas_gsi_soca_installN`:
    the v2 scout-run monitoring workflows, one install per stream (1988,
    1993, 1997, 2003, 2008, 2013, 2018, 2023, `osst_1997`, `overlap_1997`).
    score-plotting's movie job reads map frames from their `work/`
    directories (`SCOUT_WORK` in score-plotting `cron/crontab`).
  - `score-monitoring/cylc_scout_sfs/`: the SFS 2023 scout run and a test.
  - `score-monitoring/cylc_ufs_replay_ext/forward_2025_installN`: the UFS
    replay extension.
  - `cylc_gsi_obs_usage_dashboard_*`: the obs-usage dashboard workflows,
    including the `2015check` experiment and tests.

  The maintainer runs no Cylc workflows; the production monitoring
  workflows are the teammate's. Treat all of them as in use. `cylc scan`
  lists only your own running workflows, not the teammate's. To see what is
  installed (a directory listing, safe on the login node), run:
  ```
  find /media/f_input_reanal_prod_data/cylc-run -mindepth 1 -maxdepth 5 \
      -type d -name 'run[0-9]*' -prune | sed -E 's|/run[0-9]+$||' | sort -u
  ```
- On `rc/production-2026-12-11`, obs-usage records are archived in
  `/media/darr/results/obs_usage_archive`, one directory per
  `EXPERIMENT_NAME`. Records are only ever appended. Keep
  `OBS_USAGE_ARCHIVE_DIR` outside `cylc-run` so that `cylc clean` can't
  remove it.
- A workflow's `.env` file (made from `env_example`) holds credentials. Never
  print, copy or commit it.
