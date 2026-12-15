"""Tests of install_scripts.sh, which installs the scripts and their style sheets into a
workflow's bin/ directory (no cylc needed)."""

import shutil
import subprocess
import sys
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[1]
pytestmark = pytest.mark.skipif(shutil.which('bash') is None,
                                reason='install_scripts.sh needs bash')


def install(workflow, *options, answers=''):
    """Run install_scripts.sh from the top of the repository, answering its prompts."""
    return subprocess.run(['bash', 'install_scripts.sh', str(workflow), *options], cwd=REPO,
                          input=answers, capture_output=True, text=True, check=True)


def test_style_sheets_are_installed_where_figure_style_finds_them(tmp_path):
    install(tmp_path)
    bin_dir = tmp_path / 'bin'
    assert sorted(p.name for p in bin_dir.glob('*.py')) == sorted(
        p.name for p in (REPO / 'scripts').glob('*.py'))
    assert sorted(p.name for p in (bin_dir / 'style_lib').iterdir()) == sorted(
        p.name for p in (REPO / 'share' / 'mplstyle').glob('*.mplstyle'))
    found = subprocess.run(
        [sys.executable, '-c',
         'import figure_style as fs; fs.use_style("full", dark=True); print(fs.STYLE_DIR)'],
        cwd=bin_dir, capture_output=True, text=True, check=True)
    assert Path(found.stdout.strip()) == (bin_dir / 'style_lib').resolve()


def test_installed_style_sheets_are_overwritten_only_when_confirmed_or_forced(tmp_path):
    install(tmp_path)
    style = tmp_path / 'bin' / 'style_lib' / 'ams_full.mplstyle'
    style.write_text('# edited\n')
    install(tmp_path, answers='n\n' * 100)
    assert style.read_text() == '# edited\n'
    install(tmp_path, '--force')
    assert style.read_text() == (REPO / 'share' / 'mplstyle' / 'ams_full.mplstyle').read_text()
