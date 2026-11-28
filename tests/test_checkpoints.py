"""Fiscal-year window and archive tags (checkpoints.py). Fixed dates, no network."""
from datetime import date

import pytest

import checkpoints as cp
import fetch_awards as fa


@pytest.mark.parametrize("d, fy", [
    (date(2026, 9, 30), 2026),
    (date(2026, 10, 1), 2027),
    (date(2026, 12, 1), 2027),
    (date(2027, 1, 1), 2027),
    (date(2027, 9, 30), 2027),
    (date(2027, 10, 1), 2028),
])
def test_fiscal_year_turns_over_on_1_october(d, fy):
    assert cp.fiscal_year(d) == fy


def test_fetched_years_run_from_the_first_year_through_the_current_one():
    assert cp.fiscal_years(2025, date(2026, 9, 30)) == [2025, 2026]
    assert cp.fiscal_years(2025, date(2026, 10, 1)) == [2025, 2026, 2027]
    assert cp.fiscal_years(2025, date(2026, 12, 1)) == [2025, 2026, 2027]
    assert cp.fiscal_years(2025, date(2027, 10, 1)) == [2025, 2026, 2027, 2028]


def test_a_first_year_in_the_future_is_an_error():
    with pytest.raises(ValueError):
        cp.fiscal_years(2028, date(2026, 12, 1))


def test_refresh_years_are_the_current_and_prior_fy():
    assert cp.refresh_years(date(2026, 9, 30)) == {2026, 2025}
    assert cp.refresh_years(date(2026, 10, 1)) == {2027, 2026}
    assert cp.refresh_years(date(2026, 12, 1)) == {2027, 2026}
    assert cp.refresh_years(date(2027, 10, 1)) == {2028, 2027}


def test_config_names_only_the_first_year():
    assert fa.FIRST_FY == 2025
    assert "fiscal_years" not in fa.CONFIG["fetch"]   # the stale fixed list is gone


def _touch(d, name, tag=None):
    d.mkdir(parents=True, exist_ok=True)
    (d / name).write_text("x")
    if tag:
        fy, code = name.split(".")[0][2:].split("_")
        cp.write_tag(d, int(fy), code, tag)


def test_untagged_or_single_archive_years_are_not_mixed(tmp_path):
    _touch(tmp_path, "FY2025_097.csv")
    _touch(tmp_path, "FY2025_036.not_found")
    _touch(tmp_path, "FY2026_097.csv", "20261106")
    _touch(tmp_path, "FY2026_036.not_found", "20261106")
    _touch(tmp_path, "FY2027_097.csv", "20261206")   # another year may be from another month
    assert cp.mixed_archive_problems(tmp_path) == []


def test_part_re_downloaded_part_left_over_is_mixed(tmp_path):
    """The November 2026 case: some FY2026 files from the new archive, the rest from before."""
    _touch(tmp_path, "FY2026_012.csv", "20261006")
    _touch(tmp_path, "FY2026_097.csv")
    problems = cp.mixed_archive_problems(tmp_path)
    assert len(problems) == 1 and "FY2026" in problems[0] and "untagged" in problems[0]


def test_two_archive_datestamps_in_one_year_is_mixed(tmp_path):
    _touch(tmp_path, "FY2026_012.csv", "20261006")
    _touch(tmp_path, "FY2026_097.csv", "20261106")
    assert len(cp.mixed_archive_problems(tmp_path)) == 1


def test_tags_and_temp_files_are_not_checkpoints(tmp_path):
    _touch(tmp_path, "FY2026_012.csv", "20261106")
    _touch(tmp_path, "FY2026_013.csv.tmp")
    assert [(fy, c) for fy, c, _ in cp.checkpoint_files(tmp_path)] == [(2026, "012")]
