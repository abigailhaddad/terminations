from datetime import date

import pytest

import fetch_awards as fa
from helpers import row, write_checkpoint


def test_termination_codes_are_recognised_whatever_the_case_or_spacing():
    for code in ("E", "F", "X", "f", " x "):
        assert fa.is_termination_row({"action_type_code": code})


def test_other_codes_and_blanks_are_not_terminations():
    for code in ("A", "B", "C", "D", "G", "", None):
        assert not fa.is_termination_row({"action_type_code": code})
    assert not fa.is_termination_row({})


class _Resp:
    def __init__(self, text="", ok=True):
        self.text, self._ok = text, ok

    def raise_for_status(self):
        if not self._ok:
            raise RuntimeError("503")


def test_datestamp_is_the_latest_one_on_the_index_page(monkeypatch):
    html = "Contracts_Full_20260101.zip Contracts_Full_20261101.zip Contracts_Full_20260601.zip"
    monkeypatch.setattr(fa.requests, "get", lambda *a, **k: _Resp(html))
    assert fa._get_latest_datestamp() == "20261101"


def test_datestamp_failure_stops_the_run_instead_of_guessing(monkeypatch):
    monkeypatch.delenv("ALLOW_STALE_DATESTAMP", raising=False)
    monkeypatch.setattr(fa.requests, "get", lambda *a, **k: _Resp(ok=False))
    with pytest.raises(SystemExit) as exc:
        fa._get_latest_datestamp()
    assert "ALLOW_STALE_DATESTAMP" in str(exc.value)


def test_datestamp_page_without_links_also_stops(monkeypatch):
    monkeypatch.delenv("ALLOW_STALE_DATESTAMP", raising=False)
    monkeypatch.setattr(fa.requests, "get", lambda *a, **k: _Resp("nothing here"))
    with pytest.raises(SystemExit):
        fa._get_latest_datestamp()


def test_datestamp_fallback_only_when_asked(monkeypatch):
    monkeypatch.setenv("ALLOW_STALE_DATESTAMP", "1")
    monkeypatch.setattr(fa.requests, "get", lambda *a, **k: _Resp(ok=False))
    assert fa._get_latest_datestamp() == fa.STALE_FALLBACK_DATESTAMP


@pytest.fixture
def sandbox(tmp_path, monkeypatch):
    """Point the fetcher at a temp dir with one finished checkpoint."""
    monkeypatch.chdir(tmp_path)
    ckpt = tmp_path / "data" / "bulk_checkpoints"
    monkeypatch.setattr(fa, "CHECKPOINT_DIR", ckpt)
    monkeypatch.setattr(fa, "OUTPUT_CSV", tmp_path / "data" / "terminations_bulk.csv")
    write_checkpoint(ckpt, "FY2026_097.csv", [row(1), row(2, "X")])
    fa.checkpoints.write_tag(ckpt, 2026, "097", "20261101")   # from the current archive
    monkeypatch.setattr(fa.checkpoints, "today_utc", lambda: date(2026, 11, 28))
    monkeypatch.setattr(fa, "_get_latest_datestamp", lambda: "20261101")
    monkeypatch.setattr(fa, "get_agencies", lambda: {"097": "Defense", "036": "Veterans"})
    monkeypatch.setattr("sys.argv", ["fetch_awards.py", "--fy", "2026"])
    return tmp_path


def test_a_failed_download_makes_the_run_fail_and_status_incomplete(sandbox, monkeypatch):
    monkeypatch.setattr(fa, "download_zip", lambda url: fa.FAILED)
    with pytest.raises(SystemExit) as exc:
        fa.main()
    assert exc.value.code == 1
    assert (sandbox / "data" / "scan_status.txt").read_text() == "incomplete"


def test_an_ip_block_chains_the_next_run_and_does_not_fail(sandbox, monkeypatch):
    monkeypatch.setattr(fa, "download_zip", lambda url: fa.IP_BLOCKED)
    fa.main()   # no SystemExit
    assert (sandbox / "data" / "scan_status.txt").read_text() == "blocked"


def test_when_everything_is_already_downloaded_the_status_is_done(sandbox, monkeypatch):
    write = write_checkpoint(fa.CHECKPOINT_DIR, "FY2026_036.csv", [row(3)])
    fa.checkpoints.write_tag(fa.CHECKPOINT_DIR, 2026, "036", "20261101")
    assert write.exists()
    monkeypatch.setattr(fa, "download_zip", lambda url: pytest.fail("should not download"))
    fa.main()
    assert (sandbox / "data" / "scan_status.txt").read_text() == "done"
    assert fa.OUTPUT_CSV.read_text().count("\n") == 4   # header + 3 rows


def test_no_terminations_anywhere_is_an_error(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(fa, "CHECKPOINT_DIR", tmp_path / "ck")
    monkeypatch.setattr(fa, "OUTPUT_CSV", tmp_path / "out.csv")
    monkeypatch.setattr(fa, "_get_latest_datestamp", lambda: "20261101")
    monkeypatch.setattr(fa, "get_agencies", lambda: {})
    monkeypatch.setattr("sys.argv", ["fetch_awards.py", "--fy", "2026"])
    with pytest.raises(SystemExit) as exc:
        fa.main()
    assert "No terminations" in str(exc.value)


def _zip_with_rows(path, n):
    import zipfile
    from helpers import row
    lines = ["action_type_code,id"] + [f"F,{i}" for i in range(n)]
    with zipfile.ZipFile(path, "w") as zf:
        zf.writestr("c.csv", "\n".join(lines) + "\n")


def test_an_interrupted_scan_leaves_no_checkpoint_behind(sandbox, monkeypatch):
    """A cancel/kill mid-write must not leave a partial FY*.csv: is_done() would
    count it as finished and the always() R2 upload would keep it."""
    zp = sandbox / "a.zip"
    _zip_with_rows(zp, 10)
    monkeypatch.setattr(fa, "download_zip", lambda url: str(zp))
    calls = {"n": 0}

    def boom(row):
        calls["n"] += 1
        if calls["n"] == 5:
            raise KeyboardInterrupt
        return True

    monkeypatch.setattr(fa, "is_termination_row", boom)
    with pytest.raises(KeyboardInterrupt):
        fa.main()
    ckpt = sandbox / "data" / "bulk_checkpoints"
    assert not fa.is_done(2026, "036")
    assert not list(ckpt.glob("FY2026_036*"))


def test_a_finished_scan_leaves_the_checkpoint_and_no_temp_file(sandbox, monkeypatch):
    zp = sandbox / "a.zip"
    _zip_with_rows(zp, 3)
    monkeypatch.setattr(fa, "download_zip", lambda url: str(zp))
    fa.main()
    ckpt = sandbox / "data" / "bulk_checkpoints"
    assert len((ckpt / "FY2026_036.csv").read_text().splitlines()) == 4
    assert not list(ckpt.glob("*.tmp"))


# --- refresh by archive datestamp, and the chain cap ---

def _run(monkeypatch, *argv):
    monkeypatch.setattr("sys.argv", ["fetch_awards.py", *argv])
    fa.main()


def _fake_download(tmp_path, plan):
    """download_zip stand-in. plan maps 'FY2026_036' to a sentinel or a row count;
    anything else is a one-row zip. Records the URLs asked for."""
    asked = []

    def dl(url):
        name = url.rsplit("/", 1)[1]
        key = "_".join(name.split("_")[:2])
        asked.append(name)
        got = plan.get(key, 1)
        if not isinstance(got, int):
            return got
        zp = tmp_path / f"{key}.zip"
        _zip_with_rows(zp, got)
        return str(zp)
    return dl, asked


def test_blocked_chain_resumes_the_same_archive_instead_of_keeping_last_months_files(sandbox, monkeypatch):
    """Replays 2026-11-01: hop 1 re-downloads some FY2026 files, is IP-blocked; hop 2
    starts from the same folder (as restored from R2). The leftover file from the
    older archive must be downloaded again, not counted as done."""
    ck = fa.CHECKPOINT_DIR
    for code in ("097", "036"):
        write_checkpoint(ck, f"FY2026_{code}.csv", [row(int(code))])
        fa.checkpoints.write_tag(ck, 2026, code, "20261006")        # last month's archive
    monkeypatch.setattr(fa, "_get_latest_datestamp", lambda: "20261106")

    dl, asked = _fake_download(sandbox, {"FY2026_036": fa.IP_BLOCKED})
    monkeypatch.setattr(fa, "download_zip", dl)
    _run(monkeypatch, "--fy", "2026")
    assert (sandbox / "data" / "scan_status.txt").read_text() == "blocked"
    assert fa.checkpoints.read_tag(ck, 2026, "097") == "20261106"
    assert fa.checkpoints.read_tag(ck, 2026, "036") == "20261006"   # untouched, still old

    dl, asked = _fake_download(sandbox, {})
    monkeypatch.setattr(fa, "download_zip", dl)
    _run(monkeypatch, "--fy", "2026")
    assert asked == ["FY2026_036_Contracts_Full_20261106.zip"]      # only the stale one
    assert (sandbox / "data" / "scan_status.txt").read_text() == "done"
    assert fa.checkpoints.mixed_archive_problems(ck) == []


def test_default_years_on_1_december_2026_fetch_fy2027_and_refresh_fy2026_not_fy2025(sandbox, monkeypatch):
    ck = fa.CHECKPOINT_DIR
    (ck / "FY2026_097.archive").unlink()                     # pre-tag file, as in R2 today
    for code in ("097", "036"):
        write_checkpoint(ck, f"FY2025_{code}.csv", [row(int(code), date="2025-03-01")])
    write_checkpoint(ck, "FY2026_036.csv", [row(36)])
    monkeypatch.setattr(fa.checkpoints, "today_utc", lambda: date(2026, 12, 1))
    monkeypatch.setattr(fa, "_get_latest_datestamp", lambda: "20261106")
    dl, asked = _fake_download(sandbox, {})
    monkeypatch.setattr(fa, "download_zip", dl)
    _run(monkeypatch)                                        # no --fy: the computed window
    assert sorted(asked) == sorted(f"FY{fy}_{c}_Contracts_Full_20261106.zip"
                                   for fy in (2026, 2027) for c in ("097", "036"))
    assert not fa.checkpoints.read_tag(ck, 2025, "097")      # FY2025 kept as it was
    assert (sandbox / "data" / "scan_status.txt").read_text() == "done"


def test_same_archive_as_last_run_downloads_nothing(sandbox, monkeypatch):
    write_checkpoint(fa.CHECKPOINT_DIR, "FY2026_036.csv", [row(3)])
    fa.checkpoints.write_tag(fa.CHECKPOINT_DIR, 2026, "036", "20261101")
    monkeypatch.setattr(fa, "download_zip", lambda url: pytest.fail("should not download"))
    _run(monkeypatch, "--fy", "2026", "--force-current-fy")   # old flag: accepted, ignored
    assert (sandbox / "data" / "scan_status.txt").read_text() == "done"


def test_a_404_replaces_an_old_csv_and_a_csv_replaces_an_old_404(sandbox, monkeypatch):
    ck = fa.CHECKPOINT_DIR
    fa.checkpoints.write_tag(ck, 2026, "097", "20261006")
    (ck / "FY2026_036.not_found").touch()
    monkeypatch.setattr(fa, "_get_latest_datestamp", lambda: "20261106")
    dl, _ = _fake_download(sandbox, {"FY2026_097": fa.NOT_FOUND, "FY2026_036": 2})
    monkeypatch.setattr(fa, "download_zip", dl)
    _run(monkeypatch, "--fy", "2026")
    assert not (ck / "FY2026_097.csv").exists() and (ck / "FY2026_097.not_found").exists()
    assert (ck / "FY2026_036.csv").exists() and not (ck / "FY2026_036.not_found").exists()
    assert {fa.checkpoints.read_tag(ck, 2026, c) for c in ("097", "036")} == {"20261106"}


def test_a_leftover_file_from_an_older_archive_fails_the_run(sandbox, monkeypatch):
    """An agency no longer on the list keeps its old FY2026 file; building would mix months."""
    ck = fa.CHECKPOINT_DIR
    write_checkpoint(ck, "FY2026_036.csv", [row(3)])
    fa.checkpoints.write_tag(ck, 2026, "036", "20261101")
    write_checkpoint(ck, "FY2026_999.csv", [row(9)])
    fa.checkpoints.write_tag(ck, 2026, "999", "20261006")
    monkeypatch.setattr(fa, "download_zip", lambda url: pytest.fail("should not download"))
    with pytest.raises(SystemExit) as exc:
        _run(monkeypatch, "--fy", "2026")
    assert exc.value.code == 1
    assert (sandbox / "data" / "scan_status.txt").read_text() == "incomplete"


def test_force_refreshes_files_not_from_the_current_archive_and_keeps_the_rest(sandbox, monkeypatch):
    ck = fa.CHECKPOINT_DIR
    write_checkpoint(ck, "FY2025_097.csv", [row(1, date="2025-03-01")])     # untagged, older archive
    write_checkpoint(ck, "FY2025_036.csv", [row(2, date="2025-03-01")])
    fa.checkpoints.write_tag(ck, 2025, "036", "20261101")                    # already current
    dl, asked = _fake_download(sandbox, {})
    monkeypatch.setattr(fa, "download_zip", dl)
    _run(monkeypatch, "--fy", "2025", "--force")
    assert asked == ["FY2025_097_Contracts_Full_20261101.zip"]
    assert {fa.checkpoints.read_tag(ck, 2025, c) for c in ("097", "036")} == {"20261101"}
    assert (sandbox / "data" / "scan_status.txt").read_text() == "done"


def test_a_forced_refresh_cut_short_by_a_block_is_finished_by_the_chained_run(sandbox, monkeypatch):
    """2026-11-28: --fy 2025 --force refreshed 33 of 190 files, was blocked, and the chained run
    (which then got no --force) counted the 157 old files as done. With --force carried to the
    chained run, hop 2 downloads the rest, and only then is the year done."""
    ck = fa.CHECKPOINT_DIR
    for code in ("097", "036"):
        write_checkpoint(ck, f"FY2025_{code}.csv", [row(int(code), date="2025-03-01")])   # untagged
    # hop 1: 097 refreshed, then blocked on 036
    dl, asked = _fake_download(sandbox, {"FY2025_036": fa.IP_BLOCKED})
    monkeypatch.setattr(fa, "download_zip", dl)
    _run(monkeypatch, "--fy", "2025", "--force")
    assert (sandbox / "data" / "scan_status.txt").read_text() == "blocked"
    assert fa.checkpoints.read_tag(ck, 2025, "097") == "20261101"
    assert fa.checkpoints.read_tag(ck, 2025, "036") is None          # old file still there, untagged
    # hop 2, same inputs as the workflow now passes on
    dl, asked = _fake_download(sandbox, {})
    monkeypatch.setattr(fa, "download_zip", dl)
    _run(monkeypatch, "--fy", "2025", "--force")
    assert asked == ["FY2025_036_Contracts_Full_20261101.zip"]
    assert (sandbox / "data" / "scan_status.txt").read_text() == "done"
    assert not fa.checkpoints.mixed_archive_problems(ck)


def test_without_force_an_old_year_still_counts_existing_files_as_done(sandbox, monkeypatch):
    write_checkpoint(fa.CHECKPOINT_DIR, "FY2025_097.csv", [row(1, date="2025-03-01")])
    write_checkpoint(fa.CHECKPOINT_DIR, "FY2025_036.csv", [row(2, date="2025-03-01")])
    monkeypatch.setattr(fa, "download_zip", lambda url: pytest.fail("should not download"))
    _run(monkeypatch, "--fy", "2025")
    assert (sandbox / "data" / "scan_status.txt").read_text() == "done"


@pytest.mark.parametrize("progress, stalled, expected", [
    (5, 0, (True, 0)),
    (5, 2, (True, 0)),     # a hop that finished files resets the count
    (0, 0, (True, 1)),
    (0, 1, (True, 2)),
    (0, 2, (False, 3)),    # third blocked hop in a row with nothing finished: stop
])
def test_chain_decision(progress, stalled, expected):
    assert fa.chain_decision(True, progress, stalled) == expected


def test_no_block_no_chain():
    assert fa.chain_decision(False, 0, 2) == (False, 0)


def test_blocked_with_no_progress_hands_on_the_count(sandbox, monkeypatch):
    monkeypatch.setattr(fa, "download_zip", lambda url: fa.IP_BLOCKED)
    _run(monkeypatch, "--fy", "2026", "--stalled-hops", "1")
    assert (sandbox / "data" / "scan_status.txt").read_text() == "blocked"
    assert (sandbox / "data" / "next_stalled_hops.txt").read_text() == "2"


def test_blocked_after_progress_resets_the_count(sandbox, monkeypatch):
    fa.CHECKPOINT_DIR.joinpath("FY2026_097.archive").unlink()   # 097 needs a download
    dl, _ = _fake_download(sandbox, {"FY2026_036": fa.IP_BLOCKED})
    monkeypatch.setattr(fa, "download_zip", dl)
    _run(monkeypatch, "--fy", "2026", "--stalled-hops", "2")
    assert (sandbox / "data" / "scan_status.txt").read_text() == "blocked"
    assert (sandbox / "data" / "next_stalled_hops.txt").read_text() == "0"


def test_third_stalled_hop_stops_the_chain_and_fails(sandbox, monkeypatch):
    monkeypatch.setattr(fa, "download_zip", lambda url: fa.IP_BLOCKED)
    with pytest.raises(SystemExit) as exc:
        _run(monkeypatch, "--fy", "2026", "--stalled-hops", "2")
    assert exc.value.code == 1
    assert (sandbox / "data" / "scan_status.txt").read_text() == "stalled"
