from datetime import date

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import build_dashboard as bd
import publish_hf as ph
from helpers import row, write_checkpoint


@pytest.fixture
def built(tmp_path, monkeypatch):
    """A tiny checkpoint dir run through the same path publish_hf.main uses."""
    ck = tmp_path / "ck"
    rows = [
        row(1, "F", "-1000.50", "2026-03-02", mod="P00001"),
        row(2, "E", "-20.25", "2026-03-05", mod="0003"),
        row(3, "X", "75.10", "2026-02-01", mod="P00002"),
        row(4, "F", "", "2026-01-15"),
        row(5, "A"),                                      # not a termination
    ]
    write_checkpoint(ck, "FY2026_097.csv", rows)
    monkeypatch.setattr(bd, "BULK_CSV", tmp_path / "none.csv")
    monkeypatch.setattr(bd, "CHECKPOINT_DIR", ck)
    raw = bd.enrich_contracts(bd.stream_and_aggregate())
    table = ph.to_arrow(ph.table_rows(raw))
    return table, ph.source_index(ck), ck


def test_table_shape_and_order(built):
    table, source, _ = built
    assert table.num_rows == 4 == len(source["by_txn"])
    assert table.column("action_date").to_pylist() == sorted(
        table.column("action_date").to_pylist(), reverse=True)
    assert [f.name for f in table.schema] == [c[0] for c in ph.COLUMNS]


def test_ids_stay_text_and_dates_are_dates(built):
    table, _, _ = built
    assert table.schema.field("modification_number").type == pa.string()
    assert "0003" in table.column("modification_number").to_pylist()
    assert table.schema.field("action_date").type == pa.date32()
    assert table.schema.field("federal_action_obligation").type == pa.float64()


def test_a_correct_table_verifies(built):
    table, source, _ = built
    assert ph.verify(table, source) == []


def test_a_dropped_row_is_caught(built):
    table, source, _ = built
    assert any("source files have" in p for p in ph.verify(table.slice(1), source))


def test_a_changed_amount_is_caught(built):
    table, source, _ = built
    rows = table.to_pylist()
    rows[0]["federal_action_obligation"] += 10
    problems = ph.verify(pa.Table.from_pylist(rows, schema=table.schema), source)
    assert any("differ from the source" in p for p in problems)


def test_a_repeated_transaction_key_is_caught(built):
    table, source, _ = built
    rows = table.to_pylist()
    rows[1]["transaction_key"] = rows[0]["transaction_key"]
    problems = ph.verify(pa.Table.from_pylist(rows, schema=table.schema), source)
    assert any("not unique" in p for p in problems)


def test_a_row_not_in_the_source_is_caught(built):
    table, source, _ = built
    rows = table.to_pylist()
    rows[0]["transaction_key"] = "NOT_IN_SOURCE"
    problems = ph.verify(pa.Table.from_pylist(rows, schema=table.schema), source)
    assert any("not in the source" in p for p in problems)


def test_summary_mismatch_is_caught(built):
    table, source, _ = built
    assert any("summary.json" in p for p in ph.verify(table, source, {"total_terminations": 99}))
    assert ph.verify(table, source, {"total_terminations": 4}) == []


def test_two_transactions_on_the_same_modification_are_both_kept(tmp_path, monkeypatch):
    ck = tmp_path / "ck"
    k = "CONT_AWD_SAME_9700_-NONE-_-NONE-"
    write_checkpoint(ck, "FY2026_097.csv", [row(1, key=k, mod="P00004"), row(2, key=k, mod="P00004", fao="9.99")])
    monkeypatch.setattr(bd, "BULK_CSV", tmp_path / "none.csv")
    monkeypatch.setattr(bd, "CHECKPOINT_DIR", ck)
    table = ph.to_arrow(ph.table_rows(bd.enrich_contracts(bd.stream_and_aggregate())))
    assert table.num_rows == 2 and ph.verify(table, ph.source_index(ck)) == []


def test_card_states_the_facts_from_the_table(built):
    table, _, _ = built
    card = ph.build_card(table, "2026-11-06", no_key_dropped=0)
    assert "license_name: us-govt-public-domain" in card
    assert "4 transactions on 4 contracts" in card
    assert "**2026-01-15** to **2026-03-05**" in card
    assert "Built **2026-11-06**" in card
    assert "Terminate for Convenience" in card and "`transaction_key`" in card
    assert ph.settings.GITHUB_URL in card and ph.settings.SITE_URL in card
    assert "**Derived.**" in card


# --- Hugging Face side, with a fake client: nothing here touches the network ---

class FakeApi:
    def __init__(self):
        self.created, self.commits = [], []

    def create_repo(self, repo_id, repo_type, exist_ok):
        self.created.append((repo_id, repo_type, exist_ok))

    def create_commit(self, **kw):
        self.commits.append(kw)
        return type("Info", (), {"commit_url": "https://huggingface.co/fake/commit/abc"})()


def _files(tmp_path):
    (tmp_path / "data").mkdir()
    (tmp_path / ph.TABLE_PATH).write_bytes(b"parquet")
    (tmp_path / ph.CARD_PATH).write_text("card")
    return tmp_path


def test_upload_is_one_commit_with_both_files_and_creates_the_repo(tmp_path, monkeypatch):
    monkeypatch.setattr(ph, "published_rows", lambda api, repo: 0)
    api = FakeApi()
    url = ph.upload(_files(tmp_path), 1000, api=api)
    assert url.endswith("abc")
    assert api.created == [(ph.settings.HF_DATASET, "dataset", True)]
    assert len(api.commits) == 1
    paths = sorted(op.path_in_repo for op in api.commits[0]["operations"])
    assert paths == [ph.CARD_PATH, ph.TABLE_PATH]


def test_a_much_smaller_table_is_refused(tmp_path, monkeypatch):
    monkeypatch.setattr(ph, "published_rows", lambda api, repo: 1000)
    api = FakeApi()
    with pytest.raises(SystemExit):
        ph.upload(_files(tmp_path), 900, api=api)
    assert api.commits == []


def test_allow_shrink_overrides_the_guard(tmp_path, monkeypatch):
    monkeypatch.setattr(ph, "published_rows", lambda api, repo: 1000)
    api = FakeApi()
    ph.upload(_files(tmp_path), 900, allow_shrink=True, api=api)
    assert len(api.commits) == 1


def test_a_slightly_smaller_table_is_fine(tmp_path, monkeypatch):
    monkeypatch.setattr(ph, "published_rows", lambda api, repo: 1000)
    api = FakeApi()
    ph.upload(_files(tmp_path), 996, api=api)       # -0.4%
    assert len(api.commits) == 1


def test_dry_run_writes_files_and_uploads_nothing(built, tmp_path, monkeypatch):
    table, source, ck = built
    monkeypatch.setattr(ph, "upload", lambda *a, **k: pytest.fail("a dry run must not upload"))
    out = tmp_path / "out"
    assert ph.main(["--out", str(out)]) == 0
    written = pq.read_table(out / ph.TABLE_PATH)
    assert written.num_rows == 4
    assert (out / ph.CARD_PATH).read_text().startswith("---")


def test_failed_verification_returns_non_zero_and_never_uploads(built, tmp_path, monkeypatch):
    table, source, ck = built
    write_checkpoint(ck, "FY2026_099.csv", [row(9, "F")])   # source has a row the build ... shares
    monkeypatch.setattr(ph, "to_arrow", lambda rows: table)  # table now lacks that row
    monkeypatch.setattr(ph, "upload", lambda *a, **k: pytest.fail("must not upload"))
    assert ph.main(["--out", str(tmp_path / "o"), "--upload"]) == 1


def test_a_hub_error_while_reading_the_published_table_does_not_disable_the_guard(monkeypatch):
    # hf_hub_download raises LocalEntryNotFoundError (a subclass of EntryNotFoundError)
    # on a 429/5xx/timeout with no cache; that must stop the run, not read as "0 rows".
    import huggingface_hub
    from huggingface_hub.errors import EntryNotFoundError
    try:
        from huggingface_hub.errors import LocalEntryNotFoundError
    except ImportError:
        from huggingface_hub.utils import LocalEntryNotFoundError

    def boom(*a, **k):
        raise LocalEntryNotFoundError("hub unreachable")
    monkeypatch.setattr(huggingface_hub, "hf_hub_download", boom)
    with pytest.raises(LocalEntryNotFoundError):
        ph.published_rows(None, "x/y")

    def missing(*a, **k):
        raise EntryNotFoundError("no such file")
    monkeypatch.setattr(huggingface_hub, "hf_hub_download", missing)
    assert ph.published_rows(None, "x/y") == 0


# --- FY2027 joins the table ---

def test_card_names_the_fiscal_years_the_rows_fall_in(tmp_path, monkeypatch):
    ck = tmp_path / "ck"
    write_checkpoint(ck, "FY2026_097.csv", [row(1, date="2026-09-30")])
    write_checkpoint(ck, "FY2027_097.csv", [row(2, date="2026-10-01")])
    monkeypatch.setattr(bd, "BULK_CSV", tmp_path / "none.csv")
    monkeypatch.setattr(bd, "CHECKPOINT_DIR", ck)
    table = ph.to_arrow(ph.table_rows(bd.enrich_contracts(bd.stream_and_aggregate())))
    card = ph.build_card(table, "2026-12-01", no_key_dropped=0)
    assert "fiscal years 2026 to 2027" in card
    assert "Only fiscal years 2026, 2027." in card


def test_adding_an_fy2027_file_only_adds_rows_and_passes_the_shrink_guard(tmp_path, monkeypatch):
    ck = tmp_path / "ck"
    write_checkpoint(ck, "FY2025_097.csv", [row(1, date="2025-02-01"), row(2, date="2025-03-01")])
    write_checkpoint(ck, "FY2026_097.csv", [row(3, date="2026-02-01")])
    monkeypatch.setattr(bd, "BULK_CSV", tmp_path / "none.csv")
    monkeypatch.setattr(bd, "CHECKPOINT_DIR", ck)

    def build():
        t = ph.to_arrow(ph.table_rows(bd.enrich_contracts(bd.stream_and_aggregate())))
        assert ph.verify(t, ph.source_index(ck)) == []
        return t

    before = build()
    write_checkpoint(ck, "FY2027_097.csv", [row(4, date="2026-10-15"), row(5, date="2026-11-02")])
    after = build()
    old, new = (set(t.column("transaction_key").to_pylist()) for t in (before, after))
    assert old < new and len(new - old) == 2

    monkeypatch.setattr(ph, "published_rows", lambda api, repo: before.num_rows)
    api = FakeApi()
    ph.upload(_files(tmp_path), after.num_rows, api=api)
    assert len(api.commits) == 1


def _redated(tmp_path, monkeypatch, old_lm="2025-05-06 09:30:08+00", new_lm="2026-04-21 12:20:57+00"):
    """The 2026-11-28 case: a FY2025 termination USAspending later re-dated into FY2026. The FY2025
    file (an older archive, not refreshed) still has it under the old date; the FY2026 file has it
    under the new one, with the same transaction key."""
    ck = tmp_path / "ck"
    k = "CONT_AWD_75N95021F00001_7529_75N95019D00031_7529"
    old = row(1, key=k, mod="P00001", date="2025-05-06", fao="0.00", last_modified_date=old_lm)
    new = row(1, key=k, mod="P00001", date="2026-04-21", fao="0.00", last_modified_date=new_lm)
    write_checkpoint(ck, "FY2025_075.csv", [old, row(2, date="2025-02-01")])
    write_checkpoint(ck, "FY2026_075.csv", [new, row(3)])
    (ck / "FY2026_075.archive").write_text("20261106\n")
    monkeypatch.setattr(bd, "BULK_CSV", tmp_path / "none.csv")
    monkeypatch.setattr(bd, "CHECKPOINT_DIR", ck)
    table = ph.to_arrow(ph.table_rows(bd.enrich_contracts(bd.stream_and_aggregate())))
    return table, ph.source_index(ck), old["contract_transaction_unique_key"]


def test_a_transaction_re_dated_into_another_year_is_kept_once_with_the_newer_copy(tmp_path, monkeypatch):
    table, source, txn = _redated(tmp_path, monkeypatch)
    assert table.num_rows == 3
    assert ph.verify(table, source) == []
    assert source["repeated"] == 1
    i = table.column("transaction_key").to_pylist().index(txn)
    assert table.column("action_date")[i].as_py() == date(2026, 4, 21)


def test_the_newer_copy_wins_even_when_it_is_in_the_earlier_file(tmp_path, monkeypatch):
    # last_modified_date decides, not file order: here the FY2025 copy is the one changed last.
    table, source, txn = _redated(tmp_path, monkeypatch, old_lm="2026-06-01 00:00:00+00", new_lm="2026-04-21 12:20:57+00")
    i = table.column("transaction_key").to_pylist().index(txn)
    assert table.column("action_date")[i].as_py() == date(2025, 5, 6)
    assert ph.verify(table, source) == []


def test_many_repeated_transactions_stop_the_build(tmp_path, monkeypatch):
    ck = tmp_path / "ck"
    rows = [row(n) for n in range(5)]
    write_checkpoint(ck, "FY2025_097.csv", rows)
    write_checkpoint(ck, "FY2026_097.csv", rows)
    monkeypatch.setattr(bd, "BULK_CSV", tmp_path / "none.csv")
    monkeypatch.setattr(bd, "CHECKPOINT_DIR", ck)
    monkeypatch.setattr(bd, "MAX_REPEATED_TRANSACTIONS", 3)
    with pytest.raises(SystemExit, match="more than one checkpoint"):
        bd.stream_and_aggregate()
