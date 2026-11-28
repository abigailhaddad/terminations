"""r2_sync uploads the archive tags with the checkpoints. Fake S3 client, no network."""
import importlib


def test_upload_includes_archive_tags_and_deletes_nothing(tmp_path, monkeypatch):
    for k in ("CF_R2_ACCOUNT_ID", "CF_R2_BUCKET", "CF_R2_ACCESS_KEY_ID", "CF_R2_SECRET_ACCESS_KEY"):
        monkeypatch.setenv(k, "x")
    r2 = importlib.import_module("r2_sync")
    for name in ("FY2026_097.csv", "FY2026_097.archive", "FY2026_017.not_found",
                 "FY2026_017.archive", "FY2026_036.csv.tmp"):
        (tmp_path / name).write_text("x")

    class S3:
        uploaded, deleted = [], []

        def upload_file(self, path, bucket, key):
            self.uploaded.append(key)

        def delete_object(self, **kw):
            self.deleted.append(kw)

    s3 = S3()
    monkeypatch.setattr(r2, "_client", lambda: s3)
    r2.upload_state(tmp_path, prefix="terminations/")
    assert sorted(s3.uploaded) == ["terminations/FY2026_017.archive", "terminations/FY2026_017.not_found",
                                   "terminations/FY2026_097.archive", "terminations/FY2026_097.csv"]
    assert s3.deleted == []
