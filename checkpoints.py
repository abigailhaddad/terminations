"""
checkpoints.py -- which fiscal years to fetch, and which archive each checkpoint came from.

Fiscal years. config.yaml names only the first year. The last one is the
current federal fiscal year (FY N runs 1 Oct N-1 to 30 Sep N), worked out from
the date, so the list cannot go stale the way the old fixed
`fiscal_years: [2025, 2026]` did: FY2027 began on 2026-10-01 and was never
fetched.

Refresh years. Each monthly USAspending archive restates the current fiscal
year and the one before it: agencies report late (DoD contract actions are
published about 90 days after the fact) and correct earlier records. So the
current FY and the prior FY are re-downloaded from every new archive. This
matches the usaspending pipeline's default refresh window (its backfill.py
_default_fiscal_years). Years before those are kept as they are.

Archive tags. Every checkpoint (FY{fy}_{code}.csv or .not_found) gets a
sidecar FY{fy}_{code}.archive holding the datestamp of the archive it came
from (the date in ..._Contracts_Full_<datestamp>.zip). For a refresh year a
checkpoint counts as done only when its tag is the current datestamp. Before
this, a run that cleared the current FY, re-downloaded a few files and was
IP-blocked handed over to a chained run that pulled last month's files back
down from R2 and counted them as done, so the November 2026 build mixed two
archive months. A checkpoint with no tag predates this file.
"""

from collections import defaultdict
from datetime import date, datetime, timezone
from pathlib import Path
import re

TAG_SUFFIX = ".archive"
_CHECKPOINT_RE = re.compile(r"^FY(\d{4})_([^.]+)\.(csv|not_found)$")


def today_utc() -> date:
    return datetime.now(timezone.utc).date()


def fiscal_year(d: date) -> int:
    """Federal fiscal year of a date: 1 October starts the next FY."""
    return d.year + 1 if d.month >= 10 else d.year


def fiscal_years(first: int, today: date) -> list[int]:
    """Every fiscal year from `first` through the current one."""
    current = fiscal_year(today)
    if first > current:
        raise ValueError(f"first fiscal year {first} is after the current one, {current}")
    return list(range(first, current + 1))


def refresh_years(today: date) -> set[int]:
    """Fiscal years re-downloaded from each new archive: the current one and the prior one."""
    current = fiscal_year(today)
    return {current, current - 1}


def tag_path(checkpoint_dir: Path, fy: int, code: str) -> Path:
    return checkpoint_dir / f"FY{fy}_{code}{TAG_SUFFIX}"


def write_tag(checkpoint_dir: Path, fy: int, code: str, datestamp: str) -> None:
    tag_path(checkpoint_dir, fy, code).write_text(datestamp + "\n")


def read_tag(checkpoint_dir: Path, fy: int, code: str) -> str | None:
    p = tag_path(checkpoint_dir, fy, code)
    if not p.exists():
        return None
    return p.read_text().strip() or None


def checkpoint_files(checkpoint_dir: Path) -> list[tuple[int, str, Path]]:
    """(fy, agency code, path) for every FY*.csv and FY*.not_found checkpoint."""
    out = []
    if not checkpoint_dir.exists():
        return out
    for p in sorted(checkpoint_dir.iterdir()):
        m = _CHECKPOINT_RE.match(p.name)
        if m:
            out.append((int(m.group(1)), m.group(2), p))
    return out


def mixed_archive_problems(checkpoint_dir: Path) -> list[str]:
    """One line per fiscal year whose checkpoints came from more than one archive.

    Checkpoints with no tag count as one more distinct "archive", so a year
    that is part re-downloaded (tagged) and part left over (untagged) is mixed.
    A year where nothing is tagged is not flagged: those files predate tags and
    nothing can be said about them.
    """
    by_fy: dict[int, dict[str, set]] = defaultdict(lambda: defaultdict(set))
    for fy, code, _ in checkpoint_files(checkpoint_dir):
        by_fy[fy][read_tag(checkpoint_dir, fy, code) or "untagged"].add(code)
    problems = []
    for fy in sorted(by_fy):
        groups = by_fy[fy]
        if len(groups) > 1:
            parts = ", ".join(f"{tag}: {len(codes)} file(s), e.g. {sorted(codes)[0]}"
                              for tag, codes in sorted(groups.items()))
            problems.append(f"FY{fy} checkpoints come from more than one archive ({parts})")
    return problems
