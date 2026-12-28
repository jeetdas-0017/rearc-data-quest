"""Tests for re-running ingestion. They need no Spark, network or workspace."""
import time
from pathlib import Path
from unittest.mock import MagicMock

import pytest

NOTEBOOK = Path(__file__).parents[1] / "src" / "landing" / "ingest_raw.py"


class FakeBls:
    """Stands in for the BLS site, the raw Volume and the ingestion log."""

    def __init__(self, monkeypatch):
        dbutils = MagicMock()
        dbutils.widgets.get.side_effect = {"catalog": "c", "contact_email": "a@b.c"}.get
        code = NOTEBOOK.read_text().split("# MAGIC %md ## Run")[0]
        self.notebook = {"dbutils": dbutils, "spark": MagicMock()}
        exec(code, self.notebook)
        monkeypatch.setattr(time, "sleep", lambda seconds: None)

        self.files = {}  # name: (date on the BLS page, content)
        self.downloads, self.landed, self.log = [], [], []
        self.notebook.update(
            fetch=self.fetch,
            land=lambda path, content: self.landed.append(path) or path,
            current_state=self.current_state,
            write_log=self.log.extend,
        )

    def listing(self):
        lines = "".join(
            f' {date}  8:30 AM {len(content):12} <A HREF="/pub/{name}">{name}</A><br>'
            for name, (date, content) in self.files.items()
        )
        return f'<pre><A HREF="/pub/">[To Parent Directory]</A><br><br>{lines}</pre>'

    def fetch(self, session, url):
        name = url.rsplit("/", 1)[1]
        if not name:
            return self.listing().encode()
        self.downloads.append(name)
        return self.files[name][1]

    def current_state(self, source):
        latest = {row[1]: row for row in self.log}
        columns = ("source", "file_name", "action", "source_modified",
                   "size_bytes", "sha256", "landed_path", "logged_at")
        return {name: dict(zip(columns, row)) for name, row in latest.items()
                if row[2] != "removed"}

    def run(self):
        self.downloads.clear()
        self.landed.clear()
        return {row[1]: row[2] for row in self.notebook["ingest_bls"](None)}


@pytest.fixture
def bls(monkeypatch):
    fake = FakeBls(monkeypatch)
    fake.files = {"pr.series": ("12/8/2026", b"one"), "pr.class": ("12/8/2026", b"two")}
    assert fake.run() == {"pr.class": "added", "pr.series": "added"}
    return fake


def test_rerun_downloads_nothing(bls):
    assert bls.run() == {}
    assert bls.downloads == [] and bls.landed == []


def test_added_file_needs_no_code_change(bls):
    bls.files["pr.brand.new"] = ("1/5/2027", b"new")
    assert bls.run() == {"pr.brand.new": "added"}


def test_changed_file_gets_its_own_folder(bls):
    bls.files["pr.series"] = ("1/5/2027", b"revised")
    assert bls.run() == {"pr.series": "changed"}
    assert bls.landed[0].startswith("bls/pr/pr.series/20270105T083000_")


def test_new_date_with_same_content_lands_nothing(bls):
    bls.files["pr.series"] = ("1/5/2027", b"one")
    assert bls.run() == {"pr.series": "touched"}
    assert bls.landed == []


def test_removed_file_is_logged_and_can_return(bls):
    saved = bls.files.pop("pr.class")
    assert bls.run() == {"pr.class": "removed"}
    assert bls.run() == {}
    bls.files["pr.class"] = saved
    assert bls.run() == {"pr.class": "added"}


def test_unreadable_listing_stops_the_run(bls):
    bls.listing = lambda: '<A HREF="/">up</A> new page design <A HREF="x">pr.series</A>'
    with pytest.raises(ValueError, match="listing format changed"):
        bls.run()
