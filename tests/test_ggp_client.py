"""Offline checks. The API answers below are synthetic, shaped like the live /api/v1 (its OpenAPI schema),
served through httpx.MockTransport."""
import asyncio
import hashlib
import io
import logging
import os
import shutil
import sqlite3
import zipfile

import httpx
import py7zr
import pytest

from ggp_client import citations, client, consolidate, db, extract, parse, processing, read
from ggp_client.client import ApiKeyError, ggpClient

KEY = "k3y-s3cr3t"  # the test's API key: must never appear in a log, a file or an error


def make_zip(members):
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        for name, data in members.items():
            z.writestr(zipfile.ZipInfo(name, (2024, 1, 1, 0, 0, 0)), data)  # a fixed time: the same bytes every run
    return buf.getvalue()


# datafiles directly in the zip, and a zip that holds another zip
AT_ZIP = make_zip({"Data/AT_w1.dta": b"dta", "Data/AT_w1.sav": b"sav", "Docs/Codebook.pdf": b"pdf"})
# an FFS dataset as the portal ships it, with the quirks of the real files: CRLF lines, a text column (A),
# a stray quote where an umlaut was, * for overflow, $ in names, labels shared by two variables
FFS_SPS = """DATA LIST FILE='C:\\ISSA\\SURVEY\\USA\\SPS\\USA2.DAT' records=2
/1
COUNTRY  15-16
HHNUM    17-21(A)
WEIGHT   22-27
/2
V004$01  15-16
V005$01  17-17
.
VARIABLE LABELS
 COUNTRY  "ISO country code"
/HHNUM    "Household identification no."
/WEIGHT   "Caseweight in US$"
/V004$01  "Born in Nieder"sterreich"
.
VALUE LABELS
 COUNTRY
    23 "United States"
/V004$01
 V005$01
     1 "One"
    98 "Missing value"
.
MISSING VALUE
 V004$01  (98)
.
EXECUTE
.
""".replace("\n", "\r\n").encode()
FFS_DAT = "\r\n".join([
    "23      000101" + "23" + "A0001" + "0.7035", "23      000102" + " 1" + "1",
    "23      000201" + "23" + "A0002" + "1.2000", "23      000202" + "98" + "*",
]).encode()
FFS_ZIP = make_zip({"USA2.DAT": FFS_DAT, "USA2.SPS": FFS_SPS, "USA.TBL": b"TABLE 4 BY IND01$01\r\nincome US$ 100\r\n", "Docs/readme.txt": b"r"})


def make_7z(members):
    buf = io.BytesIO()
    with py7zr.SevenZipFile(buf, "w") as z:
        for name, data in members.items():
            z.writestr(data, name)
    return buf.getvalue()


def tree(d):
    return sorted(f.relative_to(d).as_posix() for f in d.rglob("*") if f.is_file())


# the files of the API's catalogue: (id, dataset_id, collection, country, wave, version, filename)
FILES = [
    (95, "ggs2-at-wave1", "ggs2", "AT", "wave1", "1.1", "ggs2-at-wave1-v1-1.zip"),
    (41, "ggs2-at-wave1", "ggs2", "AT", "wave1", "1.0", "ggs2-at-wave1-v1-0.zip"),  # an older release
    (96, "ggs2-nl-wave1", "ggs2", "NL", "wave1", "2.0", "ggs2-nl-wave1-v2-0.zip"),  # agreement not signed: 403
    (7, "ffs-us-thefamilyandfertilitysurvey", "ffs", "US", "thefamilyandfertilitysurvey", "",
     "ffs-us-thefamilyandfertilitysurvey-ffs-usa.zip"),  # FFS has no version
    (117, "teaching-xt-starter", "teaching", "XT", "starter", "1.0", "part1.zip"),  # one release, two files
    (150, "teaching-xt-starter", "teaching", "XT", "starter", "1.0", "part2.zip"),
    (99, "ggs2-fr-wave1", "ggs2", "FR", "wave1", "1.0", "ggs2-fr-wave1-v1-0.zip"),  # awaiting verification
    (98, "../evil", "ggs2", "XX", "wave1", "1.0", "evil.zip"),  # an id that is no folder name
]


def content(fid):  # looked up when asked for: a test may replace AT_ZIP
    return {95: AT_ZIP, 41: make_zip({"x.dta": b"old"}), 96: b"", 7: FFS_ZIP, 98: b"x", 99: b"x",
            117: make_zip({"x.dta": b"d"}), 150: make_zip({"x.dta": b"e"})}[fid]


def files():
    out = []
    for fid, ds, coll, cc, wave, ver, name in FILES:
        sha = hashlib.sha256(content(fid)).hexdigest()
        out.append(dict(id=fid, dataset_id=ds, collection=coll, country=cc, wave=wave, version=ver, filename=name,
                        sha256=sha, download_url=None if fid == 99 else f"/api/v1/files/{fid}/download?sha256={sha}",
                        can_download=fid != 96))
    return out


def handler(req):
    auth = req.headers.get("authorization")
    if auth not in (None, f"Bearer {KEY}"):
        return httpx.Response(401, json={"detail": "Invalid or expired API key."})
    p = req.url.path
    if p == "/api/v1/files":  # without a key every file is listed, as the public catalogue, but none may be downloaded
        return httpx.Response(200, json=[e if auth else dict(e, can_download=False) for e in files()])
    fid = p.removeprefix("/api/v1/files/").removesuffix("/download")
    if not fid.isdigit() or int(fid) not in {f[0] for f in FILES}:
        return httpx.Response(404, json={"detail": "Not found."})
    if auth is None:
        return httpx.Response(401, json={"detail": "A personal API key is required."})
    data = content(int(fid))
    if req.url.params.get("sha256") != hashlib.sha256(data).hexdigest():
        return httpx.Response(409, json={"detail": "The file has changed."})
    if fid == "96":
        return httpx.Response(403, json={"detail": "Sign the data agreement for this dataset first."})
    headers = {"content-type": "application/octet-stream"}
    if fid == "95":
        headers["content-disposition"] = 'attachment; filename="AT_w1.zip"'
    return httpx.Response(200, content=data, headers=headers)


def portal(tmp_path, key=KEY, **kw):
    return ggpClient(tmp_path, key, transport=httpx.MockTransport(handler), **kw)


def test_api_files_become_datasets():
    found, skipped = parse.parse_files(files())
    assert sorted(found) == ["ffs-us-thefamilyandfertilitysurvey", "ggs2-at-wave1", "ggs2-at-wave1-v1-0",
                             "ggs2-nl-wave1", "teaching-xt-starter"]  # the newest release is the dataset itself
    at = found["ggs2-at-wave1"]
    assert at["version"] == "1.1" and at["page_url"] == "https://www.ggp-i.org/api/v1/datasets/ggs2-at-wave1/latest"
    assert found["ggs2-at-wave1-v1-0"]["page_url"].endswith("/datasets/ggs2-at-wave1/v1.0")
    f = at["files"][0]
    assert (f["download_id"], f["label"]) == (95, "ggs2-at-wave1-v1-1.zip")
    assert f["url"] == f"https://www.ggp-i.org/api/v1/files/95/download?sha256={f['sha256']}"
    assert [f["download_id"] for f in found["teaching-xt-starter"]["files"]] == [117, 150]
    assert found["ffs-us-thefamilyandfertilitysurvey"]["version"] is None
    assert sorted(skipped) == ["../evil 1.0 (file 98)", "ggs2-fr-wave1 1.0 (file 99)"]
    # a link whose checksum is not the file's is no pinned link
    e = dict(files()[0], download_url="/api/v1/files/95/download?sha256=" + "0" * 64)
    found, skipped = parse.parse_files([e])
    assert found == {} and list(skipped) == ["ggs2-at-wave1 1.1 (file 95)"]
    # versions compare as numbers: 1.10 is newer than 1.9
    two = [dict(files()[0], id=1, version="1.9"), dict(files()[0], id=2, version="1.10")]
    assert sorted(parse.parse_files(two)[0]) == ["ggs2-at-wave1", "ggs2-at-wave1-v1-9"]


def test_unpack_filters_mirrors_nested_zips_and_stays_inside(tmp_path):
    z = make_zip({
        "A/x.dta": b"1", "A/x.sav": b"2", "A/README": b"r",
        "A/Sub.ZIP": make_zip({"y.csv": b"3", "doc.pdf": b"4"}),
        "../evil.dta": b"x", "/abs.dta": b"x", "__MACOSX/A/._x.dta": b"x",
    })
    for name, ext, meta, expected in [
        ("d", {"dta", "csv"}, False, ["a/sub/y.csv", "a/x.dta"]),  # nested zip becomes a lowercase folder
        ("m", {"dta"}, True, ["a/README", "a/sub/doc.pdf", "a/x.dta"]),  # metadata: non-data files too
    ]:
        (tmp_path / "in.zip").write_bytes(z)
        assert extract.unpack(tmp_path / "in.zip", tmp_path / name, ext, meta) == len(expected)
        assert tree(tmp_path / name) == expected
    assert not (tmp_path / "evil.dta").exists()
    assert all(p.startswith(("d/", "m/", "in.zip")) for p in tree(tmp_path))  # nothing escaped


def test_7z_archives_like_the_portal_serves(tmp_path):
    # a 7z with a datafile, a document and a nested zip; and a 7z inside a zip
    seven = make_7z({"Data/AT.dta": b"1", "Docs/cb.pdf": b"2", "More.zip": make_zip({"y.sav": b"3"})})
    f = tmp_path / "dl.part"
    f.write_bytes(seven)
    assert extract.unpack_file(f, "GGS_Wave1_Austria_V.4.4.7z", tmp_path / "a", {"dta", "sav"}, False) == 2
    assert tree(tmp_path / "a") == ["data/at.dta", "more/y.sav"]
    f.write_bytes(make_zip({"Inner.7z": seven}))
    assert extract.unpack_file(f, "x.zip", tmp_path / "b", {"dta"}, True) == 2
    assert tree(tmp_path / "b") == ["inner/data/at.dta", "inner/docs/cb.pdf"]
    f.write_bytes(make_zip({"Wrong.7z": make_zip({"z.dta": b"4"})}))  # named .7z, really a zip
    assert extract.unpack_file(f, "x.7z", tmp_path / "c", {"dta"}, False) == 1
    assert not list(tmp_path.rglob("*.part.*")) and not list((tmp_path / "a").rglob("*.part"))


def test_archive_extraction_limits_members_and_nested_total(tmp_path):
    member = tmp_path / "member.zip"
    member.write_bytes(make_zip({"large.dta": b"x" * 20}))
    budget = extract.ExtractionBudget(member_limit=10, total_limit=1000)
    with pytest.raises(ValueError, match="member.*exceeds the extraction limit"):
        extract.unpack_dataset(member, "member.zip", tmp_path / "member", "dataset", {"dta"}, False,
                               budget=budget)
    assert not (tmp_path / "member").exists()

    total = tmp_path / "total.zip"
    total.write_bytes(make_zip({"a.dta": b"a" * 8, "b.dta": b"b" * 8}))
    budget = extract.ExtractionBudget(member_limit=1000, total_limit=12)
    with pytest.raises(ValueError, match="total limit"):
        extract.unpack_dataset(total, "total.zip", tmp_path / "total", "dataset", {"dta"}, False,
                               budget=budget)
    assert not (tmp_path / "total").exists()

    inner = make_zip({"nested.dta": b"n" * 10})
    nested = tmp_path / "nested.zip"
    nested.write_bytes(make_zip({"inner.zip": inner}))
    budget = extract.ExtractionBudget(member_limit=10000, total_limit=len(inner) + 5)
    with pytest.raises(ValueError, match="total limit"):
        extract.unpack_dataset(nested, "nested.zip", tmp_path / "nested", "dataset", {"dta"}, False,
                               budget=budget)
    assert not (tmp_path / "nested").exists() and not list(tmp_path.glob(".unpack-*"))


def test_datafile_collisions_use_parent_paths_or_fail_before_moving(tmp_path):
    collision = tmp_path / "collision.zip"
    collision.write_bytes(make_zip({"A/x.dta": b"a", "B/x.dta": b"b"}))
    assert extract.unpack_dataset(collision, "collision.zip", tmp_path / "out", "dataset", {"dta"}, False) == 2
    assert tree(tmp_path / "out") == ["dataset_x_a.dta", "dataset_x_b.dta"]

    ambiguous = tmp_path / "ambiguous.zip"
    ambiguous.write_bytes(make_zip({"A-B/x.dta": b"a", "A B/x.dta": b"b"}))
    with pytest.raises(ValueError, match="map to the same destination"):
        extract.unpack_dataset(ambiguous, "ambiguous.zip", tmp_path / "bad", "dataset", {"dta"}, False)
    assert not (tmp_path / "bad").exists()


def test_file_discovery_keeps_dataset_versions_separate_and_reads_legacy_ffs(tmp_path):
    raw = tmp_path / "raw/ggs-ii/pilot/cz"
    raw.mkdir(parents=True)
    for name in ("ggs2_pilot_cz.dta", "ggs2_pilot_cz_part.dta", "ggs2_pilot_cz_v0.3.dta",
                 "ggs2_pilot_cz_v0.3_part.dta", "ggs2_pilot_cz_v0.3.sav", "ggs2_pilot_cz_v0.2.dta"):
        (raw / name).write_bytes(b"x")
    assert [p.name for p in processing.own_files(tmp_path / "raw", "ggs-ii/pilot/cz/ggs2_pilot_cz_v0.3")] == [
        "ggs2_pilot_cz_v0.3.dta", "ggs2_pilot_cz_v0.3_part.dta"]
    assert [p.name for p in processing.own_files(tmp_path / "raw", "ggs-ii/pilot/cz/ggs2_pilot_cz")] == [
        "ggs2_pilot_cz.dta", "ggs2_pilot_cz_part.dta"]

    converted = tmp_path / "processed/ffs/us"
    converted.mkdir(parents=True)
    for name in ("converted_data_ffs_us_v1.0.dta", "converted_data_ffs_us_v2.0.dta", "converted_data.dta"):
        (converted / name).write_bytes(b"x")
    def row(lp):
        return {"local_path": lp}

    assert [p.name for p, _ in processing.sources(row("ffs/us/ffs_us_v1.0"), tmp_path / "raw",
                                                   tmp_path / "processed")] == [
        "converted_data_ffs_us_v1.0.dta"]
    assert [p.name for p, _ in processing.sources(row("ffs/us/ffs_us_v2.0"), tmp_path / "raw",
                                                   tmp_path / "processed")] == [
        "converted_data_ffs_us_v2.0.dta"]
    assert [p.name for p, _ in processing.sources(row("ffs/us/ffs_us"), tmp_path / "raw",
                                                   tmp_path / "processed")] == ["converted_data.dta"]


def test_sync_download_select(tmp_path):
    con = db.connect(tmp_path / "catalogue.sqlite")

    async def first():
        async with portal(tmp_path, auto_sync=False) as p:
            found, skipped = await p.sync()
            rows = db.select(con, downloadable=True)
            return found, skipped, rows, await p.download(rows, tmp_path / "dl")

    found, skipped, rows, (done, skipped_dl, bad) = asyncio.run(first())
    assert len(found) == 5 and len(skipped) == 2  # FR awaits verification, ../evil is no folder name
    # ids follow project, round, wave, country: FFS first, then GGS-II w1 AT, AT v1.0, NL, then TEACHING
    ids = {r["slug"]: r["id"] for r in db.select(con, all_versions=True)}
    assert ids == {"ffs-us-thefamilyandfertilitysurvey": 1, "ggs2-at-wave1": 2, "ggs2-at-wave1-v1-0": 3,
                   "ggs2-nl-wave1": 4, "teaching-xt-starter": 5}
    assert [r["slug"] for r in db.select(con)] == [
        "ffs-us-thefamilyandfertilitysurvey", "ggs2-at-wave1", "ggs2-nl-wave1",
        "teaching-xt-starter", "teaching-xt-starter"]  # one row per file: the teaching release has two
    assert [r["id"] for r in db.select(con, ids=db.parse_ids("2-3,5"), all_versions=True)] == [2, 3, 5, 5]

    def slugs(**kw):
        return [r["slug"] for r in db.select(con, **kw)]

    nl, at = "ggs2-nl-wave1", "ggs2-at-wave1"
    assert slugs(country="nl") == slugs(country="NL") == [nl]  # one value, any case
    assert slugs(country=["nl", "at"]) == [at, nl]  # a list
    assert len(slugs()) == len(slugs(project=None, country=[])) == 5  # default: all
    assert slugs(project="teaching", wave="starter") == ["teaching-xt-starter"] * 2
    assert slugs(project="ggs", round=2, wave=1, country=["nl", "at"]) == [at, nl]  # bare 1 means w1
    assert slugs(round="ii") == slugs(round=2) == [at, nl]
    with pytest.raises(ValueError, match="unknown round"):
        db.select(con, round=1)  # no GGS-I in this catalogue
    with pytest.raises(ValueError, match="unknown country"):
        db.select(con, country=["nl", "xx"])

    # NL needs an agreement (can_download false): listed, but not downloadable
    assert [r["can_download"] for r in db.select(con, country="nl")] == [0]
    assert slugs(country="nl", downloadable=True) == [] and slugs(country="at", downloadable=True) == [at]

    # default download: datafiles only, in the country folder, named after the dataset
    assert (done, skipped_dl, bad) == (4, 0, [])
    at_dir = tmp_path / "dl/ggs-ii/w1/at"
    ffs_dir, conv_dir = tmp_path / "dl/ffs/us", tmp_path / "download/processed/ffs/us"
    assert tree(at_dir) == ["ggs2_w1_at_v1.1.dta", "ggs2_w1_at_v1.1.sav"]
    assert tree(ffs_dir) == ["ffs_us.dat", "ffs_us.sps", "ffs_us.tbl"]  # FFS: raw here
    assert tree(conv_dir) == ["converted_data_ffs_us.dta"]  # converted (dta by default) in download/processed
    sps = (ffs_dir / "ffs_us.sps").read_bytes().decode("latin-1")  # rewritten: names with _, FILE= the new .dat
    assert sps.startswith("DATA LIST FILE='ffs_us.dat' records=2\r\n")
    assert "V004_01  15-16" in sps and "\r\n V005_01\r\n" in sps and '"Caseweight in US$"' in sps
    assert "$01" not in sps
    assert (ffs_dir / "ffs_us.tbl").read_bytes() == b"TABLE 4 BY IND01_01\r\nincome US$ 100\r\n"  # names only
    assert (at_dir / "ggs2_w1_at_v1.1.dta").read_bytes() == b"dta"
    assert tuple(con.execute("SELECT local_path, fetched FROM file WHERE download_id=95").fetchone()) == (
        "ggs-ii/w1/at/ggs2_w1_at_v1.1", "csv dta sav")
    assert not list(tmp_path.rglob("*.part"))

    def again(force=False, **kw):  # a new process: the key comes from the environment
        async def go():
            async with portal(tmp_path, None, force=force) as p:
                res = await p.download(root=tmp_path / "dl", all=True, **kw)
                return res[:2]
        return asyncio.run(go())

    os.environ["GGP_API_KEY"] = KEY
    try:
        assert tree(tmp_path / "dl/teaching/starter/xt") == [
            "teaching_starter_xt_v1.0_117.dta", "teaching_starter_xt_v1.0_150.dta"]  # two files: the id tells them apart
        assert again() == (0, 4)  # same request: nothing to do
        assert again(ext="dta") == (0, 4)  # a subset for the others; FFS already has its dta
        assert again(ext="csv") == (0, 4)  # FFS converts to dta or sav only: csv means its default dta
        assert again(ext="sav") == (1, 3)  # FFS converted to sav as well
        assert tree(conv_dir) == ["converted_data_ffs_us.dta", "converted_data_ffs_us.sav"]
        (at_dir / "ggs2_w1_at_v1.1.dta").write_bytes(b"my edits")
        assert again(metadata=True) == (4, 0)
        assert (at_dir / "ggs2_w1_at_v1.1.dta").read_bytes() == b"my edits"  # fetched again for the docs: existing file kept
        assert tree(at_dir) == ["ggs2_w1_at_v1.1.dta", "ggs2_w1_at_v1.1.sav", "ggs2_w1_at_v1.1/docs/Codebook.pdf"]  # documents: a folder
        assert tree(ffs_dir) == ["docs/readme.txt", "ffs_us.dat", "ffs_us.sps", "ffs_us.tbl"]
        assert not list(ffs_dir.parent.glob(".unpack-*"))  # the temporary folder is gone
        assert again(metadata=True) == (0, 4)
        assert again(force=True) == (4, 0)  # force: everything again, existing files overwritten
        assert (at_dir / "ggs2_w1_at_v1.1.dta").read_bytes() == b"dta"
        shutil.rmtree(ffs_dir)  # raw files deleted by hand: downloaded again
        assert again() == (1, 3) and again(ext="dta") == (0, 4)  # no ext converts to dta too
        assert "ffs_us.dat" in tree(ffs_dir) and "converted_data_ffs_us.dta" in tree(conv_dir)
    finally:
        del os.environ["GGP_API_KEY"]

    # every run is in the log next to the data, the key never is
    text = (tmp_path / "ggp_client.log").read_text()
    assert "INFO sync: indexed 5 datasets (6 files), 2 files left out" in text
    assert "WARNING sync: ggs2-fr-wave1 1.0 (file 99) left out: no checksum-pinned download link" in text
    assert "INFO downloaded ggs2-at-wave1: " in text and "files kept in ggs-ii/w1/at/ggs2_w1_at_v1.1" in text
    assert ("WARNING 1 of the datasets you chose are left out of downloads, they need an approved data "
            "agreement: ggs2-nl-wave1") in text
    assert "INFO skipped ffs-us-thefamilyandfertilitysurvey: already in ffs/us/ffs_us" in text
    assert KEY not in text and not any(KEY in f.read_text(errors="ignore") for f in tmp_path.glob("*") if f.is_file())
    assert not logging.getLogger("ggp_client").handlers  # each client removes its file handler on exit


def test_without_a_key_sync_works_and_downloads_say_what_is_missing(tmp_path, monkeypatch):
    monkeypatch.delenv("GGP_API_KEY", raising=False)
    monkeypatch.chdir(tmp_path)  # no .env here

    async def go():
        async with portal(tmp_path, None) as p:
            chosen = await p.download(project="ggs")
            return chosen, p.rows, await p.download(db.select(p.con, country="at"), ext="dta")  # tried anyway

    chosen, rows, (done, _, bad) = asyncio.run(go())
    assert chosen == (0, 0, []) and rows == [] and done == 0  # listed, but nothing may be downloaded
    assert "A personal API key is required. (set GGP_API_KEY" in bad[0][1]
    text = (tmp_path / "ggp_client.log").read_text()
    assert "indexed 5 datasets" in text and "no API key: public catalogue only" in text
    assert "left out of downloads, they need your personal API key (GGP_API_KEY): ggs2-at-wave1, ggs2-nl-wave1" in text


def test_the_key_comes_from_a_dotenv_file_if_not_set(tmp_path, monkeypatch):
    monkeypatch.delenv("GGP_API_KEY", raising=False)
    monkeypatch.chdir(tmp_path)
    assert client.key_from_env_file() is None  # no .env
    for line in [f"GGP_API_KEY={KEY}", f"GGP_API_KEY = {KEY}", f'export GGP_API_KEY="{KEY}"',
                 f"GGP_API_KEY='{KEY}'  ", f"GGP_API_KEY={KEY}  # mine"]:
        (tmp_path / ".env").write_text(f"# keys\nOTHER=x\n{line}\n")
        assert client.key_from_env_file() == KEY, line
    def key(*a):
        async def go():
            async with ggpClient(tmp_path / "d", *a, auto_sync=False) as p:
                return p.api_key
        return asyncio.run(go())

    assert key() == KEY
    assert key("given") == "given"  # an argument or GGP_API_KEY comes first
    monkeypatch.setenv("GGP_API_KEY", "from-env")
    assert key() == "from-env"
    (tmp_path / ".env").write_text("GGP_API_KEY=\n")
    assert client.key_from_env_file() is None


def test_a_wrong_key_stops_sync_and_is_never_shown(tmp_path):
    async def go():
        async with portal(tmp_path, "wr0ng-k3y"):  # entering syncs
            pass

    with pytest.raises(ApiKeyError, match="Invalid or expired API key") as e:
        asyncio.run(go())
    assert "wr0ng" not in str(e.value) and "wr0ng" not in repr(portal(tmp_path, "wr0ng-k3y"))
    assert "wr0ng" not in (tmp_path / "ggp_client.log").read_text()


def test_the_key_goes_to_the_api_only(tmp_path):
    seen = []

    def spy(req):
        seen.append((req.url.host, req.headers.get("authorization"), req.headers.get("user-agent")))
        return handler(req)

    async def go():
        async with ggpClient(tmp_path, KEY, transport=httpx.MockTransport(spy)) as p:
            p.con.execute("UPDATE file SET url='https://evil.example/api/v1/files/95/download?sha256=' || sha256")
            return await p.download(country="at")

    done, _, bad = asyncio.run(go())
    assert done == 0 and "no checksum-pinned download link" in bad[0][1]
    assert seen == [("www.ggp-i.org", f"Bearer {KEY}", "ggp-client/0.5.0")]
    # The listing only: neither the key nor any request was sent to evil.example.


def test_client_holds_con_and_filtered_rows(tmp_path):
    async def go():
        async with ggpClient(tmp_path, KEY, transport=httpx.MockTransport(handler)) as p:  # entering syncs
            assert p.con.execute("SELECT COUNT(*) FROM dataset").fetchone()[0] == 5
            assert p.rows == [] and p.filters is None  # nothing chosen, nothing downloaded
            with pytest.raises(ValueError, match="choose what to download"):
                await p.download()
            with pytest.raises(ValueError, match="unknown country"):
                await p.download(country="xx")
            done = await p.download(project="ggs", round=2, wave=1, country=["at", "nl"], ext="dta")
            chosen = [r["slug"] for r in p.rows]  # NL needs an agreement: left out
            again = await p.download(ext="dta")  # no filters: the last choice
        async with ggpClient(tmp_path, KEY, auto_sync=False) as p:  # a new session: what is downloaded
            on_disk = [r["slug"] for r in p.rows]
        return done, chosen, again, on_disk

    done, chosen, again, on_disk = asyncio.run(go())
    assert done == (1, 0, []) and again == (0, 1, [])
    assert chosen == on_disk == ["ggs2-at-wave1"]
    text = (tmp_path / "ggp_client.log").read_text()
    assert "WARNING 1 of the datasets you chose are left out of downloads, they need an approved data agreement" in text
    assert ggpClient.__dataclass_fields__["data_dir"].default == "data"


def test_clients_close_resources_keep_logs_separate_and_mirror_the_api(tmp_path):
    current = files()

    def changing(req):
        if req.url.path == "/api/v1/files":
            return httpx.Response(200, json=current)
        return handler(req)

    async def go():
        p1 = ggpClient(tmp_path / "one", KEY, auto_sync=False, transport=httpx.MockTransport(changing))
        p2 = ggpClient(tmp_path / "two", KEY, auto_sync=False, transport=httpx.MockTransport(changing))
        async with p1, p2:
            await p1.sync()
            assert not (tmp_path / "two/ggp_client.log").read_text()
            current[:] = files()[:1]
            await p1.sync()
            assert [r["slug"] for r in p1.select()] == ["ggs2-at-wave1"]
            current.clear()
            with pytest.raises(RuntimeError, match="catalogue not changed"):
                await p1.sync()
            assert [r["slug"] for r in p1.select()] == ["ggs2-at-wave1"]
            current[:] = files()[:1]
            await p2.sync()
        return p1, p2

    p1, p2 = asyncio.run(go())
    assert (tmp_path / "one/ggp_client.log").read_text().count("sync: indexed") == 2
    assert (tmp_path / "two/ggp_client.log").read_text().count("sync: indexed") == 1
    for p in (p1, p2):
        with pytest.raises(sqlite3.ProgrammingError, match="closed database"):
            p.con.execute("SELECT 1")


def test_without_the_api_the_catalogue_on_disk_is_used(tmp_path, monkeypatch):
    monkeypatch.setattr(client, "RETRY_WAIT", 0)

    def down(req):
        raise httpx.ConnectError("offline", request=req)

    async def go(transport):
        async with ggpClient(tmp_path, KEY, transport=transport) as p:
            return len(p.select())

    with pytest.raises(RuntimeError, match="giving up"):  # nothing on disk yet: an error
        asyncio.run(go(httpx.MockTransport(down)))
    assert asyncio.run(go(httpx.MockTransport(handler))) == 4
    assert asyncio.run(go(httpx.MockTransport(down))) == 4  # synced before: used as it is, with a warning
    assert "WARNING sync failed, using the catalogue on disk" in (tmp_path / "ggp_client.log").read_text()


def test_download_ggs_script(tmp_path, capsys, monkeypatch):
    import importlib.util
    import json
    import pathlib
    import sys
    import pandas as pd
    import polars as pl
    import pyreadstat
    dta = tmp_path / "AT_w1.dta"  # a real labelled file in the fake AT download
    pyreadstat.write_dta(pd.DataFrame({"age": [1.0, 2.0, None], "aut01_2101": [1, 1, 1], "note": ["a", "b", "x" * 3000],
                                       "empty": [None, None, None]}).astype({"empty": "float64"}), dta,
                         column_labels=["Age group", "AT only", "Note", "Empty"],
                         variable_value_labels={"age": {1: "young", 2: "old"}})
    monkeypatch.setattr(sys.modules[__name__], "AT_ZIP", make_zip({"Data/AT_w1.dta": dta.read_bytes(),
                                                                   "Data/AT_w1.sav": b"sav"}))
    dta.unlink()
    path = pathlib.Path(__file__).parent.parent / "download_ggs.py"
    spec = importlib.util.spec_from_file_location("download_ggs", path)
    script = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(script)
    code = asyncio.run(script.main(tmp_path, api_key=KEY, transport=httpx.MockTransport(handler)))
    assert code == 0  # the fake NL file needs an agreement: left out of the downloads
    out = capsys.readouterr().out
    assert "download: 1 done, 0 skipped (already there), 0 failed" in out
    assert "stata: 1 done" in out
    assert tree(tmp_path / "download/raw") == ["ggs-ii/w1/at/ggs2_w1_at_v1.1.dta"]  # GGS only, dta only
    cons = tmp_path / "download/consolidated"
    assert tree(cons) == ["ggs-ii_w1.dta", "ggs-ii_w1.meta.json", "ggs-ii_w1.parquet"]
    meta = json.loads((cons / "ggs-ii_w1.meta.json").read_text())
    assert meta["value_labels"]["age"] == {"1": "young", "2": "old"} and "aut01_2101" not in meta["column_labels"]
    assert "aut01_2101" not in pl.read_parquet_schema(cons / "ggs-ii_w1.parquet")  # country-specific: left out
    df, m = pyreadstat.read_dta(cons / "ggs-ii_w1.dta", output_format="polars")
    assert m.variable_value_labels["age"] == {1: "young", 2: "old"} and m.column_names_to_labels["age"] == "Age group"
    assert df["ggp_country"].to_list() == ["AT"] * 3 and len(df["note"][2]) == 2045  # text cut to Stata's limit
    assert asyncio.run(script.main(tmp_path, api_key=KEY, transport=httpx.MockTransport(handler))) == 0
    assert "stata: 0 done, 1 skipped" in capsys.readouterr().out  # up to date: kept


def test_read_preprocess_and_consolidate(tmp_path):
    import json
    import pandas as pd
    import polars as pl
    import pyreadstat
    root, pre, out = tmp_path / "download/raw", tmp_path / "download/processed", tmp_path / "download/consolidated"
    at, nl, ffs = (root / "ggs-ii/w1/at/ggs2_w1_at_v1.1/[raw data]", root / "ggs-ii/w1/nl/ggs2_w1_nl_v1.0",
                   root / "ffs/us")
    for d in (at, nl, ffs):
        d.mkdir(parents=True)
    pyreadstat.write_dta(pd.DataFrame({"id": [1, 2], "age": [30, 40], "aut01_2101": [1, 1]}), at / "AT.dta",
                         column_labels=["id", "Age", "AT only"], variable_value_labels={"age": {30: "thirty"}})
    pyreadstat.write_sav(pd.DataFrame({"id": [9], "age": [99]}), at / "AT.sav")  # the same file: dta is read
    pl.DataFrame({"id": [3], "age": ["n/a"], "x": [1.5], "dem07_1801": [5], "att12_2101": [7]}).write_csv(nl / "NL.csv")
    (ffs / "ffs_us.sps").write_text("raw"), (pre / "ffs/us").mkdir(parents=True)
    pyreadstat.write_dta(pd.DataFrame({"V1": [1]}), pre / "ffs/us/converted_data_ffs_us.dta", column_labels=["Age"])
    ffs_row = dict(project="FFS", round=None, series="FFS", wave="", country="US", version="1",
                   local_path="ffs/us/ffs_us")
    assert [(p.name, str(rel)) for p, rel in processing.sources(ffs_row, root, pre)] == [
        ("converted_data_ffs_us.dta", "ffs/us/converted_data_ffs_us.dta")]  # labelled copy, not raw .sps
    assert processing.preprocess([ffs_row], root, pre) == (1, 0, [])  # parquet and meta.json next to the dta
    assert tree(pre / "ffs/us") == ["converted_data_ffs_us.dta", "converted_data_ffs_us.meta.json",
                                     "converted_data_ffs_us.parquet"]
    assert processing.preprocess([ffs_row], root, pre) == (0, 1, [])  # its own parquet is not a source
    rows = [dict(project="GGS", round=2, series="GGS-II", wave="w1", country=cc, version="1",
                 local_path=str(d.relative_to(root).parent if cc == "AT" else d.relative_to(root)))
            for cc, d in [("AT", at), ("NL", nl)]] + [dict(local_path=None)]  # not downloaded: ignored
    assert [p.name for p in processing.datafiles(at)] == ["AT.dta"] and read.read(at / "AT.sav")["age"][0] == 99
    got = asyncio.run(read.read_all_async([at / "AT.dta", nl / "NL.csv", at / "AT.sav"], 2))  # processes + polars
    assert [d["age"].to_list() for d in got] == [[30, 40], ["n/a"], [99]]

    assert processing.preprocess(rows[:1], root, pre) == (1, 0, [])
    assert asyncio.run(processing.preprocess_async(rows, root, pre)) == (1, 1, [])  # AT is already there
    df = read.read(next(pre.rglob("AT.parquet")))
    assert df["age"].to_list() == [30, 40] and df["ggp_country"].unique().to_list() == ["AT"]
    assert df["ggp_file"][0] == "ggs-ii/w1/at/ggs2_w1_at_v1.1/[raw data]/AT.dta" and df["ggp_round"][0] == 2
    m = json.loads(next(pre.rglob("AT.meta.json")).read_text())
    assert m["column_labels"]["age"] == "Age" and m["value_labels"]["age"] == {"30": "thirty"}
    assert not list(pre.rglob("NL.meta.json"))  # csv has no labels
    next(pre.rglob("AT.meta.json")).unlink()
    assert processing.preprocess(rows, root, pre) == (1, 1, [])  # a missing meta.json is made again

    assert asyncio.run(consolidate.consolidate_async(rows, root, pre, out)) == (1, 0, [])
    w1 = pl.read_parquet(out / "ggs-ii_w1.parquet")
    assert sorted(w1["age"].to_list()) == ["30.0", "40.0", "n/a"] and w1["x"].null_count() == 2
    assert "aut01_2101" not in w1.columns and "dem07_1801" not in w1.columns  # country-specific: left out
    assert w1.filter(pl.col("ggp_country") == "NL")["att12_2101"].to_list() == [7]  # Austria's number, not NL's
    assert consolidate.consolidate(rows, root, pre, out) == (0, 1, [])  # up to date: kept
    assert consolidate.consolidate(rows[1:], root, pre, out) == (1, 0, [])  # other files: made again
    assert pl.read_parquet(out / "ggs-ii_w1.parquet")["ggp_country"].to_list() == ["NL"]
    assert consolidate.consolidate(rows, root, pre, out) == (1, 0, [])  # AT back in, not "already present"
    assert sorted(pl.read_parquet(out / "ggs-ii_w1.parquet")["ggp_country"].unique()) == ["AT", "NL"]
    old = next(pre.rglob("NL.parquet")).stat().st_mtime - 10
    os.utime(out / "ggs-ii_w1.parquet", (old, old))  # as if NL was preprocessed again after it
    assert consolidate.consolidate(rows, root, pre, out) == (1, 0, [])  # an input newer than the result
    assert consolidate.consolidate(rows, root, pre, out) == (0, 1, [])
    # a country not in COUNTRY_NUMBERS: its number from its own `country` variable, if the file has one country
    lf = pl.LazyFrame({"country": [55.0, 55.0], "v1_5501": [1, 2], "v1_2101": [1, 2]})
    assert consolidate.country_columns(lf, "XX") == ["v1_5501"]
    assert consolidate.country_columns(pl.LazyFrame({"country": [55, 56], "v1_5501": [1, 2]}), "") == []
    assert asyncio.run(read.read_async(at / "AT.dta"))["age"].to_list() == [30, 40]
    assert not list(tmp_path.rglob("*.part.*"))


def test_download_is_tried_again_until_the_checksum_matches(tmp_path, monkeypatch):
    calls = []

    def flaky(req):
        if req.url.path != "/api/v1/files/95/download":
            return handler(req)
        calls.append(1)
        if len(calls) == 1:
            return httpx.Response(429, json={"detail": "Too many downloads."}, headers={"retry-after": "0"})
        if len(calls) == 2:
            return httpx.Response(200, content=AT_ZIP[:20])  # cut short: the checksum tells
        return handler(req)

    async def go(h, d):
        async with ggpClient(d, KEY, transport=httpx.MockTransport(h)) as p:
            return await p.download(country="at", ext="dta")

    assert asyncio.run(go(flaky, tmp_path / "a"))[:3:2] == (1, [])  # done, no failures
    assert len(calls) == 3

    calls.clear()  # always damaged: fails after RETRIES attempts, says why
    monkeypatch.setattr(client, "RETRIES", 2)
    always = lambda req: (calls.append(1) or httpx.Response(200, content=b"damaged")) \
        if req.url.path == "/api/v1/files/95/download" else handler(req)
    done, _, failed = asyncio.run(go(always, tmp_path / "b"))
    assert done == 0 and len(calls) == 2 and "checksum mismatch, 2 attempts" in failed[0][1]
    assert not list((tmp_path / "b").rglob("*.part"))

    calls.clear()  # a file that changed on the server since the sync: refused at once, not tried again
    changed = lambda req: (calls.append(1) or httpx.Response(409, json={"detail": "The file has changed."})) \
        if req.url.path == "/api/v1/files/95/download" else handler(req)
    done, _, failed = asyncio.run(go(changed, tmp_path / "c"))
    assert len(calls) == 1 and "HTTP 409: The file has changed. (the file changed since the last sync: run sync)" in failed[0][1]


def test_a_disk_error_while_downloading_is_tried_again(tmp_path, monkeypatch):
    opened = []

    def stalling_open(path, *a, **kw):  # a cloud-synced folder that times out once
        opened.append(path)
        if len(opened) == 1:
            raise TimeoutError(60, "Operation timed out")
        return open(path, *a, **kw)

    monkeypatch.setattr(client, "open", stalling_open, raising=False)

    async def go():
        async with ggpClient(tmp_path, KEY, transport=httpx.MockTransport(handler)) as p:
            return await p.download(country="at", ext="dta")

    assert asyncio.run(go())[:3:2] == (1, []) and len(opened) == 2  # done on the second try, no failures


def test_cite_links_the_page_to_downloaded_releases(tmp_path):
    def quote(version, tail=""):
        return (f'<div data-cite-text="O&#x27;Hara, A., &amp; B. (2024). Harmonized Generations and Gender Survey - Round '
                f'II, Wave 1 (2022) (Version {version}) [Data set]. GGP Data Archive.{tail}"></div>')
    page = ("<h3><b>Austria</b></h3>" + quote("1.0") + quote("1.1", " https://doi.org/10.71560/ggs2.at.w1.v1.1")
            + "<h3>Argentina (Buenos Aires)</h3>" + quote("1.2")
            + "<h3>Newland</h3>" + quote("1.0", " https://doi.org/10.71560/ggs2.zz.w1.v1.0") + "<h3>Oldland</h3>" + quote("1.0"))
    found, skipped = citations.parse_page(page)
    assert list(found) == [(2, "w1", "AT", "1.0"), (2, "w1", "AT", "1.1"), (2, "w1", "AR", "1.2"), (2, "w1", "ZZ", "1.0")]
    assert found[2, "w1", "AT", "1.0"].startswith("O'Hara, A., & B. (2024).")
    assert list(skipped.values()) == ["unknown country 'Oldland'"]

    answers = [httpx.Response(200, text=page), httpx.Response(200, text="<p>redesigned</p>")]

    def web(req):
        if req.url.path != citations.PAGE_URL:
            return handler(req)
        assert "authorization" not in req.headers  # the key goes to the API only
        return answers.pop(0) if answers else httpx.Response(404)

    async def run():
        async with ggpClient(tmp_path, KEY, transport=httpx.MockTransport(web)) as p:
            await p.download(country=["at", "us"], all_versions=True)
            rows = {r["slug"]: r["citation"] for r in await p.cite()}
            assert rows == {"ggs2-at-wave1": found[2, "w1", "AT", "1.1"], "ggs2-at-wave1-v1-0": found[2, "w1", "AT", "1.0"],
                            "ffs-us-thefamilyandfertilitysurvey": None}
            for _ in range(2):  # a page without citations, or no page: those read before stay
                assert [r["citation"] for r in await p.cite(country="at")] == [found[2, "w1", "AT", "1.1"]]
            assert await p.cite(country="nl") == []  # not downloaded
            p.con.execute("DELETE FROM citation")
            with pytest.raises(RuntimeError, match="404"):
                await p.cite()
    asyncio.run(run())


STUDY_PAGE = """<h1 class="x">Austria &ndash; Wave 1 <span>v{version}</span></h1>{link}
<dl><dt>Title</dt> <dd><p>Generations and Gender Survey{waves}</p></dd></dl>
<dl><dt>Data Collection Date</dt> <dd><p>Monday, October 31, 2022 - Sunday, March 12, 2023</p></dd></dl>"""
STUDY_LINK = '<a href="https://ggp.colectica.org/item/int.ggp/{0}">Explore Dataset on Colectica</a>'


def test_a_study_description_without_a_link_or_with_the_dates_of_several_waves():
    d = citations.parse_dataset(STUDY_PAGE.format(version="1.0", link="", waves=" Wave 1 &amp; Wave 2"))
    assert d == dict(title="Austria – Wave 1 v1.0", country_name="Austria", colectica_url=None, collected_from=None,
                     collected_to=None)
    assert citations.parse_dataset("<h1>Page not found</h1>") is None


def test_cite_generates_what_the_page_lacks_and_links_the_studies(tmp_path):
    quote = "A. (2024). Harmonized Generations and Gender Survey - Round II, Wave 1 (2022) (Version 1.0) [Data set]."
    creators = [{"name": "Ann Author"}, {"name": "Bo Writer"}]
    dois, asked = [{"attributes": dict(doi=f"10.71560/ggs2.{x}", creators=creators, publicationYear=2025)}
                   for x in ("at.w1", "at.w1.v1.0")], []  # the first covers all versions: no release

    def web(req):
        path = req.url.path
        asked.append(path)
        if req.url.host == "api.datacite.org":
            assert "authorization" not in req.headers  # the key goes to the GGP API only
            return httpx.Response(200, json={"data": dois})
        if path == citations.PAGE_URL:
            return httpx.Response(200, text=f'<h3>Austria</h3><p data-cite-text="{quote}"></p>')
        if path == "/dataset/ggs2-at-wave1/":
            return httpx.Response(200, text=STUDY_PAGE.format(version="1.1", link=STUDY_LINK.format("abc"), waves=""))
        if path == "/dataset/ggs2-at-wave1-v1-0/":  # no link: the study of the other release
            return httpx.Response(200, text=STUDY_PAGE.format(version="1.0", link="", waves=""))
        return handler(req)

    async def run():
        async with ggpClient(tmp_path, KEY, transport=httpx.MockTransport(web)) as p:
            await p.download(country=["at", "us"], all_versions=True)

            async def cite():
                asked.clear()
                return {r["slug"]: r for r in await p.cite()}
            rows = await cite()
            new, old = rows["ggs2-at-wave1"], rows["ggs2-at-wave1-v1-0"]
            assert old["citation"] == quote + " https://doi.org/10.71560/ggs2.at.w1.v1.0" and not old["generated_citation"]
            title = "Austria Harmonized Generations and Gender Survey - Round II, Wave 1 (2022–2023) (Version 1.1) [Data set]. "
            assert new["citation"] == new["generated_citation"] == (
                "Generations and Gender Programme. (n.d.). " + title +
                "GGP Data Archive. https://www.ggp-i.org/dataset/ggs2-at-wave1-v1-1/")
            assert new["colectica_url"] == old["colectica_url"] == "https://ggp.colectica.org/item/int.ggp/abc"
            assert rows["ffs-us-thefamilyandfertilitysurvey"]["citation"] is None  # its page is 404

            await p.sync()  # keeps what cite read
            dois.append({"attributes": dict(doi="10.71560/GGS2.AT.W1.V1.1", creators=creators, publicationYear=2025)})
            assert (await cite())["ggs2-at-wave1"]["citation"] == (
                "Ann Author; Bo Writer. (2025). " + title + "GGP Data Archive. https://doi.org/10.71560/GGS2.AT.W1.V1.1")
            assert "/dataset/ggs2-at-wave1/" not in asked  # read before
            p.force = True
            await cite()
            assert "/dataset/ggs2-at-wave1/" in asked

            found = parse.parse_files(files())[0]["ggs2-at-wave1"]
            db.upsert(p.con, "ggs2-at-wave1", dict(found, version="1.2"))  # another release: nothing of the old one stays
            row = p.con.execute("SELECT * FROM dataset WHERE slug='ggs2-at-wave1'").fetchone()
            assert row["title"] is row["colectica_url"] is row["generated_citation"] is None
    asyncio.run(run())


def test_generated_citations_name_the_creators_of_the_study():
    known = citations.study_authors()
    row = dict(title="Estonia – Wave 1 v4.3", country_name="Estonia", project="GGS", round=1, wave="w1", country="EE",
               version="4.3", slug="ggs1-ee-wave1", is_latest=1, collected_from=None, collected_to=None)
    assert citations.generate(row, known).startswith("Katus, K. (n.d.). Estonia Harmonized Generations")  # one full stop
    row.update(title="Finland – Wave 1 v1.0", round=2, country="FI", version="1.0")
    assert citations.generate(row, known).startswith("Population Research Institute of Family Federation of Finland. (2023). ")
