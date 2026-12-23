"""SQLite catalogue: one row per dataset release (version), one row per download file."""
import sqlite3
from datetime import datetime, timezone

from . import parse

SCHEMA = """
CREATE TABLE IF NOT EXISTS dataset (
  id INTEGER PRIMARY KEY AUTOINCREMENT,   -- stable catalogue number, never reused
  slug TEXT NOT NULL UNIQUE,
  project TEXT NOT NULL, round INTEGER, series TEXT NOT NULL, wave TEXT NOT NULL,
  country TEXT NOT NULL, country_name TEXT, version TEXT,
  is_latest INTEGER NOT NULL, upcoming INTEGER NOT NULL,
  title TEXT, collected_from TEXT, collected_to TEXT,
  colectica_url TEXT, page_url TEXT NOT NULL,
  rel_dir TEXT NOT NULL, stem TEXT NOT NULL, synced_at TEXT NOT NULL,
  generated_citation TEXT                   -- made by citations.generate: the GGP page has none for this release
);
CREATE TABLE IF NOT EXISTS file (
  download_id INTEGER PRIMARY KEY,
  dataset_id INTEGER NOT NULL REFERENCES dataset(id),
  label TEXT, size_mb REAL, url TEXT NOT NULL,  -- url: the API's download link, pinned to sha256
  sha256 TEXT,                              -- the file's checksum; NULL for a row an older version made
  can_download INTEGER,                     -- 0: your key may not download it (no key, or no approved agreement)
  local_path TEXT,                          -- folder the archive was unpacked into
  fetched TEXT,                             -- what was kept so far: datafile types plus "meta"
  downloaded_at TEXT
);
CREATE TABLE IF NOT EXISTS citation (       -- by release, not dataset id: a slug moves on to the next version
  round INTEGER NOT NULL, wave TEXT NOT NULL, country TEXT NOT NULL, version TEXT NOT NULL,
  citation TEXT NOT NULL,
  PRIMARY KEY (round, wave, country, version)
);
"""


def connect(path):
    con = sqlite3.connect(path)
    con.row_factory = sqlite3.Row
    con.executescript(SCHEMA)
    for table, col, kind in (("file", "fetched", "TEXT"), ("file", "sha256", "TEXT"), ("file", "can_download", "INTEGER"),
                             ("dataset", "generated_citation", "TEXT")):  # made by an older version
        if col not in {r[1] for r in con.execute(f"PRAGMA table_info({table})")}:
            con.execute(f"ALTER TABLE {table} ADD COLUMN {col} {kind}")
    return con


# what cite reads from a dataset's page: sync does not know it
STUDY = ("title", "country_name", "colectica_url", "collected_from", "collected_to")


def _now():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def upsert(con, slug, d):
    """Insert or refresh a dataset (keeping its id) and its files (keeping local_path)."""
    p = parse.describe(slug, d)
    version = d["version"] or p["version"]
    rel_dir, stem = parse.naming(p, slug, version)
    row = dict(
        slug=slug, project=p["project"], round=p["round"], series=p["series"], wave=p["wave"],
        country=p["country"], country_name=d["country_name"], version=version,
        is_latest=int(p["version"] is None), upcoming=int(p["upcoming"]), title=d["title"],
        collected_from=d["collected_from"], collected_to=d["collected_to"],
        colectica_url=d["colectica_url"], page_url=d.get("page_url") or parse.BASE + parse.FILES_URL,
        rel_dir=rel_dir, stem=stem, synced_at=_now(),
    )
    cols = ", ".join(row)
    marks = ", ".join(f":{c}" for c in row)
    sets = ", ".join(f"{c}=excluded.{c}" for c in row if c not in ("slug", *STUDY))
    # kept while the slug is the same release
    sets += "".join(f", {c}=CASE WHEN version IS excluded.version THEN {c} END" for c in (*STUDY, "generated_citation"))
    con.execute(f"INSERT INTO dataset({cols}) VALUES({marks}) ON CONFLICT(slug) DO UPDATE SET {sets}", row)
    ds_id = con.execute("SELECT id FROM dataset WHERE slug=?", (slug,)).fetchone()[0]
    for f in d["files"]:
        con.execute(
            "INSERT INTO file(download_id, dataset_id, label, size_mb, url, sha256, can_download) VALUES(?,?,?,?,?,?,?) "
            "ON CONFLICT(download_id) DO UPDATE SET dataset_id=excluded.dataset_id, label=excluded.label, "
            "size_mb=excluded.size_mb, url=excluded.url, sha256=excluded.sha256, can_download=excluded.can_download",
            (f["download_id"], ds_id, f["label"], f["size_mb"], f["url"], f.get("sha256"),
             None if f.get("can_download") is None else int(f["can_download"])),
        )
    if d["files"]:  # a file replaced in the catalogue
        keep = [f["download_id"] for f in d["files"]]
        con.execute(f"DELETE FROM file WHERE dataset_id=? AND download_id NOT IN ({','.join('?' * len(keep))})",
                    (ds_id, *keep))


def prune(con, slugs):
    """Remove datasets and files absent from the current API catalogue."""
    if not slugs:
        raise ValueError("refusing to empty the catalogue")
    marks = ",".join("?" * len(slugs))
    con.execute(f"DELETE FROM file WHERE dataset_id IN "
                f"(SELECT id FROM dataset WHERE slug NOT IN ({marks}))", slugs)
    con.execute(f"DELETE FROM dataset WHERE slug NOT IN ({marks})", slugs)


def save_citations(con, found):
    """Replace the stored citations by found (see citations.parse_page)."""
    with con:
        con.execute("DELETE FROM citation")
        con.executemany("INSERT INTO citation VALUES(?,?,?,?,?)", [(*k, text) for k, text in found.items()])


def save_studies(con, studies):
    """Store what the dataset pages say, {dataset id: citations.parse_dataset(page)}. A release whose page has no link
    to Colectica gets the one of another release of the same country and wave: it is the same study."""
    with con:
        for ds_id, d in studies.items():
            con.execute(f"UPDATE dataset SET {', '.join(f'{c}=:{c}' for c in STUDY)} WHERE id=:id", dict(d, id=ds_id))
        con.execute("UPDATE dataset SET colectica_url = (SELECT o.colectica_url FROM dataset o WHERE o.project = "
                    "dataset.project AND o.round = dataset.round AND o.wave = dataset.wave AND o.country = "
                    "dataset.country AND o.colectica_url IS NOT NULL ORDER BY o.is_latest DESC, o.id DESC LIMIT 1) "
                    "WHERE colectica_url IS NULL")


def mark_downloaded(con, download_id, rel_path, kept):
    """Record the folder and what is in it: `kept` (datafile types, "raw", "meta")."""
    con.execute("UPDATE file SET local_path=?, fetched=?, downloaded_at=? WHERE download_id=?",
                (rel_path, " ".join(sorted(set(kept))), _now(), download_id))
    con.commit()


def parse_ids(spec):
    """'3-7,10' -> [(3, 7), (10, 10)]; a reversed range '7-3' is read as 3-7."""
    out = []
    for part in spec.split(","):
        lo, _, hi = part.strip().partition("-")
        out.append(tuple(sorted((int(lo), int(hi or lo)))))
    return out


def _round(v):
    return {"i": 1, "ii": 2}.get(str(v).lower()) or int(v)


def _wave(v):
    v = str(v).lower()
    return "w" + v if v.isdigit() else v


def select(con, project=None, round=None, wave=None, country=None, ids=None,
           all_versions=False, downloadable=False):
    """Rows (one per file; datasets without a file appear once) matching all given filters.

    project, round, wave and country each take one value, a list of values, or None for all.
    Values are case-insensitive and are the names used in the download folders: project "ggs",
    round 2 (or "ii"), wave "w1" (or 1), country "nl". A value that matches nothing raises ValueError.
    downloadable: only files with a checksum-pinned link that your key may download (can_download).
    """
    where, args = [], []

    def isin(name, norm, vals):
        vals = [norm(v) for v in parse.many(vals)]
        if not vals:
            return
        known = {r[0] for r in con.execute(
            f"SELECT DISTINCT {name} FROM dataset WHERE {name} IS NOT NULL AND {name} != ''")}
        if known and (bad := set(vals) - known):  # a typo would otherwise silently select nothing
            raise ValueError(f"unknown {name} {sorted(map(str, bad))}; "
                             f"choose from {sorted(map(str, known))}")
        where.append(f"d.{name} IN ({','.join('?' * len(vals))})")
        args.extend(vals)

    isin("project", str.upper, project)
    isin("round", _round, round)
    isin("wave", _wave, wave)
    isin("country", str.upper, country)
    if ids:
        where.append("(" + " OR ".join("d.id BETWEEN ? AND ?" for _ in ids) + ")")
        args += [x for pair in ids for x in pair]
    if not all_versions:
        where.append("d.is_latest = 1")
    if downloadable:
        where.append("f.sha256 IS NOT NULL")  # a checksum-pinned link from the API
        where.append("COALESCE(f.can_download, 1) = 1")  # unknown (synced by 0.3.0): tried, the API decides
    sql = ("SELECT d.*, f.download_id, f.label, f.size_mb, f.url, f.sha256, f.can_download, f.local_path, f.fetched, "
           "COALESCE(c.citation, d.generated_citation) AS citation, "  # NULL until cite has run
           "(SELECT COUNT(*) FROM file WHERE dataset_id = d.id) AS n_files "
           "FROM dataset d LEFT JOIN file f ON f.dataset_id = d.id "
           "LEFT JOIN citation c ON c.round = d.round AND c.wave = d.wave AND c.country = d.country "
           "AND c.version = d.version")
    if where:
        sql += " WHERE " + " AND ".join(where)
    return con.execute(sql + " ORDER BY d.id, f.download_id", args).fetchall()
