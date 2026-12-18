"""Pure parsing and naming helpers: no network, no database."""
import re

BASE = "https://www.ggp-i.org"
FILES_URL = "/api/v1/files"  # every file of every release; the key adds what only it may see
# the catalogue's download_url: a file pinned to its SHA-256, so a changed file fails instead of being saved
DOWNLOAD_PATH = re.compile(r"/api/v1/files/[0-9]+/download[?]sha256=([0-9a-f]{64})")
SAFE_ID = re.compile(r"[a-z0-9]+(?:-[a-z0-9]+)*")  # API dataset ids become folder names: nothing else gets in
SAFE_VERSION = re.compile(r"[0-9]+(?:\.[0-9]+)*")

# slug key -> (project, round, series folder name)
SERIES = {
    "ggs1": ("GGS", 1, "GGS-I"),
    "ggs2": ("GGS", 2, "GGS-II"),
    "ffs": ("FFS", None, "FFS"),
}
NO_WAVE = {"thefamilyandfertilitysurvey"}  # FFS is one survey per country
NO_COUNTRY = {"hh", "additional", "other"}  # Harmonized Histories and Additional Datasets (older versions: other)

# ggs2-at-wave1, ggs2-at-wave1-v1-0 (older version), upcoming-ggs2-fr-wave1
SLUG_RE = re.compile(
    r"(?P<upcoming>upcoming-)?(?P<key>[a-z0-9]+)-(?P<cc>[a-z]{2})-"
    r"(?P<wave>[a-z0-9]+?)(?:-v(?P<ver>\d+(?:-\d+)*))?"
)


def many(v):
    """None -> [] (no filter), one value -> [value], list/tuple/set -> list."""
    return [] if v is None else [v] if isinstance(v, (str, int)) else list(v)


def parse_slug(slug):
    key, _, name = slug.partition("-")
    if key in NO_COUNTRY:  # hh-..., other-...: no country or wave, the name stands in for the wave
        return dict(key=key, project=key.upper(), round=None, series=key.upper(), country="",
                    wave=name, version=None, upcoming=False)
    m = SLUG_RE.fullmatch(slug)
    if not m:  # unknown pattern: still indexed, under OTHER
        return dict(key=None, project="OTHER", round=None, series="OTHER", country="",
                    wave=slug, version=None, upcoming=False)
    project, rnd, series = SERIES.get(m["key"], (m["key"].upper(), None, m["key"].upper()))
    wave = "" if m["wave"] in NO_WAVE else re.sub(r"^wave", "w", m["wave"])
    return dict(key=m["key"], project=project, round=rnd, series=series, country=m["cc"].upper(),
                wave=wave, version=m["ver"].replace("-", ".") if m["ver"] else None,
                upcoming=bool(m["upcoming"]))


def describe(slug, d):
    """What the catalogue stores of a dataset: parse_slug's fields, with the project, country and wave taken from the
    API's collection, country and wave when sync gave them. The slug alone misses some: GGS-I Turkey is
    ggs1-country-10-wave1, a country without a code, whose id part (country-10) then stands in for the code.
    """
    p = parse_slug(slug)
    key = (d.get("collection") or "").lower()
    if not key:
        return p
    project, rnd, series = SERIES.get(key, (key.upper(), None, key.upper()))
    wave = (d.get("wave") or "").lower()
    country = "" if key in NO_COUNTRY else (d.get("country") or "").upper()
    if not country and key not in NO_COUNTRY:
        ds = d.get("dataset_id") or ""
        if ds.startswith(key + "-") and ds.endswith("-" + wave):
            country = ds[len(key) + 1:-len(wave) - 1].upper()
    return dict(p, key=key, project=project, round=rnd, series=series, country=country,
                wave="" if wave in NO_WAVE else re.sub(r"^wave", "w", wave))


def naming(p, slug, version):
    """Folder and file stem, both lowercase, e.g. ('ggs-ii/w1/at', 'ggs2_w1_at_v1.1').

    A wave that adds a name to a wave or the pilot gets a folder in it: w2pilot is w2/pilot, pilotfollowup pilot/followup.
    """
    v = f"_v{version}" if version else ""
    if p["key"] is None:
        return "other", slug + v
    stem = "_".join(x for x in (p["key"], p["wave"], p["country"].lower()) if x) + v
    wave = re.sub(r"^(w\d+|pilot)(?=[a-z])", r"\1/", p["wave"])
    return "/".join(x for x in (p["series"], wave, p["country"]) if x).lower(), stem


def sort_key(slug, d=None):
    """Catalogue order: project, round, wave, country, slug (d: the dataset as parse_files gives it, see describe)."""
    p = describe(slug, d or {})
    return (p["project"], p["round"] or 0, p["wave"], p["country"], slug)


def _version_key(v):
    return tuple(int(x) for x in (v or "0").split("."))


def parse_files(entries):
    """The API's file list as datasets by slug, and the files left out: ({slug: dataset}, {file: reason}).

    A dataset id (ggs2-at-wave1) lists every release. The newest is the dataset itself, an older one gets
    -v<version> (ggs2-at-wave1-v1-0), as the portal names its pages. Files of one release are one dataset with
    several files. A file without a checksum-pinned download_url (awaiting verification) is left out, and so is one
    whose id, version, collection, wave or country could not be a folder name. A dataset keeps the API's collection,
    country and wave (see describe), a file whether your key may download it (can_download).
    """
    ok, skipped = [], {}
    for e in entries:
        name = f"{e.get('dataset_id')} {e.get('version') or ''} (file {e.get('id')})".replace("  ", " ")
        m = DOWNLOAD_PATH.fullmatch(e.get("download_url") or "")
        if not m or m[1] != e.get("sha256"):
            skipped[name] = "no checksum-pinned download link yet (awaiting verification)"
        elif not SAFE_ID.fullmatch(e["dataset_id"] or "") or not SAFE_VERSION.fullmatch(e["version"] or "0") or not all(
                SAFE_ID.fullmatch((e.get(k) or x).lower()) for k, x in (("collection", ""), ("wave", ""), ("country", "x"))):
            skipped[name] = "dataset id, version, collection, wave or country is not a safe folder name"
        else:
            ok.append(e)
    newest = {}
    for e in ok:
        newest[e["dataset_id"]] = max(newest.get(e["dataset_id"], ()), _version_key(e["version"]))
    found = {}
    for e in sorted(ok, key=lambda e: e["id"]):
        ds, version = e["dataset_id"], e["version"] or None
        slug = ds if _version_key(version) == newest[ds] else f"{ds}-v{(version or '0').replace('.', '-')}"
        release = "latest" if slug == ds else f"v{version}"
        d = found.setdefault(slug, dict(title=None, country_name=None, version=version, collected_from=None,
                                        collected_to=None, colectica_url=None, files=[],
                                        page_url=f"{BASE}/api/v1/datasets/{ds}/{release}", dataset_id=ds,
                                        collection=e["collection"], country=e["country"], wave=e["wave"]))
        d["files"].append(dict(download_id=e["id"], url=BASE + e["download_url"], label=e["filename"],
                               size_mb=None, sha256=e["sha256"], can_download=bool(e.get("can_download", True))))
    return found, skipped
