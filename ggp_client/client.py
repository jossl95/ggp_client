"""Async access to the GGP data API: sync the catalogue, download, verify and unpack files."""
import asyncio
import contextvars
import functools
import hashlib
import json
import logging
import os
import re
from dataclasses import dataclass, field
from email.message import Message
from importlib.metadata import version
from pathlib import Path

import httpx

from . import citations, consolidate, db, extract, parse, processing

logging.getLogger("httpx").setLevel(logging.WARNING)  # its INFO lines print every request URL
log = logging.getLogger("ggp_client")  # never log api_key: it works as a password
LOG_FORMAT = "%(asctime)s %(levelname)s %(message)s"
RETRIES = 3  # attempts per request
RETRY_WAIT = 2.0  # seconds before the second attempt, doubled each time
MAX_WAIT = 60.0  # longest wait a Retry-After header may ask for (the API allows 60 downloads a minute)
ACTIVE_LOG = contextvars.ContextVar("ggp_client_active_log", default=None)


def _logged(method):
    @functools.wraps(method)
    async def wrapped(self, *args, **kwargs):
        token = ACTIVE_LOG.set(self._log_id)
        try:
            return await method(self, *args, **kwargs)
        finally:
            ACTIVE_LOG.reset(token)
    return wrapped


class ApiKeyError(RuntimeError):
    pass


def _detail(resp):
    """The API's error text ({"detail": ...}), else the HTTP reason."""
    try:
        return str(resp.json()["detail"])
    except (ValueError, KeyError, TypeError):
        return resp.reason_phrase or "error"


def key_from_env_file(path=".env"):
    """GGP_API_KEY from a .env file (lines NAME=value, spaces and quotes allowed), else None."""
    try:
        lines = Path(path).read_text(encoding="utf-8").splitlines()
    except (OSError, UnicodeDecodeError):
        return None
    for line in lines:
        m = re.fullmatch(r"\s*(?:export\s+)?GGP_API_KEY\s*=\s*(.*?)\s*", line)
        if m:
            v = m[1]
            if len(v) >= 2 and v[0] == v[-1] and v[0] in "'\"":
                v = v[1:-1]
            else:
                v = re.sub(r"\s+#.*", "", v)  # a comment after the value
            return v.strip() or None
    return None


def _wait(resp, attempt):
    try:
        return min(float(resp.headers["retry-after"]), MAX_WAIT)
    except (KeyError, ValueError, TypeError):
        return RETRY_WAIT * 2 ** (attempt - 1)


def _chosen(f):
    """Whether filters choose anything: a project, round, wave, country or ids (all_versions alone does not)."""
    return any(parse.many(f.get(k)) for k in ("project", "round", "wave", "country", "ids"))


@dataclass
class ggpClient:
    """The catalogue (self.con), the files you chose (self.rows), and the API connection.

    Use it as `async with ggpClient() as p:`; entering it syncs the catalogue from the API (auto_sync=False: not).
    If the API cannot be reached the catalogue as it is on disk is used, with a warning; a key the API refuses stops it.
    The steps choose the files: `await p.download(project="ggs", round=2)`. A step without filters works on the last
    choice; before any choice, preprocess and consolidate work on everything already downloaded (self.rows).
    api_key: your personal API key (create one on the portal, under your account); default: the GGP_API_KEY
    environment variable, else GGP_API_KEY in a .env file in the working directory. Without one, sync lists the
    public catalogue and only its open files can be downloaded.
    force: download and overwrite even files that already exist; by default existing files are never touched.
    Sync and downloads are logged to the "ggp_client" logger and to data_dir/ggp_client.log.
    Downloads go to data_dir/download/raw; FFS conversions and parquet files to data_dir/download/processed;
    stacked files to data_dir/download/consolidated;
    the catalogue and log stay in data_dir.
    """
    data_dir: str | Path = "data"
    api_key: str | None = field(default=None, repr=False)  # secret: never logged, stored or put in errors
    concurrency: int = 3
    force: bool = False
    auto_sync: bool = True
    transport: object = field(default=None, repr=False)

    def __post_init__(self):
        self.dir = Path(self.data_dir)
        self.dir.mkdir(parents=True, exist_ok=True)
        self.downloads = self.dir / "download" / "raw"
        self.processed = self.dir / "download" / "processed"
        self.consolidated = self.dir / "download" / "consolidated"
        if self.concurrency < 1:
            raise ValueError("concurrency must be 1 or more")  # 0 would wait forever
        self.api_key = (self.api_key or os.environ.get("GGP_API_KEY") or "").strip() or key_from_env_file()
        self.con = db.connect(self.dir / "catalogue.sqlite")
        self.filters = None  # the last choice of files, as keyword arguments of db.select; None: none yet
        self.sem = asyncio.Semaphore(self.concurrency)
        headers = {"User-Agent": f"ggp-client/{version('ggp-client')}"}
        if self.api_key:  # httpx drops it on a redirect to another site
            headers["Authorization"] = "Bearer " + self.api_key
        self.client = httpx.AsyncClient(base_url=parse.BASE, follow_redirects=True, timeout=60,
                                        transport=self.transport, headers=headers)
        self._log_file = logging.FileHandler(self.dir / "ggp_client.log", encoding="utf-8")
        self._log_file.setFormatter(logging.Formatter(LOG_FORMAT))
        self._log_id = object()
        self._log_file.addFilter(lambda record: ACTIVE_LOG.get() is self._log_id)
        log.addHandler(self._log_file)
        if log.level == logging.NOTSET:  # INFO by default; a level you set yourself is kept
            log.setLevel(logging.INFO)

    @property
    def rows(self):
        """The files of the last choice that your key may download or that are downloaded already; before any choice,
        those already downloaded."""
        if self.filters is None:
            return [r for r in db.select(self.con, all_versions=True) if r["local_path"]]
        return [r for r in db.select(self.con, **self.filters)
                if r["local_path"] or (r["sha256"] and r["can_download"] != 0)]

    def select(self, project=None, round=None, wave=None, country=None, ids=None, all_versions=False):
        """The rows that match the filters and that your key may download (see db.select). A value that is not in the
        catalogue raises ValueError."""
        return db.select(self.con, project=project, round=round, wave=wave, country=country, ids=ids,
                         all_versions=all_versions, downloadable=True)

    def blocked(self, **filters):
        """The rows that match the filters (default: the last choice) but that your key may not download."""
        f = filters if _chosen(filters) else self.filters or {}
        return [r for r in db.select(self.con, **f) if r["sha256"] and r["can_download"] == 0]

    def _choose(self, f, everything=False, required=False):
        """Make filters f (or everything) the current choice; without either keep the last one. Checks the values."""
        f = {k: v for k, v in f.items() if v is not None}
        if _chosen(f) or everything:
            db.select(self.con, **f)  # raises ValueError for a value that is not in the catalogue
            self.filters = f if _chosen(f) else {"all_versions": f.get("all_versions", False)}
            if required:  # downloads: say which chosen files your key may not download
                self._warn_blocked()
        elif required and self.filters is None:
            raise ValueError("choose what to download: project=, round=, wave=, country= or ids=, or all=True")

    def _warn_blocked(self):
        if blocked := list(dict.fromkeys(r["slug"] for r in self.blocked())):  # catalogue order, one per dataset
            log.warning("%d of the datasets you chose are left out of downloads, %s: %s%s", len(blocked),
                        "they need an approved data agreement" if self.api_key else
                        "they need your personal API key (GGP_API_KEY)",
                        ", ".join(blocked[:10]), f" and {len(blocked) - 10} more" if len(blocked) > 10 else "")

    @_logged
    async def __aenter__(self):
        if not self.auto_sync:
            return self
        try:
            await self.sync()
        except (RuntimeError, httpx.HTTPError) as e:  # ApiKeyError too
            if isinstance(e, ApiKeyError) or not db.select(self.con, all_versions=True):
                await self.__aexit__()
                raise
            log.warning("sync failed, using the catalogue on disk: %s", e)
        return self

    async def __aexit__(self, *exc):
        try:
            await self.client.aclose()
        finally:
            try:
                self.con.close()
            finally:
                log.removeHandler(self._log_file)
                self._log_file.close()

    async def _get(self, url):
        req = self.client.build_request("GET", url)
        if not url.startswith("/api/"):  # a page of the website: the key goes to the API only
            req.headers.pop("Authorization", None)
        for attempt in range(1, RETRIES + 1):
            wait = RETRY_WAIT * 2 ** (attempt - 1)
            try:
                async with self.sem:
                    r = await self.client.send(req)
            except httpx.TransportError as e:
                problem = type(e).__name__
            else:
                if r.status_code == 401:
                    raise ApiKeyError(f"{_detail(r)} (GGP_API_KEY)")
                if r.status_code < 500 and r.status_code != 429:
                    if r.is_error:
                        raise RuntimeError(f"{url}: HTTP {r.status_code}: {_detail(r)}")
                    return r
                problem, wait = f"HTTP {r.status_code}", _wait(r, attempt)
            log.warning("%s: %s, attempt %d of %d", url, problem, attempt, RETRIES)
            if attempt < RETRIES:
                await asyncio.sleep(wait)
        raise RuntimeError(f"giving up on {url}: {problem}")

    @_logged
    async def sync(self, dump=None):
        """Index the catalogue from the API. Returns ({slug: dataset}, {file: why it was left out}).

        Without an API key the public catalogue is listed; with one, also what only your key may see.
        dump: a folder to save the API's answer in (files.json), for debugging.
        """
        entries = (await self._get(parse.FILES_URL)).json()
        if dump:
            Path(dump).mkdir(parents=True, exist_ok=True)
            (Path(dump) / "files.json").write_text(json.dumps(entries, indent=1), encoding="utf-8")
        found, skipped = parse.parse_files(entries)
        if not found:
            raise RuntimeError("the API returned no usable datasets; catalogue not changed")
        for name, why in skipped.items():
            log.warning("sync: %s left out: %s", name, why)
        slugs = sorted(found, key=lambda s: parse.sort_key(s, found[s]))
        with self.con:
            for slug in slugs:  # a fresh db numbers datasets in this order
                db.upsert(self.con, slug, found[slug])
            db.prune(self.con, slugs)
        log.info("sync: indexed %d datasets (%d files), %d files left out%s", len(found),
                 sum(len(d["files"]) for d in found.values()), len(skipped),
                 "" if self.api_key else "; no API key: public catalogue only")
        return found, skipped

    @_logged
    async def download(self, rows=None, root=None, ext=None, metadata=False, *, project=None, round=None, wave=None,
                       country=None, ids=None, all_versions=False, all=False):
        """Download the files you choose and unpack them under root (default: data_dir/download/raw).

        project, round, wave, country, ids, all_versions: the files to download (see db.select), which become the
        choice of the steps after it; all=True: every file your key may download. Without either, the last choice;
        without a last choice, ValueError. rows: these rows instead. Files your key may not download are left out,
        with a warning.

        ext: datafile type(s) to keep (dta, sav, csv): one value, a list, or None for all three.
        metadata: also keep the non-data files (documentation, codebooks) from the archives.
        A file that was already unpacked for these options is skipped; asking for more later
        (another ext, or metadata) downloads it again and adds the missing files to the folder.
        Files that already exist are never overwritten, unless the client was made with force=True.
        FFS: the .dat, .sps and .tbl files are kept under root, as ffs/<cc>/<stem>.dat etc., and the data is converted
        (processing.convert), with variable and value labels, to
        data_dir/download/processed/ffs/<cc>/converted_data_<dataset-stem>.<ext>: dta and/or sav as ext names them,
        else dta.
        Returns (done, skipped, [(slug, error)]).
        """
        if rows is None:
            self._choose(dict(project=project, round=round, wave=wave, country=country, ids=ids,
                              all_versions=all_versions), everything=all, required=True)
            rows = db.select(self.con, **self.filters, downloadable=True)
        root = Path(root or self.downloads)
        want = extract.norm_ext(ext)
        convert = (sorted(want & {"dta", "sav"}) if parse.many(ext) else []) or ["dta"]  # FFS: labelled types only
        meta = {"meta"} if metadata else set()
        kept = want | meta
        done = skipped = 0
        failed = []

        async def one(r):
            nonlocal done, skipped
            k = ({"raw"} | set(convert) | meta) if r["project"] == "FFS" else kept
            lp = r["local_path"]
            there = bool(lp) and any((root / lp).parent.glob(Path(lp).name + "*"))  # its files, or its old folder
            prev = set((r["fetched"] or "").split()) if there else set()  # a deleted folder holds nothing
            if not self.force and there and k <= prev:
                skipped += 1
                log.info("skipped %s: already in %s", r["slug"], r["local_path"])
                return
            log.info("downloading %s (file %d)", r["slug"], r["download_id"])
            try:
                rel, n, size = await self._fetch(r, root, want, metadata, convert)
            except Exception as e:  # one bad file must not stop the batch
                failed.append((r["slug"], str(e) or type(e).__name__))
                log.error("failed %s: %s", r["slug"], failed[-1][1])
                return
            db.mark_downloaded(self.con, r["download_id"], rel, k | (prev if rel == r["local_path"] else set()))
            done += 1
            log.info("downloaded %s: %.1f MB, %d files kept in %s", r["slug"], size / 1e6, n, rel)

        log.info("download: %d files, keeping %s", len(rows), " ".join(sorted(kept)))
        await asyncio.gather(*(one(r) for r in rows))
        log.info("download: %d done, %d skipped, %d failed", done, skipped, len(failed))
        return done, skipped, failed

    def _rows(self, rows, f):
        if rows is not None:
            return rows
        self._choose(f)
        return self.rows

    @_logged
    async def preprocess(self, rows=None, *, project=None, round=None, wave=None, country=None, ids=None,
                         all_versions=False):
        """Save the downloaded data files you choose (default: self.rows; filters as in download) as parquet in
        data_dir/download/processed, `concurrency` at a time (see processing.preprocess). Returns (done, skipped,
        [(file, error)])."""
        rows = self._rows(rows, dict(project=project, round=round, wave=wave, country=country, ids=ids,
                                     all_versions=all_versions))
        return await processing.preprocess_async(rows, self.downloads, self.processed, self.force, self.concurrency)

    @_logged
    async def consolidate(self, rows=None, *, project=None, round=None, wave=None, country=None, ids=None,
                          all_versions=False):
        """Stack the preprocessed files you choose (default: self.rows; filters as in download) per series and wave
        into data_dir/download/consolidated/<series>_<wave>.parquet (see the consolidate module). Returns (done,
        skipped, [(name, error)])."""
        rows = self._rows(rows, dict(project=project, round=round, wave=wave, country=country, ids=ids,
                                     all_versions=all_versions))
        return await consolidate.consolidate_async(rows, self.downloads, self.processed, self.consolidated, self.force)

    @_logged
    async def cite(self, *, project=None, round=None, wave=None, country=None, ids=None, all_versions=False):
        """Read the citations and the links to the studies on Colectica into the catalogue, for all datasets. Returns
        the rows of the downloaded datasets you choose (default: self.rows; filters as in download), one per dataset
        release, with r["citation"] and r["colectica_url"] (None if the GGP links none).

        The citation is the one on the GGP citation guidelines page, with the DOI of DataCite if it has none. If the
        page has none, it is made from DataCite and the dataset's own page (see citations.generate) and is in
        r["generated_citation"] too. The first time this reads the page of every dataset, which takes a minute; after
        that only those of new releases (force=True: all).

        If the guidelines page cannot be read, what was read earlier is used, with a warning."""
        try:
            found, skipped = citations.parse_page((await self._get(citations.PAGE_URL)).text)
            if not found:
                raise RuntimeError(f"no citations found on {parse.BASE}{citations.PAGE_URL}")
        except (RuntimeError, httpx.HTTPError) as e:
            if not self.con.execute("SELECT 1 FROM citation").fetchone():
                raise
            log.warning("cite: using the citations read earlier: %s", e)
        else:
            for text, why in skipped.items():
                log.warning("cite: left out: %s: %s", why, text)
            await self._link_studies(found)
        rows = self._rows(None, dict(project=project, round=round, wave=wave, country=country, ids=ids,
                                     all_versions=all_versions))
        return list({r["slug"]: r for r in rows if r["local_path"]}.values())

    async def _link_studies(self, found):
        """Store the page's citations (found) and the study of every dataset, and generate the citations missing."""
        try:
            datacite = citations.parse_datacite((await self._get(citations.DATACITE_URL)).json())
        except (RuntimeError, httpx.HTTPError, ValueError, KeyError) as e:
            log.warning("cite: no DOIs added, DataCite cannot be read: %s", e)
            datacite = {}
        db.save_citations(self.con, citations.add_dois(found, datacite))
        studies = {}

        async def one(r):
            try:
                study = citations.parse_dataset((await self._get(f"/dataset/{r['slug']}/")).text)
                if not study:
                    raise RuntimeError("no dataset on the page")
                studies[r["id"]] = study
            except (RuntimeError, httpx.HTTPError) as e:
                log.warning("cite: no study information for %s: %s", r["slug"], e)

        todo = [r for r in self.con.execute("SELECT * FROM dataset ORDER BY id") if self.force or not r["title"]]
        log.info("cite: reading the pages of %d datasets", len(todo))
        await asyncio.gather(*(one(r) for r in todo))
        db.save_studies(self.con, studies)
        sources = {**citations.study_authors(), **datacite}
        with self.con:
            for r in self.con.execute("SELECT * FROM dataset").fetchall():
                known = (r["round"], r["wave"], r["country"], r["version"]) in found
                self.con.execute("UPDATE dataset SET generated_citation=? WHERE id=?",
                                 (None if known else citations.generate(r, sources), r["id"]))

    async def _download(self, r, part, stem):
        """Stream the file of row r to `part` and check its SHA-256; returns (file name, bytes).

        The link carries the checksum, so the API refuses a file that changed (HTTP 409) and a file that arrives
        damaged fails the check here. A dropped connection, a server error, a rate limit (HTTP 429) or a failed
        check is tried again, RETRIES times in all.
        """
        m = parse.DOWNLOAD_PATH.fullmatch(r["url"].removeprefix(parse.BASE))
        if not m:  # also: the key is only ever sent to the API
            raise RuntimeError("no checksum-pinned download link: run sync")
        expected = m[1]
        for attempt in range(1, RETRIES + 1):
            size, wait, digest = 0, RETRY_WAIT * 2 ** (attempt - 1), hashlib.sha256()
            try:
                async with self.sem, self.client.stream("GET", m[0]) as resp:
                    if resp.status_code in (429,) or resp.status_code >= 500:
                        problem, wait = f"HTTP {resp.status_code}", _wait(resp, attempt)
                    elif resp.is_error:
                        await resp.aread()
                        hint = {401: " (set GGP_API_KEY to your personal API key)" if not self.api_key else
                                     " (GGP_API_KEY)",
                                403: " (request access to this dataset on the portal, then run sync)",
                                409: " (the file changed since the last sync: run sync)"}.get(resp.status_code, "")
                        raise RuntimeError(f"HTTP {resp.status_code}: {_detail(resp)}{hint}")
                    else:
                        disposition = Message()  # parses filename*=UTF-8''... and quoting, as mail headers do
                        disposition["content-disposition"] = resp.headers.get("content-disposition", "")
                        name = disposition.get_filename() or r["label"] or stem
                        with open(part, "wb") as f:  # shortcut: blocking write per 64 KB chunk, use aiofiles if it ever matters
                            async for chunk in resp.aiter_bytes(1 << 16):
                                f.write(chunk)
                                digest.update(chunk)
                                size += len(chunk)
                        if digest.hexdigest() == expected:
                            return name, size
                        problem = "checksum mismatch"
            except httpx.TransportError as e:
                problem = type(e).__name__
            except OSError as e:  # writing the .part file: a cloud-synced folder (OneDrive) can stall, Errno 60
                problem = str(e)
            if attempt == RETRIES:
                raise RuntimeError(f"download failed: {problem}, {RETRIES} attempts")
            log.warning("%s: %s, attempt %d of %d", r["slug"], problem, attempt, RETRIES)
            await asyncio.sleep(wait)

    async def _fetch(self, r, root, want, metadata, convert=()):
        stem = r["stem"] + (f"_{r['download_id']}" if r["n_files"] > 1 else "")
        dest = root / r["rel_dir"]  # the country folder: its files are named after the dataset, <stem>.dta
        part = dest.with_name(stem + ".part")
        try:
            dest.parent.mkdir(parents=True, exist_ok=True)
            name, size = await self._download(r, part, stem)
            if r["project"] == "FFS":  # a conversion error fails this file, not the batch
                n = await asyncio.to_thread(processing.unpack, part, name, dest, stem, want, metadata,
                                            convert, self.force, self.processed / r["rel_dir"])
            else:
                n = await asyncio.to_thread(extract.unpack_dataset, part, name, dest, stem, want, metadata, self.force)
        finally:
            part.unlink(missing_ok=True)
        if not n:
            raise RuntimeError(f"no matching files in the archive (looked for {', '.join(sorted(want))})")
        return f"{r['rel_dir']}/{stem}", n, size
