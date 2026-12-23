"""Command line: sync the catalogue, list datasets, download them."""
import argparse
import asyncio
import logging
import sys
from pathlib import Path

import httpx

from . import db, filters, processing, read
from .client import ggpClient


def positive(v):
    if int(v) < 1:
        raise argparse.ArgumentTypeError("must be 1 or more")
    return int(v)


def show(rows):
    print(f"{'id':>4}  {'series':<7} {'wave':<13} {'cc':<3} {'ver':<5} {'file':>5}  status")
    for r in rows:
        status = ("upcoming" if r["upcoming"] else "no file" if r["download_id"] is None
                  else r["local_path"] or ("not in the API catalogue" if not r["sha256"] else
                                           "no access" if r["can_download"] == 0 else "not downloaded"))
        print(f"{r['id']:>4}  {r['series']:<7} {r['wave'] or '-':<13} {r['country']:<3} "
              f"{r['version'] or '-':<5} {r['download_id'] or '-':>5}  {status}")
    print(f"{len(rows)} rows")


def main(argv=None):
    ap = argparse.ArgumentParser(prog="ggp-client", description="Index and download GGP datasets.")
    ap.add_argument("--data-dir", default="data", help="catalogue and log; downloads in download/raw, parquet in download/processed and download/consolidated")
    sub = ap.add_subparsers(dest="cmd", required=True)

    s = sub.add_parser("sync", help="index all datasets from the API (with GGP_API_KEY: also what only your key "
                                    "may see)")
    s.add_argument("--dump", metavar="DIR", help="also save the API's answer, for debugging")

    filters.add_arguments(sub.add_parser("list", help="show indexed datasets"))

    d = sub.add_parser("download", help="sync, then download, verify and unpack datasets (needs your API key in "
                                         "GGP_API_KEY)")
    filters.add_arguments(d)
    d.add_argument("--all", action="store_true", help="every file your key may download (instead of filters)")
    d.add_argument("--concurrency", type=positive, default=3)
    d.add_argument("--ext", nargs="+", default=[], help="datafile types to keep: dta sav csv (default: all three); "
                                                         "FFS data is converted to dta and/or sav (default: dta)")
    d.add_argument("--metadata", action="store_true", help="also keep documentation and other non-data files")
    d.add_argument("--force", action="store_true", help="download and overwrite even files that already exist")

    for cmd, text in [("preprocess", "save downloaded data files as parquet in <data-dir>/download/processed"),
                      ("consolidate", "stack preprocessed files per round and wave in <data-dir>/download/consolidated")]:
        c = sub.add_parser(cmd, help=text)
        filters.add_arguments(c)
        c.add_argument("--concurrency", type=positive, default=4)
        c.add_argument("--force", action="store_true", help="redo and overwrite files that already exist")

    c = sub.add_parser("cite", help="show how to cite the downloaded datasets, and their studies on Colectica")
    filters.add_arguments(c)
    c.add_argument("--force", action="store_true", help="read the page of every dataset again, not only of new ones")

    c = sub.add_parser("convert", help="convert one FFS dataset (.SPS and its .DAT) to sav, dta or csv, with labels")
    c.add_argument("sps", help="the .SPS file; the .DAT of the same name (or the only .DAT next to it) is read")
    c.add_argument("--ext", nargs="+", default=["sav"], choices=processing.FORMATS)
    c.add_argument("--force", action="store_true", help="overwrite existing files")

    a = ap.parse_args(argv)
    data = Path(a.data_dir)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s", datefmt="%H:%M:%S")

    if a.cmd == "convert":  # one dataset, outside the catalogue: written next to the .SPS
        sps = Path(a.sps)
        try:
            df, meta = processing.lower_case(*processing.read_ffs(sps, read._dat(sps)), sps.name)
        except (OSError, ValueError) as e:
            sys.exit(f"convert failed: {e}")
        for e in a.ext:
            t = sps.with_suffix("." + e)
            print(f"{t}: {'written' if processing.write(df, meta, t, a.force) else 'exists, kept (use --force)'}, "
                  f"{len(df)} cases, {len(df.columns)} variables")
        return

    if a.cmd == "sync":
        async def run():
            async with ggpClient(data, auto_sync=False) as p:
                return await p.sync(a.dump), p.api_key
        try:
            (found, skipped), key = asyncio.run(run())
        except (RuntimeError, httpx.HTTPError) as e:  # the API could not be reached, or refused the key
            sys.exit(f"sync failed: {e}")
        files = sum(len(v["files"]) for v in found.values())
        print(f"indexed {len(found)} datasets and {files} files in {data / 'catalogue.sqlite'}")
        if not key:
            print("no API key (GGP_API_KEY, or in .env): this is the public catalogue; protected files need the key")
        for name, why in skipped.items():
            print(f"left out: {name}: {why}")
        return

    if a.cmd == "list":
        data.mkdir(parents=True, exist_ok=True)
        try:
            show(db.select(db.connect(data / "catalogue.sqlite"), **filters.from_args(a)))
        except ValueError as e:
            sys.exit(str(e))
        return

    if a.cmd == "cite":
        async def cite():
            async with ggpClient(data, force=a.force, auto_sync=False) as p:
                return await p.cite(**filters.from_args(a))  # no filters: everything downloaded
        try:
            rows = asyncio.run(cite())
        except ValueError as e:
            sys.exit(str(e))
        except (RuntimeError, httpx.HTTPError) as e:
            sys.exit(f"cite failed: {e}")
        for r in rows:
            print(f"{r['local_path']}\n    {r['citation'] or 'no citation: its GGP page could not be read'}"
                  + ("\n    (generated: the GGP page has no citation for this release)" if r["generated_citation"] else "")
                  + f"\n    study: {r['colectica_url'] or 'no link to Colectica on its GGP page'}")
        print(f"{len(rows)} downloaded datasets", file=sys.stderr)
        return

    if a.cmd in ("preprocess", "consolidate"):
        async def work():
            async with ggpClient(data, concurrency=a.concurrency, force=a.force, auto_sync=False) as p:
                return await getattr(p, a.cmd)(**filters.from_args(a))  # no filters: everything downloaded
        try:
            done, skipped, failed = asyncio.run(work())
        except ValueError as e:
            sys.exit(str(e))
        print(f"{a.cmd}: {done} written, {skipped} skipped (up to date), failed {len(failed)}")
        for name, err in failed:
            print(f"failed: {name}: {err}")
        return

    async def run():
        async with ggpClient(data, concurrency=a.concurrency, force=a.force) as p:  # syncs the catalogue first
            if not p.api_key:
                print("no API key (GGP_API_KEY, or in .env): only open files can be downloaded (create a key on the "
                      "portal, under your account)", file=sys.stderr)
            return await p.download(ext=a.ext, metadata=a.metadata, all=a.all, **filters.from_args(a))
    try:
        done, skipped, failed = asyncio.run(run())
    except ValueError as e:  # nothing chosen, or a filter value that is not in the catalogue
        sys.exit(str(e))
    except (RuntimeError, httpx.HTTPError) as e:  # an empty catalogue and the API could not be reached, or a bad key
        sys.exit(f"sync failed: {e}")
    print(f"downloaded {done}, skipped {skipped} already present, failed {len(failed)}")
    for slug, err in failed:
        print(f"failed: {slug}: {err}")


if __name__ == "__main__":
    main()
