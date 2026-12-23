"""Stack the preprocessed parquet files per round and wave into one file: data_dir/download/consolidated/<series>_<wave>.parquet.

    download/consolidated/ggs-ii_w1.parquet   every GGS-II wave 1 country
    download/consolidated/ggs-i_w2.parquet
    download/consolidated/ffs.parquet         FFS has no waves

Columns are matched by name; a column a country lacks is null there, and a column with different types in
different countries gets the type that holds both (a number and a text column become text). The ggp_country
and ggp_file columns say where each row came from. Everything is lazy: polars streams the files into the result.

Country-specific variables are left out: GGS names them after the GGP country number, <name>_<country><nn>
(aut01a_2101 and covid_2201a are Austria's 21 and Estonia's 22; dem07_1401 is Germany's 14). The number is the file's own
`country` variable, or else COUNTRY_NUMBERS. The per-country files in download/processed keep them.
Each result gets <name>.meta.json: the variable and value labels of its input files, harmonized (see
labels.merged_meta). to_stata() writes <name>.dta from the two, with the labels applied.
An existing result is kept while it is up to date: it holds exactly the files of the rows given and is newer
than all of them. Otherwise (a country added or left out, a file preprocessed again) it is made again.
"""
import asyncio
import json
import logging
import os
import re
from collections import Counter, defaultdict
from pathlib import Path

import polars as pl
import pyreadstat

from . import labels, processing, read

log = logging.getLogger("ggp_client")

# GGP country numbers, as in the `country` variable of the GGS-II files (Kazakhstan's file has none: from its names)
COUNTRY_NUMBERS = dict(AT=21, CZ=28, DE=14, DK=37, EE=22, FI=39, FR=15, GB=43, HK=38, HR=31, IS=44, KZ=34, MD=35,
                       NL=18, NO=20, PL=26, SE=29, TW=41, UY=40)


def groups(rows, root, pre):
    """{name: [(parquet file, country, source path)]} for the preprocessed files of rows, per series and wave."""
    out = defaultdict(list)
    for r in rows:
        for _, rel in processing.sources(r, root, pre):
            f = Path(pre) / rel.with_suffix(".parquet")
            name = f"{r['series']}_{r['wave']}" if r["wave"] else r["series"]
            if f.exists():
                out[name.lower()].append((f, r["country"], rel.as_posix()))
    return dict(out)


def country_columns(lf, country):
    """The names in lf that end in this country's number: aut01a_2101 for Austria (21).

    The number is the file's own `country` variable, when it holds one value in 10-99; else COUNTRY_NUMBERS, by the
    country code of the dataset (Kazakhstan's file has no `country` variable; a table never knows a new country).
    """
    names = lf.collect_schema().names()
    own = next((c for c in names if c.lower() == "country"), None)
    number = None
    if own:
        vals = lf.select(pl.col(own).drop_nulls().unique()).collect().to_series().to_list()
        v = vals[0] if len(vals) == 1 else None  # several countries in one file: no number of its own
        number = int(v) if isinstance(v, (int, float)) and 10 <= v < 100 else None
    number = number or COUNTRY_NUMBERS.get((country or "").upper())
    return [c for c in names if number and re.search(rf"_{number}\d\d[a-z]*$", c, re.I)]


def plan(files):
    """The stacked LazyFrame of [(parquet file, country, source path)], without country-specific variables."""
    frames = []
    for f, country, _ in files:
        lf = pl.scan_parquet(f, glob=False)
        if drop := country_columns(lf, country):
            log.info("consolidate: leaving out %d %s-specific variables of %s", len(drop), country, f.name)
        frames.append(lf.drop(drop))
    return pl.concat(frames, how="diagonal_relaxed")


def current(target, files):
    """True if target was made from exactly these files (its ggp_file column) and is newer than all of them."""
    try:
        if target.stat().st_mtime < max(f.stat().st_mtime for f, *_ in files) or not _meta(target).exists():
            return False
        have = pl.scan_parquet(target, glob=False).select(pl.col("ggp_file").unique()).collect().to_series()
        return set(have) == {src for *_, src in files}
    except (OSError, pl.exceptions.PolarsError):  # missing or unreadable: make it again
        return False


def _todo(rows, root, pre, out, force):
    out = Path(out)
    out.mkdir(parents=True, exist_ok=True)
    todo, skipped = {}, 0
    for name, files in groups(rows, root, pre).items():
        if not force and current(out / f"{name}.parquet", files):
            skipped += 1
        else:
            todo[name] = files
    return todo, skipped


_meta = labels.meta_path


def _done(out, name, files):
    target = out / f"{name}.parquet"
    columns = set(pl.scan_parquet(out / f"{name}.part.parquet", glob=False).collect_schema().names())  # [ ] in a folder name is no pattern
    _meta(target).write_text(json.dumps(labels.merged_meta(files, columns), ensure_ascii=False, indent=1), encoding="utf-8")
    os.replace(out / f"{name}.part.parquet", target)  # last: a parquet without its meta.json is never current
    log.info("consolidated %d files into %s.parquet", len(files), name)


STATA_TEXT = 2045  # the longest text pyreadstat writes to Stata (no strL)
STATA_LONG = (-2_147_483_647, 2_147_483_620)  # the values a Stata value label can have


def _code(k):
    """A value-label code from meta.json ("1", "1.0") as a Stata integer, or None if it cannot be one."""
    try:
        f = float(k)
    except ValueError:
        return None
    return int(f) if f.is_integer() and STATA_LONG[0] <= f <= STATA_LONG[1] else None


def to_stata(parquet, force=False):
    """Write a consolidated dataset as a Stata file.

    Writes `<name>.dta` next to a consolidated `<name>.parquet`, with the variable and value labels of its
    `.meta.json` applied. Stata labels whole numbers only, so value labels go on whole-number columns. Text longer
    than 2045 characters is cut. The file is held whole in memory while it is written.

    Args:
        parquet: The consolidated `.parquet` file.
        force: Write it again. By default a `.dta` newer than the parquet is kept.

    Returns:
        The columns whose text was cut (`[]` if none), or `None` when the `.dta` was kept.

    Examples:
        from ggp_client import consolidate

        consolidate.to_stata("data/download/consolidated/ggs-ii_w1.parquet")
    """
    parquet = Path(parquet)
    target = parquet.with_suffix(".dta")
    if not force and target.exists() and target.stat().st_mtime >= parquet.stat().st_mtime:
        return None
    m = json.loads(_meta(parquet).read_text(encoding="utf-8"))
    df = read.read(parquet)
    cut = [c for c, t in df.schema.items() if t == pl.String and (df[c].str.len_chars().max() or 0) > STATA_TEXT]
    df = df.with_columns(pl.col(pl.Null).cast(pl.Int8), pl.col(pl.String).str.slice(0, STATA_TEXT))  # empty: numeric
    whole = {c for c, t in df.schema.items() if t.is_integer()}
    if floats := [c for c, t in df.schema.items() if t.is_float()]:
        flags = df.select(((pl.col(c) % 1 == 0) | pl.col(c).is_null()).all() for c in floats).row(0)
        whole |= {c for c, ok in zip(floats, flags) if ok}
    if whole:  # whole numbers as 4-byte Stata longs, not 8-byte doubles: half the file (Stata's compress does more)
        lo, hi = df.select(pl.col(sorted(whole)).min()).row(0), df.select(pl.col(sorted(whole)).max()).row(0)
        df = df.with_columns(pl.col(c).cast(pl.Int32) for c, a, b in zip(sorted(whole), lo, hi)
                             if a is None or (STATA_LONG[0] <= a and b <= STATA_LONG[1]))
    labels = {c: {code: v for k, v in d.items() if (code := _code(k)) is not None}
              for c, d in m["value_labels"].items() if c in whole}
    part = target.with_name(target.stem + ".part.dta")  # pyreadstat wants the real extension
    try:
        pyreadstat.write_dta(df, part, column_labels=[(m["column_labels"].get(c) or "")[:80] or None for c in df.columns],
                             variable_value_labels={c: d for c, d in labels.items() if d})
        os.replace(part, target)
    finally:
        part.unlink(missing_ok=True)
    return cut


async def to_stata_async(parquets, force=False, concurrency=2):
    """Write several consolidated datasets as Stata files.

    Runs `to_stata()` on each file, `concurrency` at a time in processes. Each file is held whole in memory while it
    is written: keep `concurrency` at 1 for the large waves (two at once can need 20 GB).

    Args:
        parquets: The consolidated `.parquet` files.
        force: Write them again. By default a `.dta` newer than its parquet is kept.
        concurrency: Files at a time.

    Returns:
        A tuple `(done, skipped, failed)`: two numbers, and a list with `(name, error)` for each file that failed.

    Examples:
        from ggp_client import consolidate

        files = sorted(p.consolidated.glob("*.parquet"))
        await consolidate.to_stata_async(files, concurrency=1)
    """
    loop, failed, done = asyncio.get_running_loop(), [], 0

    async def one(p):
        nonlocal done
        try:
            cut = await loop.run_in_executor(ex, to_stata, p, force)
            if cut is not None:
                done += 1
                log.info("to_stata: wrote %s", Path(p).with_suffix(".dta").name)
            if cut:
                log.warning("to_stata: %s: text cut to %d characters in %s", Path(p).name, STATA_TEXT, ", ".join(cut))
        except Exception as e:
            failed.append((Path(p).name, str(e) or type(e).__name__))
            log.error("to_stata failed %s: %s", *failed[-1])

    with read.pool(concurrency) as ex:
        await asyncio.gather(*(one(p) for p in parquets))
    return done, len(parquets) - done - len(failed), failed


def consolidate(rows, root, pre, out, force=False):
    """One group after the other. Returns (done, skipped, [(name, error)])."""
    todo, skipped = _todo(rows, root, pre, out, force)
    failed = []
    for name, files in todo.items():
        try:
            plan(files).sink_parquet(Path(out) / f"{name}.part.parquet")
            _done(Path(out), name, files)
        except Exception as e:  # say, two columns whose types cannot be combined
            (Path(out) / f"{name}.part.parquet").unlink(missing_ok=True)
            failed.append((name, str(e) or type(e).__name__))
            log.error("consolidate failed %s: %s", *failed[-1])
    return len(todo) - len(failed), skipped, failed


async def consolidate_async(rows, root, pre, out, force=False):
    """All groups at once, as one polars run (polars spreads the work over its threads)."""
    todo, skipped = _todo(rows, root, pre, out, force)
    out = Path(out)
    names = list(todo)
    try:
        plans = await asyncio.to_thread(lambda: [plan(todo[n]) for n in names])  # reads every file's schema
        await pl.collect_all_async([p.sink_parquet(out / f"{n}.part.parquet", lazy=True) for p, n in zip(plans, names)])
    except Exception:  # find which group failed: run them one by one
        for n in names:
            (out / f"{n}.part.parquet").unlink(missing_ok=True)
        log.warning("consolidate: running the groups one by one to find the one that fails")
        return await asyncio.to_thread(consolidate, rows, root, pre, out, force)
    for n in names:
        _done(out, n, todo[n])
    return len(names), skipped, []
