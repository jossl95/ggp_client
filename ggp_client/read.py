"""Read a downloaded datafile into polars or pandas: .parquet, .dta, .sav, .csv, or an FFS .sps (with its .dat).

    df = read("ggsii_wave1_at_v_1_1.dta")          # polars DataFrame
    df = read("ggsii_wave1_at_v_1_1.dta", "pandas")  # pandas DataFrame
    lf = scan("ggsii_wave1_at_v_1_1.parquet")      # polars LazyFrame
    df = await read_async("ggsii_wave1_at_v_1_1.sav")
    dfs = await read_all_async([...], concurrency=4)   # several files at once
    m = meta("ggsii_wave1_at_v_1_1.dta")           # variable and value labels (dta and sav)

Values are the codes; value labels are not applied. In .sav, values SPSS marks as missing are null.
"""
import asyncio
import multiprocessing
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

import narwhals as nw
import polars as pl
import pyreadstat


FORMATS = (".parquet", ".dta", ".sav", ".csv", ".sps")  # also the preference when one file comes in several
LAZY = (".parquet", ".csv")  # polars scans these itself; the others are read whole, then made lazy
LABELLED = (".dta", ".sav")  # the types that carry variable and value labels
OUTPUTS = ("polars", "pandas")  # the frames the readers return


def _dat(sps):
    """The .dat of the same name, or the only .dat next to the .sps."""
    dats = [p for p in sps.parent.iterdir() if p.suffix.lower() == ".dat"]
    same = [p for p in dats if p.stem.lower() == sps.stem.lower()]
    if same or len(dats) == 1:
        return (same or dats)[0]
    raise ValueError(f"no .dat for {sps}")


def _readstat(p, **kw):
    f = pyreadstat.read_dta if p.suffix.lower() == ".dta" else pyreadstat.read_sav
    try:
        return f(p, **kw)
    except (pyreadstat.ReadstatError, UnicodeDecodeError):  # some GGS files mix encodings: read as their .sav twins
        return f(p, encoding="latin1", **kw)


def scan(path):
    """Read a datafile lazily.

    Filter and select only what you need before the data is read, for waves too big for memory. Parquet and csv files
    are scanned lazily; dta, sav and sps files are read first.

    Args:
        path: The file.

    Returns:
        A polars LazyFrame; `.collect()` reads the data.

    Examples:
        import polars as pl
        from ggp_client import read

        lf = read.scan("data/download/consolidated/ggs-ii_w1.parquet")
        lf.filter(pl.col("ggp_country") == "NL").select("dem01").collect()
    """
    p = Path(path)
    s = p.suffix.lower()
    if s == ".parquet":
        return pl.scan_parquet(p, glob=False)  # a folder may be named "[raw data]"
    if s == ".csv":
        return pl.scan_csv(p, glob=False, infer_schema_length=None)  # the whole file: a late text code must not fail the read
    return read(p).lazy()


def _check(output):
    if output not in OUTPUTS:
        raise ValueError(f"output must be one of {', '.join(OUTPUTS)}, not {output!r}")


def _as(df, output):
    """df (polars or pandas) as `output`: narwhals converts, whatever it was read as."""
    _check(output)
    frame = nw.from_native(df)
    return frame.to_pandas() if output == "pandas" else frame.to_polars()


def read(path, output="polars"):
    """Read a datafile.

    Reads one datafile into a data frame: `.parquet`, `.dta`, `.sav`, `.csv`, or an FFS `.sps` (with its `.dat`).

    The values are the codes. To replace them by their labels, use `labels.label()`. In `.sav` files, values that
    SPSS marks as missing are null.

    Args:
        path: The file.
        output: `"polars"` (default) or `"pandas"`.

    Returns:
        A polars or pandas DataFrame.

    Examples:
        from ggp_client import read

        df = read.read("ggsii_wave1_at_v_1_1.dta")
        df = read.read("ggsii_wave1_at_v_1_1.dta", "pandas")
    """
    _check(output)
    p = Path(path)
    s = p.suffix.lower()
    if s in LAZY:
        return _as(scan(p).collect(), output)
    if s in LABELLED:
        return _readstat(p, output_format=output)[0]  # pyreadstat makes either frame itself
    if s == ".sps":
        from .processing import read_ffs  # here, not at the top: processing imports this module
        return _as(read_ffs(p, _dat(p))[0], output)
    raise ValueError(f"{p.name}: cannot read {s or 'files without a type'}; choose from {', '.join(FORMATS)}")


def pool(workers):
    """Processes for dta, sav and sps: pyreadstat holds the GIL, so threads would read them one at a time.

    spawn, not fork: a forked polars can deadlock. A script using this needs `if __name__ == "__main__":`.
    """
    return ProcessPoolExecutor(workers, mp_context=multiprocessing.get_context("spawn"))


async def read_all_async(paths, concurrency=4, output="polars"):
    """Read several datafiles at once.

    Parquet and csv files are read on polars' async engine, the others in worker processes. Those import your script
    again, so a script needs `if __name__ == "__main__":`.

    Args:
        paths: The files.
        concurrency: Worker processes at a time.
        output: `"polars"` (default) or `"pandas"`.

    Returns:
        A list of polars or pandas DataFrames, in the order of `paths`.

    Examples:
        from ggp_client import read

        dfs = await read.read_all_async(["a.dta", "b.dta"], concurrency=2)
    """
    loop = asyncio.get_running_loop()
    with pool(concurrency) as ex:  # processes start only when a dta/sav/sps comes along
        return await asyncio.gather(*(_as_async(scan(p).collect_async(), output) if Path(p).suffix.lower() in LAZY
                                      else loop.run_in_executor(ex, read, p, output) for p in paths))


async def _as_async(awaitable, output):
    return _as(await awaitable, output)


async def read_async(path, output="polars"):
    """Read a datafile without blocking.

    `read()` in a thread: for one file a worker process costs more to start than it saves (use `read_all_async()` for
    several). Other tasks may pause while a dta or sav file is read, because pyreadstat holds the GIL.

    Args:
        path: The file.
        output: `"polars"` (default) or `"pandas"`.

    Returns:
        A polars or pandas DataFrame.

    Examples:
        from ggp_client import read

        df = await read.read_async("ggsii_wave1_at_v_1_1.sav")
    """
    if Path(path).suffix.lower() in LAZY:
        return await _as_async(scan(path).collect_async(), output)
    return await asyncio.to_thread(read, path, output)


def meta(path):
    """The labels of a dta or sav file as a JSON-ready dict (None for other types).

    column_labels {variable: label}, value_labels {variable: {code: label}}, missing_ranges (sav: user-defined
    missing values), original_types (Stata/SPSS formats) and file_label.
    """
    p = Path(path)
    if p.suffix.lower() not in LABELLED:
        return None
    m = _readstat(p, metadataonly=True)[1]
    code = lambda k: str(int(k)) if isinstance(k, float) and k.is_integer() else str(k)  # JSON keys are text: 1.0 -> "1"
    return dict(file_label=m.file_label, column_labels=m.column_names_to_labels,
                value_labels={c: {code(k): v for k, v in d.items()} for c, d in m.variable_value_labels.items()},
                missing_ranges=m.missing_ranges, original_types=m.original_variable_types)
