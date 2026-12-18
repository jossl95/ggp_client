"""Unpack downloaded archives: keep the datafiles asked for, mirror nested archives as nested folders."""
import collections
import os
import re
import tempfile
import zipfile
from dataclasses import dataclass
from pathlib import Path, PurePosixPath

import py7zr

from . import parse

DATA_EXT = ("dta", "sav", "csv")
NAMED = {".dta", ".sav", ".csv", ".dat", ".sps", ".tbl"}  # named after the dataset; documents keep their names
ARCHIVE_EXT = ("zip", "7z")  # the portal serves both, and some ".7z" files are really zips: content decides
MAX_DEPTH = 5
MAX_MEMBER_BYTES = 8 * 1024 ** 3
MAX_TOTAL_BYTES = 32 * 1024 ** 3


@dataclass
class ExtractionBudget:
    """Shared extraction limits, including members of nested archives."""

    member_limit: int = MAX_MEMBER_BYTES
    total_limit: int = MAX_TOTAL_BYTES
    used: int = 0

    def check_declared(self, name, size):
        if size is None:
            return
        if size > self.member_limit:
            raise ValueError(f"archive member {name!r} exceeds the extraction limit ({size} bytes)")
        if self.used + size > self.total_limit:
            raise ValueError(f"archive extraction exceeds the total limit at {name!r}")

    def consume(self, name, member_size, chunk_size):
        if member_size > self.member_limit:
            raise ValueError(f"archive member {name!r} exceeds the extraction limit while writing")
        if self.used + chunk_size > self.total_limit:
            raise ValueError(f"archive extraction exceeds the total limit at {name!r}")
        self.used += chunk_size


def norm_ext(ext):
    """One extension, a list, or None for all datafile types; any case, with or without a dot."""
    return {str(v).lower().lstrip(".") for v in parse.many(ext) or DATA_EXT}


def wanted(suffix, ext, metadata):
    """Keep the requested datafiles; with metadata also everything that is not a datafile type."""
    return suffix in ext or (metadata and suffix not in DATA_EXT)


def _suffix(name):
    return Path(name).suffix.lstrip(".").lower()


def _fname(name):
    """Datafiles (dta, sav, csv) are saved in lower case, like the folders; documents keep their names."""
    return name.lower() if _suffix(name) in DATA_EXT else name


def drop_case_variants(target):
    """Delete the files next to target that differ from it only in case: the old names of a datafile."""
    if target.parent.is_dir():
        for p in target.parent.iterdir():
            if p.name != target.name and p.name.lower() == target.name.lower():
                p.unlink()


def _parts(name):
    """Archive member path as folder/file parts, or None if it could escape the target folder."""
    p = PurePosixPath(name.replace("\\", "/"))
    if p.is_absolute() or ".." in p.parts or ":" in (p.parts[0] if p.parts else ""):
        return None
    parts = p.parts
    if not parts or "__MACOSX" in parts or parts[-1].startswith("._"):
        return None
    return parts


def is_archive(path):
    return zipfile.is_zipfile(path) or py7zr.is_7zfile(path)


def _members(path, ext, metadata, budget):
    """(parts, open, declared size) for each safe archive member that may be needed."""
    if zipfile.is_zipfile(path):
        with zipfile.ZipFile(path) as zf:
            for info in zf.infolist():
                parts = None if info.is_dir() else _parts(info.filename)
                if parts:
                    yield parts, lambda info=info: zf.open(info), info.file_size
    elif py7zr.is_7zfile(path):
        with py7zr.SevenZipFile(path) as z, tempfile.TemporaryDirectory() as tmp:
            names = {n: _parts(n) for n in z.getnames()}
            # only safe members, and only those we keep or that may hold more (nested archives)
            targets = [n for n, parts in names.items() if parts and (
                _suffix(n) in ARCHIVE_EXT or wanted(_suffix(n), ext, metadata))]
            if targets:
                sizes = {i.filename: getattr(i, "uncompressed", None) for i in z.list()}
                for n in targets:
                    budget.check_declared(n, sizes.get(n))
                known = [sizes[n] for n in targets if sizes.get(n) is not None]
                if budget.used + sum(known) > budget.total_limit:
                    raise ValueError(f"archive extraction exceeds the total limit at {targets[-1]!r}")
                z.extract(tmp, targets=targets)
            for n in targets:
                f = Path(tmp, *names[n])
                if f.is_file():
                    yield names[n], lambda f=f: open(f, "rb"), sizes.get(n)


def _write(src, target, budget=None, name=None, declared=None):
    """Write via a temporary name: an interrupted run never leaves a half file that looks complete."""
    part = target.with_name(target.name + ".part")
    if budget is not None:
        budget.check_declared(name, declared)
    try:
        member_size = 0
        with open(part, "wb") as out:
            while chunk := src.read(1 << 20):
                member_size += len(chunk)
                if budget is not None:
                    budget.consume(name, member_size, len(chunk))
                out.write(chunk)
        os.replace(part, target)
    except BaseException:
        part.unlink(missing_ok=True)
        raise


def unpack(path, dest, ext, metadata, force=False, depth=0, budget=None):
    """Extract the wanted members of the archive at path into dest; a nested archive becomes a folder named after it.

    Folder and datafile names are lowercased, other file names are kept. A file that already exists is left as it is
    unless force, which also removes the same datafile saved under an old, differently cased name. Returns the number of matching files (written or already there).
    """
    budget = budget or ExtractionBudget()
    n = 0
    for parts, opener, declared in _members(path, ext, metadata, budget):
        *dirs, fname = parts
        folder = dest.joinpath(*(d.lower() for d in dirs))
        suffix = _suffix(fname)
        if suffix in ARCHIVE_EXT and depth < MAX_DEPTH:
            with tempfile.TemporaryDirectory() as tmp, opener() as src:
                inner = Path(tmp, "inner")
                _write(src, inner, budget, "/".join(parts), declared)
                if is_archive(inner):
                    n += unpack(inner, folder / Path(fname).stem.lower(), ext, metadata, force, depth + 1, budget)
                    continue
        if wanted(suffix, ext, metadata):
            target = folder / _fname(fname)
            if force or not target.exists():
                folder.mkdir(parents=True, exist_ok=True)
                if force and suffix in DATA_EXT:
                    drop_case_variants(target)
                with opener() as src:
                    _write(src, target, budget, "/".join(parts), declared)
            n += 1
    return n


def unpack_file(path, name, dest, ext, metadata, force=False, budget=None):
    """Unpack a downloaded file: a zip or 7z is extracted, anything else is kept if it matches."""
    if is_archive(path):
        return unpack(path, dest, ext, metadata, force, budget=budget)
    parts = _parts(name)
    fname = _fname(parts[-1]) if parts else "download"
    if not wanted(_suffix(fname), ext, metadata):
        return 0
    if force or not (dest / fname).exists():
        dest.mkdir(parents=True, exist_ok=True)
        if force:
            drop_case_variants(dest / fname)
        with open(path, "rb") as src:
            _write(src, dest / fname)
    return 1


def place(tmp, dest, stem, docs, force=False):
    """Move what was unpacked in tmp: datafiles into dest, named after the dataset (<stem>.dta, or <stem>_<name>.dta
    when there are several of one type), and the other files (documents) into docs, keeping their paths.

    A file that already exists is kept unless force.
    """
    tmp = Path(tmp)
    files = sorted(p for p in tmp.rglob("*") if p.is_file())
    count = collections.Counter(p.suffix.lower() for p in files)
    targets = []
    for p in files:
        s = p.suffix.lower()
        if s in NAMED:
            target = Path(dest) / (f"{stem}{s}" if count[s] == 1 else f"{stem}_{p.stem.lower()}{s}")
        else:
            target = Path(docs) / p.relative_to(tmp)
        targets.append(target)

    keys = [p.as_posix().lower() for p in targets]
    collisions = {key for key, n in collections.Counter(keys).items() if n > 1}
    for i, p in enumerate(files):
        if keys[i] in collisions and p.suffix.lower() in NAMED:
            parent = p.relative_to(tmp).parent.as_posix()
            tag = "root" if parent == "." else re.sub(r"[^a-z0-9]+", "_", parent.lower()).strip("_")
            targets[i] = Path(dest) / f"{stem}_{p.stem.lower()}_{tag}{p.suffix.lower()}"

    keys = [p.as_posix().lower() for p in targets]
    seen = {}
    for p, target, key in zip(files, targets, keys):
        if key in seen:
            first = seen[key].relative_to(tmp)
            second = p.relative_to(tmp)
            raise ValueError(f"archive members {first} and {second} map to the same destination")
        seen[key] = p

    for p, target in zip(files, targets):
        if force or not target.exists():
            target.parent.mkdir(parents=True, exist_ok=True)
            os.replace(p, target)


def unpack_dataset(path, name, dest, stem, ext, metadata, force=False, budget=None):
    """Unpack a download into dest, the country folder: datafiles as <stem>.<ext>, documents in dest/<stem>/.

    Returns the number of matching files; with none, nothing is written.
    """
    dest = Path(dest)
    dest.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=dest.parent, prefix=".unpack-") as tmp:
        n = unpack_file(path, name, Path(tmp), ext, metadata, force=True, budget=budget)
        place(tmp, dest, stem, dest / stem, force)
    return n
