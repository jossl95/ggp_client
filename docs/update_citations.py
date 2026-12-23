"""Make docs/_citations.md, the lists on the citations page: python docs/update_citations.py

Reads the public catalogue and the citations again, which takes a minute. The R package's docs hold a copy of the file.
"""
import asyncio
import tempfile
from datetime import date
from pathlib import Path

from ggp_client import db, ggpClient


def item(r):
    wave = r["title"].partition(" – ")[2].removesuffix(f" v{r['version']}")
    label = [r["country_name"], wave, f"v{r['version']}"]
    if r["series"] == "FFS":  # one release per country, without a version
        label = label[:1]
    elif r["series"] == "TEACHING":  # its "country" is the project
        label = label[1:]
    text, _, url = r["citation"].rpartition(" https://")
    citation = f"{text} <https://{url}>" if text else r["citation"]
    study = f" [[Colectica]({r['colectica_url']})]" if r["colectica_url"] else ""
    return f"- **{', '.join(label)}**{' (generated)' if r['generated_citation'] else ''}: {citation}{study}"


async def main():
    with tempfile.TemporaryDirectory() as d:
        async with ggpClient(d) as p:
            await p.cite()  # links every dataset, downloaded or not
            rows = {r["slug"]: r for r in db.select(p.con, all_versions=True)}.values()  # one per release, not per file
    if missing := [r["slug"] for r in rows if not r["citation"] or not r["title"]]:
        raise SystemExit(f"not written, these pages could not be read: {', '.join(missing)}")
    rows = sorted(rows, key=lambda r: (r["country_name"], r["wave"], [int(x) for x in (r["version"] or "0").split(".")]))
    generated = sum(bool(r["generated_citation"]) for r in rows)
    lines = [f"{len(rows)} releases on {date.today():%-d %B %Y}: {len(rows) - generated} with the GGP's own citation, "
             f"{generated} with a generated one.", "", "::: {.panel-tabset}"]
    for series in ("GGS-II", "GGS-I", "FFS"):
        lines += ["", f"### {series}", "", *(item(r) for r in rows if r["series"] == series)]
    lines += ["", ":::", "", "The teaching datasets:", "", *(item(r) for r in rows if r["series"] == "TEACHING")]
    if (n := sum(line.startswith("- ") for line in lines)) != len(rows):
        raise SystemExit(f"not written, {len(rows) - n} releases are in none of the lists")
    Path(__file__).with_name("_citations.md").write_text("\n".join(lines) + "\n", encoding="utf-8")


if __name__ == "__main__":
    asyncio.run(main())
