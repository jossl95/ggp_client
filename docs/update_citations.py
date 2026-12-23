"""Make docs/_citations.md, the table on the citations page: python docs/update_citations.py

Reads the public catalogue and the citations again, which takes a minute. The R package's docs hold a copy of the file.
"""
import asyncio
import tempfile
from datetime import date
from pathlib import Path

from ggp_client import db, ggpClient


async def main():
    with tempfile.TemporaryDirectory() as d:
        async with ggpClient(d) as p:
            await p.cite()  # links every dataset, downloaded or not
            rows = {r["slug"]: r for r in db.select(p.con, all_versions=True)}.values()  # one per release, not per file
    if missing := [r["slug"] for r in rows if not r["citation"] or not r["title"]]:
        raise SystemExit(f"not written, these pages could not be read: {', '.join(missing)}")
    order = {"GGS-II": 0, "GGS-I": 1, "FFS": 2}
    rows = sorted(rows, key=lambda r: (order.get(r["series"], 3), r["country_name"], r["wave"],
                                       [int(x) for x in (r["version"] or "0").split(".")]))
    generated = sum(bool(r["generated_citation"]) for r in rows)
    lines = [f"{len(rows)} releases on {date.today():%-d %B %Y}: {len(rows) - generated} with the GGP's own citation, "
             f"{generated} with a generated one.", "",
             "| Data | Country | Wave | Version | Citation | By | Study |", "|---|----|----|---|------------------------|----|---|"]
    for r in rows:
        wave = r["title"].partition(" – ")[2].removesuffix(f" v{r['version']}")
        text, _, url = r["citation"].rpartition(" https://")
        citation = f"{text} <https://{url}>" if text else r["citation"]
        study = f"[study]({r['colectica_url']})" if r["colectica_url"] else ""
        by = "generated" if r["generated_citation"] else "GGP"
        lines.append(f"| {r['series'].capitalize() if r['series'] == 'TEACHING' else r['series']} | {'' if r['series'] == 'TEACHING' else r['country_name']} | {wave} "
                     f"| {r['version'] or ''} | {citation} | {by} | {study} |")
    Path(__file__).with_name("_citations.md").write_text("\n".join(lines) + "\n", encoding="utf-8")


if __name__ == "__main__":
    asyncio.run(main())
