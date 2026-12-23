"""Citations: those on the GGP website's citation guidelines page, the DOIs on DataCite, the study description on a
dataset's own page (GGP takes it from Colectica), and a citation made of these. No network, no database."""
import csv
import re
from datetime import datetime
from html import unescape
from html.parser import HTMLParser
from pathlib import Path

PAGE_URL = "/data/citation-guidelines/"
# shortcut: one page of at most 1000 DOIs (52 in December 2026), follow links.next when there are more
DATACITE_URL = "https://api.datacite.org/dois?prefix=10.71560&page%5Bsize%5D=1000"
RELEASE_DOI = re.compile(r"10\.71560/ggs(\d)\.([a-z]{2})\.(w\d+)\.v(\d+(?:\.\d+)*)")

# the page's country headings: the only place that names the country of a citation without a DOI
COUNTRIES = {
    "Argentina": "AR", "Austria": "AT", "Belarus": "BY", "Croatia": "HR", "Czech Republic": "CZ", "Czechia": "CZ",
    "Denmark": "DK", "Estonia": "EE", "Finland": "FI", "France": "FR", "Germany": "DE", "Hong Kong": "HK",
    "Iceland": "IS", "Kazakhstan": "KZ", "Latvia": "LV", "Moldova": "MD", "Netherlands": "NL", "Norway": "NO",
    "Poland": "PL", "Sweden": "SE", "Taiwan": "TW", "Taïwan": "TW", "United Kingdom": "GB", "Uruguay": "UY",
}
ROUNDS = {"I": 1, "II": 2}
RELEASE = re.compile(r"Round (I+), Wave (\d+)\b.*\(Version (\d+(?:\.\d+)*)\)")
DOI_COUNTRY = re.compile(r"/ggs\d\.([a-z]{2})\.")


class _Page(HTMLParser):
    """Collects (country heading, citation): the citations are the data-cite-text of the page's copy buttons."""

    def __init__(self):
        super().__init__()
        self.heading, self.in_heading, self.quotes = "", False, []

    def handle_starttag(self, tag, attrs):
        if tag == "h3":
            self.heading, self.in_heading = "", True
        if text := dict(attrs).get("data-cite-text"):
            self.quotes.append((" ".join(self.heading.split()), " ".join(text.split())))

    def handle_endtag(self, tag):
        if tag == "h3":
            self.in_heading = False

    def handle_data(self, data):
        if self.in_heading:
            self.heading += data


def parse_page(html):
    """The page's citations and those left out: ({(round, wave, country, version): citation}, {citation: reason}).

    The key has the catalogue's values, e.g. (2, "w1", "AT", "1.1").
    """
    page = _Page()
    page.feed(html)
    found, skipped = {}, {}
    for heading, text in page.quotes:
        m, doi = RELEASE.search(text), DOI_COUNTRY.search(text)
        country = COUNTRIES.get(heading.split(" (")[0]) or (doi and doi[1].upper())  # "Argentina (Buenos Aires)"
        if not m or m[1] not in ROUNDS:
            skipped[text] = "no round, wave and version in it"
        elif not country:
            skipped[text] = f"unknown country {heading!r}"
        else:
            found[ROUNDS[m[1]], "w" + m[2], country, m[3]] = text
    return found, skipped


def parse_datacite(answer):
    """The releases with a DOI: {(round, wave, country, version): dict(doi, authors, year)}, keys as in parse_page."""
    out = {}
    for d in answer["data"]:
        a = d["attributes"]
        if m := RELEASE_DOI.fullmatch(a["doi"].lower()):
            out[int(m[1]), m[3], m[2].upper(), m[4]] = dict(
                doi="https://doi.org/" + a["doi"], authors="; ".join(c["name"] for c in a["creators"]),
                year=a["publicationYear"])
    return out


def add_dois(found, datacite):
    """The page's citations, with the DOI of DataCite at the end of those that have none."""
    return {k: f"{text} {datacite[k]['doi']}" if k in datacite and "doi.org/" not in text else text
            for k, text in found.items()}


def _text(html):
    return " ".join(unescape(re.sub(r"<[^>]*>", " ", html)).split())


def _date(s):
    m = re.search(r"[A-Z][a-z]+ \d{1,2}, \d{4}$", s)  # Monday, October 31, 2022
    return datetime.strptime(m[0], "%B %d, %Y").date().isoformat() if m else None


def parse_dataset(html):
    """The study description on a dataset's page, by the catalogue's columns: title, country_name, colectica_url and
    the dates of the data collection. None if it is not a dataset page.

    The dates are left out when the study covers several waves ("Wave 1 & Wave 2"): they are not this wave's."""
    h1 = re.search(r"<h1\b.*?</h1>", html, re.S)
    title = _text(h1[0]) if h1 else ""
    country, dash, _ = title.partition(" – ")
    if not dash:
        return None
    link = re.search(r'href="(https://ggp\.colectica\.org/item/[^"]+)"[^>]*>\s*Explore Dataset', html, re.I)
    fields = {_text(k): _text(v) for k, v in re.findall(r"<dt\b[^>]*>(.*?)</dt>\s*<dd\b[^>]*>(.*?)</dd>", html, re.S)}
    start, _, end = ("" if "&" in fields.get("Title", "") else fields.get("Data Collection Date", "")).partition(" - ")
    return dict(title=title, country_name=country, colectica_url=unescape(link[1]) if link else None,
                collected_from=_date(start), collected_to=_date(end))


def study_authors():
    """The creators of the studies on Colectica, for the releases without a citation: {release: dict(authors, year)}.

    Colectica needs a login, so they are in authors.csv (the R package has the same file). Its date is that of the first
    release: later ones have no year."""
    # shortcut: read by hand on 23 December 2026, add a row when a new release has no citation
    with open(Path(__file__).with_name("authors.csv"), encoding="utf-8", newline="") as f:
        return {(int(r["round"]), r["wave"], r["country"], r["version"]): r for r in csv.DictReader(f)}


def generate(r, known):
    """A citation of catalogue row r in the format of the page's, or None if its dataset page has not been read.

    Authors, year and DOI are those in known, by release (parse_datacite, study_authors). They are never guessed: without
    authors the programme is the author, without a year there is no date (n.d.), and without a DOI the link is the
    dataset's page, where the DOIs lead as well."""
    if not r["title"]:
        return None
    d = known.get((r["round"], r["wave"], r["country"], r["version"]), {})
    name = re.sub(r"\s+v[\d.]+$", "", r["title"]).partition(" – ")[2]  # "Wave 1", "Pilot", "The Family and Fertility Survey"
    if r["project"] == "GGS":
        years = "–".join(sorted({x[:4] for x in (r["collected_from"], r["collected_to"]) if x}))
        name = (f"{r['country_name']} Harmonized Generations and Gender Survey - Round {'I' * r['round']}, {name}"
                + (f" ({years})" if years else ""))
    else:
        name = f"{r['country_name']} - {name}"
    slug = r["slug"]
    if r["version"]:
        name += f" (Version {r['version']})"
        if r["is_latest"]:  # the page of this release: the one without a version moves on to the next
            slug += "-v" + r["version"].replace(".", "-")
    authors = (d.get("authors") or "Generations and Gender Programme").removesuffix(".")  # "Katus, K." has its full stop
    return (f"{authors}. ({d.get('year') or 'n.d.'}). {name} [Data set]. "
            f"GGP Data Archive. {d.get('doi') or f'https://www.ggp-i.org/dataset/{slug}/'}")
