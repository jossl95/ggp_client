"""The dataset citations on the GGP website's citation guidelines page: parsing only, no network, no database."""
import re
from html.parser import HTMLParser

PAGE_URL = "/data/citation-guidelines/"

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
