# ggp-client

Download data from the [GGP data API](https://www.ggp-i.org/api/v1/docs) (Generations and Gender Programme): GGS
rounds 1 and 2, FFS and the teaching datasets. It indexes the catalogue, downloads, verifies and unpacks the files,
converts them to parquet with their labels, and stacks the countries of each round and wave into one dataset.

Documentation: **https://jossl95.github.io/ggp_client/** (source in [`docs/`](docs/), built with Quarto:
`pip install -e ".[docs]"`, `python docs/_reference.py`, `quarto render docs`).
Release notes: [`CHANGELOG.md`](CHANGELOG.md).

This is the Python version. The R package [ggpclientR](https://github.com/jossl95/ggpclientR)
([docs](https://jossl95.github.io/ggpclientR/)) does the same steps, with the same folders and the same files, without
Python.

## Getting started

```bash
pip install "git+https://github.com/jossl95/ggp_client"
ggp-client sync                                  # index the API's catalogue into data/catalogue.sqlite
ggp-client list --project ggs --round 2          # what is there: one row per file (the same filters work everywhere)
```

Downloading needs your personal API key: create one on the portal under your account
([API keys](https://www.ggp-i.org/form/account/api-keys/)) and put it in the `GGP_API_KEY` environment variable,
for example in `~/.zshrc` or `~/.bashrc`:

```bash
export GGP_API_KEY="..."   # your key; keep it private, never commit it
```

or in a `.env` file (`GGP_API_KEY=...`) in the folder you run ggp-client from; keep `.env` out of git.

`sync` works without a key and lists the public catalogue. `sync` lists every file; only those your key may download (the API's `can_download`: you have an approved data
agreement for it) are in the rows that `download` works on. The others are named in a warning when `download` chooses them.
Each successful sync makes the catalogue a current mirror of the API; entries no longer returned are removed, while
files already downloaded stay on disk.
Every file is downloaded through its checksum-pinned
link (`/api/v1/files/<id>/download?sha256=...`) and checked against that SHA-256, so a file that changed on the
server fails instead of silently replacing your data. The key is never stored or logged.

## Use case: GGS-II in Stata format, consolidated to parquet

```bash
ggp-client download    --project ggs --round 2 --ext dta   # every GGS-II country, .dta only
ggp-client preprocess  --project ggs --round 2             # each file to parquet + meta.json
ggp-client consolidate --project ggs --round 2             # one parquet per wave, all countries stacked
```

The same from Python:

```python
import asyncio
from ggp_client import ggpClient

async def main():
    async with ggpClient() as p:                       # syncs the catalogue
        await p.download(project="ggs", round=2, ext="dta")
        await p.preprocess()                           # the files download chose
        await p.consolidate()

if __name__ == "__main__":  # needed: preprocessing runs in worker processes
    asyncio.run(main())
```

Result, in `data/`:

```
download/raw/ggs-ii/w1/at/ggs2_w1_at_v1.1.dta                as downloaded, named after the dataset
download/processed/ggs-ii/w1/at/ggs2_w1_at_v1.1.parquet      one file as parquet
download/processed/ggs-ii/w1/at/ggs2_w1_at_v1.1.meta.json    its labels
download/consolidated/ggs-ii_w1.parquet                      all countries of wave 1
download/consolidated/ggs-ii_w1.meta.json                    their harmonized labels
```

GGS-II wave 1 is 185,660 rows of 20 countries and 4,001 variables. The columns `ggp_country`, `ggp_round`,
`ggp_wave`, `ggp_version` and `ggp_file` say where each row came from. Country-specific variables (named after the
GGP country number, such as `aut01a_2101` for Austria) are left out of the consolidated file, but kept in the
per-country files. `python download_ggs.py` does all of this for both GGS rounds and also writes each consolidated
dataset as a labelled Stata file (`ggs-ii_w1.dta`).

## Labels (meta.json)

The parquet files hold the codes, with lower-case variable names (the raw downloads keep the portal's). Their
labels, as pyreadstat reads them from the `.dta` and `.sav` files, are in the `.meta.json` next to them;
`ggp_client.labels` puts them back on the data:

```python
from ggp_client import labels, read

path = "data/download/consolidated/ggs-ii_w1.parquet"
meta = labels.meta(path)                    # the meta.json next to it
df = labels.label(read.read(path), meta)    # codes replaced by their labels (categorical columns)
labels.variable_labels(df, meta)            # {"dem01": "Gender", ...}
meta["value_labels"]["dem01"]               # {'1': 'Male', '2': 'Female', '3': 'Other', ...}
```

Codes are JSON text (`"1"`); use `int(code)` to hand them back to pyreadstat (`variable_value_labels`).

The consolidated labels are harmonized over the countries, each country voting once:

- every variable has one label: the one most countries use;
- every value has exactly one label: the one more than half of the countries use (ISO 203 is "Czechia", not
  "Czech Republic"); if there is no majority, all labels joined into one, most used first (`region` 1:
  "East Austria / East Midlands / Pannonian Croatia / ..."). Several values may share a label;
- codes are never changed;
- `original_labels` lists, for every value countries label differently, each wording and the files that use it.

## Citations

The GGP asks you to cite every dataset you use, by country, wave and version. `ggp-client cite` (or
`await p.cite()`) reads the citations on the
[citation guidelines page](https://www.ggp-i.org/data/citation-guidelines/) and shows the one of each dataset you
downloaded; it takes the usual filters. They are kept in the catalogue, so every row has its `r["citation"]`. The page
lists GGS-II only, and not every release. The page also has the acknowledgement and funding texts to add to a
publication.

- A citation without a DOI gets the one registered on [DataCite](https://datacite.org), if there is one.
- A release that is not on the page gets a citation in the same format, made from DataCite and the study description on
  the dataset's own GGP page. It is marked as generated and is in `r["generated_citation"]` too. The authors are the
  creators of the study on Colectica, as of December 2026 (`authors.csv`). Studies without creators there (FFS, the pilots
  and a few others) have the programme as author, and the year is "n.d." if it is not known. Check it before you publish.
- `r["colectica_url"]` is the study on the [Colectica portal](https://ggp.colectica.org), for every dataset, downloaded
  or not. The GGP links no study for FFS, the pilots and a few others.

The first run reads the page of every dataset and takes a minute; later runs read those of new releases only (`--force`:
all).

## Reading data: polars or pandas, async

- `read("file.dta")` (also `.sav`, `.csv`, `.parquet` and an FFS `.sps` with its `.dat`) returns a polars DataFrame
  with the codes; `read(path, "pandas")` gives pandas. `meta(path)` gives the variable and value labels of a `.dta` or
  `.sav`. In `.sav`, values SPSS marks as missing are null.
- `scan("file.parquet")` opens a big file as a polars LazyFrame, without reading it.
- `await read_async(path)` and `await read_all_async(paths, concurrency=4)` read in worker processes, several files at
  once.

```python
from ggp_client.read import read, scan, meta

df = read("data/download/consolidated/ggs-ii_w1.parquet")
```

## Other data

- **FFS** comes as fixed-width `.dat` with SPSS syntax (`.sps`) and frequency tables (`.tbl`), kept in
  `download/raw/ffs/<cc>/`. The download also converts it, with labels, to
  `download/processed/ffs/<cc>/converted_data_<dataset-stem>.dta` (`--ext sav` for `.sav`). Versioned releases use
  distinct converted files. In SPSS you can run the `.sps` itself. One dataset by hand:
  `ggp-client convert AUSTRIA.SPS --ext dta`.
- **Versions**: the newest release of a dataset is the dataset itself (`ggs2-at-wave1`); older releases are
  listed as `ggs2-at-wave1-v1-0` and selected with `--all-versions`. `catalogue.sqlite` keeps each file's download
  link and `sha256`: save them with your analysis to document exactly which bytes you used.
- **Filters** (`--project`, `--round`, `--wave`, `--country`, `--ids`, `--all-versions`) work for `list`,
  `download`, `preprocess`, `consolidate` and `cite`. Run `list` first as a dry run.

## Good to know

- Nothing is downloaded or written twice: existing files are kept. `--force` redoes everything, and replaces
  datafiles saved earlier under an uppercase name (`download --force`, then `preprocess --force`). A consolidated file
  is rebuilt by itself when its countries or input files change.
- Every step is logged to `data/ggp_client.log`. The API key never is.
- The API allows 60 downloads a minute; a download that hits the limit waits and is tried again.
- Archive extraction is limited to 8 GiB per member and 32 GiB in total across nested archives. Advanced users can
  pass a custom `ExtractionBudget` to the low-level extraction functions for a known larger archive.
- A catalogue made by version 0.2 (from the portal's web pages) works on: run `sync` once to add the checksums.
  `data/.session.json` from the old e-mailed login is no longer used and can be deleted.
- Three GGS-I files (Australia waves 1 and 2, Norway wave 1) gave "404 Not Found" on the old portal itself.
- GGS-II Belarus wave 1 comes in English and Russian: it is in the consolidated file twice. Filter on `ggp_file`.
- Labelled Stata files are large (GGS-II wave 1: 3.3 GB, against 36 MB as parquet); `compress` in Stata helps.
  Text longer than 2,045 characters is cut in them.
- Some GGS files have broken text encoding in their labels; they are read as latin1, as their `.sav` versions are.

Run the tests with `pip install -e .[test] && pytest`.
