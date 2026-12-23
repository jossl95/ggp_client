# Changelog

## Unreleased

- `ggp-client cite` and `ggpClient.cite()` read the citations on the GGP citation guidelines page and link them to the
  downloaded datasets by country, wave and version. They are stored in the new `citation` table of the catalogue.
- Citations without a DOI get the one on DataCite. Releases without a citation get a generated one
  (`dataset.generated_citation`), from DataCite and the study description on the dataset's GGP page, with the study's
  creators on Colectica as authors (`authors.csv`).
- `cite` links every dataset to its study on Colectica (`dataset.colectica_url`) and fills `title`, `country_name`,
  `collected_from` and `collected_to`. Sync keeps them while the release is the same.
- The website has a page per function, made from the docstrings, with the same sections as those of the R package.

## 0.5.0

- A successful sync now transactionally mirrors the usable API response. Removed catalogue entries are pruned, while
  failed, empty, or unusable responses leave the existing catalogue unchanged.
- Client database, HTTP, and logging resources are isolated per client and closed by the async context manager.
- HTTP requests derive their `User-Agent` from the installed package version, and package metadata identifies the
  maintainer with the current address.
- Archive extraction now enforces limits of 8 GiB per member and 32 GiB in total across nested archives.
- Same-named datafiles from different archive folders receive deterministic parent-path suffixes. Any remaining
  destination collision fails before files are moved.
- FFS conversion filenames now include the dataset stem, so different releases do not overwrite or reuse each other.
  Existing `converted_data.<ext>` files remain readable as a legacy fallback.
- File discovery no longer treats a versioned dataset as part of an unversioned dataset.
- Documentation and regression tests cover catalogue mirroring, resource isolation, extraction safety, collision
  handling, and release-specific FFS processing.
