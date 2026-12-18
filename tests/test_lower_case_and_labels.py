"""Lower-case variable names after download."""
import json

import pandas as pd
import polars as pl
import pyreadstat

from ggp_client import processing

ROW = dict(project="GGS", round=2, series="GGS-II", wave="w1", country="AT", version="1", local_path="at")


def test_preprocess_writes_lower_case_names(tmp_path):
    root, out = tmp_path / "raw", tmp_path / "processed"
    (root / "at").mkdir(parents=True)
    pyreadstat.write_dta(pd.DataFrame({"DEM01": [1.0, 2.0], "Age": [30.0, 40.0]}), root / "at" / "AT.dta",
                         column_labels=["Gender", "Age"], variable_value_labels={"DEM01": {1: "Male", 2: "Female"}})
    assert processing.preprocess([ROW], root, out) == (1, 0, [])
    df = pl.read_parquet(out / "at" / "AT.parquet")
    assert df.columns[:2] == ["dem01", "age"] and df["dem01"].to_list() == [1, 2]
    m = json.loads((out / "at" / "AT.meta.json").read_text())
    assert m["column_labels"] == {"dem01": "Gender", "age": "Age"}
    assert m["value_labels"] == {"dem01": {"1": "Male", "2": "Female"}} and set(m["original_types"]) == {"dem01", "age"}
    assert processing.preprocess([ROW], root, out) == (0, 1, [])  # lower case already: kept
    df.rename({"dem01": "DEM01"}).write_parquet(out / "at" / "AT.parquet")  # as an older version wrote it
    assert processing.preprocess([ROW], root, out) == (1, 0, [])  # upper-case names: made again
    assert pl.read_parquet(out / "at" / "AT.parquet").columns[0] == "dem01"


META = {"column_labels": {"edu": "Education", "sex": "Sex", "id": None},
        "value_labels": {"edu": {"1": "Elementary school", "2": "Elementary school", "3": "University", "a": "Refused"},
                         "sex": {"M": "Male", "F": "Female"}}}
