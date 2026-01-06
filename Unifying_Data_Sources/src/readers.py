import io
import csv
from pathlib import Path
from typing import Optional
import pandas as pd
from zipfile import ZipFile
from config import SCHEMA_COLS
from .utils import _sniff_delimiter, _cast_schema

def read_zip_csv_as_df(zip_path: Path, csv_inside: Optional[str] = None, encoding: str = "utf-8") -> pd.DataFrame:
    """Read CSV from ZIP as strings, infer/detect header, then cast strictly to our schema."""
    with ZipFile(zip_path) as z:
        names = [n for n in z.namelist() if n.lower().endswith(".csv")]
        if not names:
            raise FileNotFoundError(f"No CSV found in ZIP: {zip_path}")
        name = next((n for n in names if csv_inside and (n == csv_inside or Path(n).name == Path(csv_inside).name)), None)
        if name is None:
            name = names[0]
        with z.open(name, "r") as f:
            sample = f.read(4096).decode(encoding, errors="replace")
        delim = _sniff_delimiter(sample)
        with z.open(name, "r") as f:
            first = f.readline().decode(encoding, errors="replace").rstrip("\r\n")
        toks = next(csv.reader([first], delimiter=delim))
        header_ok = len(toks) == len(SCHEMA_COLS) and set(map(str.lower, toks)) == set(map(str.lower, SCHEMA_COLS))
        with z.open(name, "r") as f:
            df = pd.read_csv(io.TextIOWrapper(f, encoding=encoding, newline=""),
                             header=0 if header_ok else None, sep=delim, engine="python", dtype=str)
        if header_ok:
            if list(df.columns) != SCHEMA_COLS:
                df = df[[c for c in SCHEMA_COLS]]
        else:
            if df.shape[1] != len(SCHEMA_COLS):
                raise ValueError(f"CSV column count {df.shape[1]} != expected {len(SCHEMA_COLS)}")
            df.columns = SCHEMA_COLS
    return _cast_schema(df)

def read_parquet_as_df(pq_path: Path) -> pd.DataFrame:
    """Read Parquet and strictly cast to our schema (float for price/qty/quoteQty)."""
    df = pd.read_parquet(pq_path)
    if set(df.columns) != set(SCHEMA_COLS):
        raise ValueError(f"Parquet columns differ from schema.\nFound: {list(df.columns)}\nExpected: {SCHEMA_COLS}")
    df = df[SCHEMA_COLS]
    return _cast_schema(df)
