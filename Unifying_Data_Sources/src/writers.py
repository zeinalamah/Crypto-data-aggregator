from pathlib import Path
import numpy as np
import pandas as pd
from config import DRY_RUN, PARQUET_COMPRESSION, PARQUET_LEVEL, FLOAT_COLS

def write_parquet(df: pd.DataFrame, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    if DRY_RUN:
        return
    try:
        df.to_parquet(path, index=False, engine="pyarrow",
                      compression=PARQUET_COMPRESSION, compression_level=int(PARQUET_LEVEL))
    except TypeError:
        df.to_parquet(path, index=False, engine="pyarrow", compression=PARQUET_COMPRESSION)

def equal_as_floats(df_a: pd.DataFrame, df_b: pd.DataFrame, atol: float = 1e-12) -> bool:
    if set(df_a.columns) != set(df_b.columns):
        return False
    df_b = df_b[df_a.columns]
    if len(df_a) != len(df_b):
        return False
    for c in df_a.columns:
        a, b = df_a[c].values, df_b[c].values
        if c in FLOAT_COLS:
            if not np.all(np.isclose(a.astype(float), b.astype(float), atol=atol, rtol=0.0, equal_nan=True)):
                return False
        else:
            eq = (a == b) | (pd.isna(a) & pd.isna(b))
            if not np.all(eq):
                return False
    return True
