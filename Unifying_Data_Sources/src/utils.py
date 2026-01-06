import csv
import re
import datetime as dt
from pathlib import Path
from typing import Optional
import pandas as pd
from config import SCHEMA_COLS, INT_COLS, FLOAT_COLS, BOOL_COLS, OUT_DIR, EXCHANGE, MARKET, FREQ

def _sniff_delimiter(sample_text: str) -> str:
    try:
        return csv.Sniffer().sniff(sample_text, delimiters=",;\t|").delimiter
    except Exception:
        return ","

def _to_bool(series: pd.Series) -> pd.Series:
    m = {"true": True, "t": True, "1": True, "y": True, "yes": True,
         "false": False, "f": False, "0": False, "n": False, "no": False}
    return series.astype(str).str.strip().str.lower().map(m).fillna(False).astype(bool)

def _cast_schema(df: pd.DataFrame) -> pd.DataFrame:
    """Strictly cast df to our float schema. Raises on numeric conversion errors."""
    df = df.copy()
    df = df[SCHEMA_COLS]  # ensure order
    for c in INT_COLS:
        df[c] = pd.to_numeric(df[c], errors="raise").astype("int64")
    for c in FLOAT_COLS:
        df[c] = pd.to_numeric(df[c], errors="raise").astype("float64")
    for c in BOOL_COLS:
        if df[c].dtype != bool:
            df[c] = _to_bool(df[c])
    return df

def _parse_date_from_name(name: str) -> Optional[str]:
    """Extract YYYY-MM-DD from daily file names."""
    m = re.search(r"(\d{4}-\d{2}-\d{2})", name)
    return m.group(1) if m else None

def _out_name(symbol: str, day: str) -> str:
    return f"{symbol}_trades_{day}.parquet"

def _out_path(symbol: str, day: str) -> Path:
    """Generate the full Hive-partitioned path for user output."""
    # Structure: OUT_DIR / exchange=... / market=... / symbol=... / freq=... / year=... / month=... / file.parquet
    d = _to_date(day)
    if not d: raise ValueError(f"Invalid day string: {day}")
    
    month_name = d.strftime("%B").lower() # january, february...
    
    # Note: trade_aggregator path: base / exchange / market / symbol / freq / year / month / file
    p = (OUT_DIR 
         / f"exchange={EXCHANGE}" 
         / f"market={MARKET}" 
         / f"symbol={symbol}" 
         / f"freq={FREQ}" 
         / f"year={d.year}" 
         / f"month={month_name}"
         / _out_name(symbol, day))
    return p

def _to_date(d: Optional[str]) -> Optional[dt.date]:
    if d is None: return None
    y,m,da = map(int, d.split("-"))
    return dt.date(y,m,da)

def _in_range(day_str: str, date_from: Optional[str], date_to: Optional[str]) -> bool:
    """Inclusive filter for YYYY-MM-DD in [date_from, date_to]."""
    d = _to_date(day_str)
    df = _to_date(date_from)
    dt_ = _to_date(date_to)
    if df and d < df: return False
    if dt_ and d > dt_: return False
    return True
