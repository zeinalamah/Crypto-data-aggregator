# ===========================
# Binance trades batch normalizer (ZIP-CSV + Parquet -> Parquet float schema)
# with inclusive date range filtering
# ===========================
from __future__ import annotations

import io, csv, re, os, datetime as dt
from pathlib import Path
from typing import Optional, Dict, List, Tuple
import numpy as np
import pandas as pd
from zipfile import ZipFile

# ---------- CONFIG ----------
VISION_ROOT   = Path(r"D:\data_binance_vision\Data\exchange=binance\market=spot")      # ZIP-CSV tree
PARQUET_ROOT  = Path(r"D:\Binance_Data_Project\Data\Raw\exchange=binance")             # Existing Parquet tree
OUT_DIR       = Path(r"D:\data_binance_vision\Converted_Data_parquet")                 # Normalized Parquet outputs
SYMBOLS       = ["ETHUSDT"]   # e.g. ["ETHUSDT","BTCUSDT"]; set [] to auto-detect

# Parquet write params
PARQUET_COMPRESSION = "zstd"
PARQUET_LEVEL       = 6

# Target schema (order matters)
SCHEMA_COLS = ["id","price","qty","quoteQty","time","isBuyerMaker","isBestMatch"]
FLOAT_COLS  = {"price","qty","quoteQty"}
INT_COLS    = {"id","time"}
BOOL_COLS   = {"isBuyerMaker","isBestMatch"}

# Behavior toggles
VERIFY_WHEN_BOTH = True   # If both CSV+Parquet exist for a day, verify equality after casting
DRY_RUN          = False  # If True, do everything except writing files

# Date range (inclusive). Use "YYYY-MM-DD" or None.
DATE_FROM = None           # e.g. "2023-06-01"
DATE_TO   = None           # e.g. "2023-06-30"


# ---------- Utilities ----------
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

def _find_symbols() -> List[str]:
    found = set()
    for p in VISION_ROOT.rglob("symbol=*"):
        found.add(p.name.split("=",1)[1])
    for p in PARQUET_ROOT.rglob("symbol=*"):
        found.add(p.name.split("=",1)[1])
    return sorted(found)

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


# ---------- Readers ----------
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


# ---------- Scanners ----------
def scan_zip_csvs(symbol: str) -> Dict[str, Path]:
    """Return {YYYY-MM-DD: zip_path} under the Vision tree for given symbol."""
    base = VISION_ROOT / f"symbol={symbol}" / "freq=trade_tick"
    results: Dict[str, Path] = {}
    if not base.exists():
        return results
    for p in base.rglob("*.zip"):
        day = _parse_date_from_name(p.name)
        if day:
            results[day] = p
    return results

def scan_parquets(symbol: str) -> Dict[str, Path]:
    """Return {YYYY-MM-DD: pq_path} under the Parquet tree for given symbol."""
    base = PARQUET_ROOT / f"symbol={symbol}" / "freq=trade_tick"
    results: Dict[str, Path] = {}
    if not base.exists():
        return results
    for p in base.rglob("*.parquet"):
        day = _parse_date_from_name(p.name)
        if day:
            results[day] = p
    return results


# ---------- Writer & verifier ----------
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


# ---------- Orchestrator (with date range) ----------
def normalize_symbol(symbol: str, *, date_from: Optional[str], date_to: Optional[str]) -> Dict[str, object]:
    """
    Convert everything available for a single symbol within [date_from, date_to] (inclusive).
    Priority per day:
      1) If output exists -> skip
      2) Else if Parquet exists -> read/cast/write
      3) Else if ZIP-CSV exists -> read/cast/write
      4) Else -> mark missing
    If both Parquet and CSV exist and VERIFY_WHEN_BOTH=True, verify they match after casting.
    """
    zips  = scan_zip_csvs(symbol)
    pqs   = scan_parquets(symbol)
    all_days = sorted(set(zips.keys()) | set(pqs.keys()))
    days = [d for d in all_days if _in_range(d, date_from, date_to)]

    stats = {
        "symbol": symbol,
        "date_from": date_from, "date_to": date_to,
        "days_total": len(days),
        "written": 0,
        "skipped_existing": 0,
        "verified_pairs": 0,
        "from_parquet": 0,
        "from_csv": 0,
        "missing": [],
        "errors": []
    }

    for day in days:
        out_path = OUT_DIR / _out_name(symbol, day)
        if out_path.exists():
            stats["skipped_existing"] += 1
            continue

        df_src = None
        src_type = None

        pq_path = pqs.get(day)
        zip_path = zips.get(day)

        try:
            if pq_path is not None:
                df_src = read_parquet_as_df(pq_path)
                src_type = "parquet"
                stats["from_parquet"] += 1

                if VERIFY_WHEN_BOTH and zip_path is not None:
                    df_csv = read_zip_csv_as_df(zip_path)
                    if not equal_as_floats(df_src, df_csv):
                        raise ValueError(f"Verification failed: parquet vs csv differ for {symbol} {day}")

            elif zip_path is not None:
                df_src = read_zip_csv_as_df(zip_path)
                src_type = "csv"
                stats["from_csv"] += 1

            else:
                stats["missing"].append(day)
                continue

            write_parquet(df_src, out_path)
            stats["written"] += 1
            if pq_path is not None and zip_path is not None and VERIFY_WHEN_BOTH:
                stats["verified_pairs"] += 1

        except Exception as e:
            stats["errors"].append({"day": day, "error": str(e), "src": src_type})

    return stats

def normalize_all(*, symbols: Optional[List[str]] = None,
                  date_from: Optional[str] = DATE_FROM,
                  date_to: Optional[str] = DATE_TO) -> Dict[str, object]:
    """
    Run normalization for many symbols over an inclusive date range [date_from, date_to].
    Pass None for either bound to make it open-ended.
    """
    if not symbols:
        symbols = SYMBOLS if SYMBOLS else _find_symbols()
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    overall = {"symbols": symbols, "date_from": date_from, "date_to": date_to, "results": [],
               "totals": {"written":0,"skipped_existing":0,"from_parquet":0,"from_csv":0,"missing":0,"errors":0}}
    for sym in symbols:
        print(f"=== {sym} | range: {date_from or '-inf'} → {date_to or '+inf'} ===")
        res = normalize_symbol(sym, date_from=date_from, date_to=date_to)
        overall["results"].append(res)
        overall["totals"]["written"] += res["written"]
        overall["totals"]["skipped_existing"] += res["skipped_existing"]
        overall["totals"]["from_parquet"] += res["from_parquet"]
        overall["totals"]["from_csv"] += res["from_csv"]
        overall["totals"]["missing"] += len(res["missing"])
        overall["totals"]["errors"] += len(res["errors"])
        print(f"  days={res['days_total']}, written={res['written']}, skipped={res['skipped_existing']}, "
              f"from_pq={res['from_parquet']}, from_csv={res['from_csv']}, missing={len(res['missing'])}, errors={len(res['errors'])}")
    return overall
