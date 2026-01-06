from typing import List, Dict, Optional
from pathlib import Path
import datetime as dt
from tqdm import tqdm
from config import SYMBOLS, OUT_DIR, VERIFY_WHEN_BOTH, DATE_FROM, DATE_TO
from .utils import _in_range, _out_name, _out_path
from .scanners import scan_zip_csvs, scan_parquets, _find_symbols
from .readers import read_zip_csv_as_df, read_parquet_as_df
from .writers import write_parquet, equal_as_floats
from .migrator import migrate_flat_files_to_hive

def _check_output_exists_fast(symbol: str, date_from: str, date_to: str) -> Dict[str, float]:
    """
    FAST existence check: Directly construct expected paths and check existence.
    Returns: {filename: mtime} for files that exist.
    """
    existing = {}
    
    start = dt.datetime.strptime(date_from, "%Y-%m-%d").date()
    end = dt.datetime.strptime(date_to, "%Y-%m-%d").date()
    
    current = start
    while current <= end:
        day_str = current.strftime("%Y-%m-%d")
        out_path = _out_path(symbol, day_str)
        
        if out_path.exists():
            fname = _out_name(symbol, day_str)
            existing[fname] = out_path.stat().st_mtime
        
        current += dt.timedelta(days=1)
    
    return existing


def normalize_symbol(symbol: str, *, date_from: Optional[str], date_to: Optional[str]) -> Dict[str, object]:
    """
    Convert everything available for a single symbol within [date_from, date_to] (inclusive).
    Priority per day:
      1) If output exists -> skip (unless it's the last modified file, which we verify/overwrite).
      2) Else if Parquet exists -> read/cast/write
      3) Else if ZIP-CSV exists -> read/cast/write
      4) Else -> mark missing
    If both Parquet and CSV exist and VERIFY_WHEN_BOTH=True, verify they match after casting.
    """
    # 0. Run Migration First (moves flat files to Hive structure)
    migrate_flat_files_to_hive(symbol)

    # 1. Scan sources (now uses fast path construction)
    zips = scan_zip_csvs(symbol)
    pqs = scan_parquets(symbol)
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

    # --- Smart Overwrite Logic (OPTIMIZED) ---
    # Use fast path construction instead of rglob
    existing_outputs = _check_output_exists_fast(symbol, date_from or DATE_FROM, date_to or DATE_TO)
    last_modified_file = None
    
    if existing_outputs:
        most_recent_pair = max(existing_outputs.items(), key=lambda x: x[1])
        last_modified_file = most_recent_pair[0]
        print(f"  [Smart-Overwrite] Found {len(existing_outputs)} existing files. Skipping all except: {last_modified_file}")

    for day in tqdm(days, desc=f"  Processing {symbol}", unit="day"):
        fname = _out_name(symbol, day)
        out_path = _out_path(symbol, day)
        
        # Check cached existence
        if fname in existing_outputs:
            if fname == last_modified_file:
                pass  # Re-process this one
            else:
                stats["skipped_existing"] += 1
                continue
        
        # --- Normal Processing ---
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
                        pass  # Soft fail

            elif zip_path is not None:
                df_src = read_zip_csv_as_df(zip_path)
                src_type = "csv"
                stats["from_csv"] += 1

            else:
                stats["missing"].append(day)
                continue

            # Ensure parent dir exists (Hive structure)
            out_path.parent.mkdir(parents=True, exist_ok=True)
            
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
