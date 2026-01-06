from pathlib import Path
from typing import Dict, List
import datetime as dt
from config import VISION_ROOT, PARQUET_ROOT, DATE_FROM, DATE_TO
from .utils import _parse_date_from_name

def _find_symbols() -> List[str]:
    """Auto-detect available symbols from source directories."""
    found = set()
    # Use iterdir instead of rglob for speed
    vision_base = VISION_ROOT
    parquet_base = PARQUET_ROOT
    
    if vision_base.exists():
        for p in vision_base.iterdir():
            if p.is_dir() and p.name.startswith("symbol="):
                found.add(p.name.split("=", 1)[1])
    
    if parquet_base.exists():
        for p in parquet_base.iterdir():
            if p.is_dir() and p.name.startswith("symbol="):
                found.add(p.name.split("=", 1)[1])
    
    return sorted(found)


def _generate_expected_paths_zip(symbol: str, date_from: str, date_to: str) -> Dict[str, Path]:
    """
    FAST: Generate expected file paths directly from date range.
    No filesystem scanning - just builds paths and checks existence.
    """
    base = VISION_ROOT / f"symbol={symbol}" / "freq=trade_tick"
    if not base.exists():
        return {}
    
    results: Dict[str, Path] = {}
    
    # Parse date range
    start = dt.datetime.strptime(date_from, "%Y-%m-%d").date()
    end = dt.datetime.strptime(date_to, "%Y-%m-%d").date()
    
    # Iterate through dates
    current = start
    while current <= end:
        year = current.year
        month_name = current.strftime("%B").lower()
        day_str = current.strftime("%Y-%m-%d")
        
        # Expected path structure: year=YYYY/month=monthname/SYMBOL-trades-YYYY-MM-DD.zip
        expected_path = base / f"year={year}" / f"month={month_name}" / f"{symbol}-trades-{day_str}.zip"
        
        if expected_path.exists():
            results[day_str] = expected_path
        
        current += dt.timedelta(days=1)
    
    return results


def _generate_expected_paths_parquet(symbol: str, date_from: str, date_to: str) -> Dict[str, Path]:
    """
    FAST: Generate expected parquet paths directly from date range.
    """
    base = PARQUET_ROOT / f"symbol={symbol}" / "freq=trade_tick"
    if not base.exists():
        return {}
    
    results: Dict[str, Path] = {}
    
    start = dt.datetime.strptime(date_from, "%Y-%m-%d").date()
    end = dt.datetime.strptime(date_to, "%Y-%m-%d").date()
    
    current = start
    while current <= end:
        year = current.year
        month_name = current.strftime("%B").lower()
        day_str = current.strftime("%Y-%m-%d")
        
        # Expected path structure: year=YYYY/month=monthname/SYMBOL-trades-YYYY-MM-DD.parquet
        expected_path = base / f"year={year}" / f"month={month_name}" / f"{symbol}-trades-{day_str}.parquet"
        
        if expected_path.exists():
            results[day_str] = expected_path
        
        current += dt.timedelta(days=1)
    
    return results


# Legacy functions (slower, but may be needed for backward compatibility)
def scan_zip_csvs(symbol: str) -> Dict[str, Path]:
    """Return {YYYY-MM-DD: zip_path} under the Vision tree for given symbol."""
    return _generate_expected_paths_zip(symbol, DATE_FROM, DATE_TO)


def scan_parquets(symbol: str) -> Dict[str, Path]:
    """Return {YYYY-MM-DD: pq_path} under the Parquet tree for given symbol."""
    return _generate_expected_paths_parquet(symbol, DATE_FROM, DATE_TO)
