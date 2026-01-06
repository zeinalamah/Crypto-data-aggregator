import shutil
from pathlib import Path
from tqdm import tqdm
from config import OUT_DIR, SYMBOLS
from .utils import _out_path, _parse_date_from_name

def migrate_flat_files_to_hive(symbol: str):
    """
    Scans OUT_DIR for flat files like '{symbol}_trades_{YYYY-MM-DD}.parquet'.
    Moves them to the correct Hive path.
    """
    if not OUT_DIR.exists():
        return

    # Find flat files for this symbol
    # We match strictly on the flat naming convention
    pattern = f"{symbol}_trades_*.parquet"
    candidates = list(OUT_DIR.glob(pattern))
    
    if not candidates:
        return

    print(f"  [Migrator] Found {len(candidates)} flat files for {symbol}. Moving to Hive structure...")
    
    moved_count = 0
    for file_path in tqdm(candidates, desc=f"  Migrating {symbol}", unit="file"):
        if not file_path.is_file(): continue
        
        # Determine target path
        day = _parse_date_from_name(file_path.name)
        if not day:
            print(f"    [Skip] Could not parse date from {file_path.name}")
            continue
            
        try:
            target_path = _out_path(symbol, day)
            
            # Ensure parent dirs exist
            target_path.parent.mkdir(parents=True, exist_ok=True)
            
            # Move file
            shutil.move(str(file_path), str(target_path))
            moved_count += 1
            
        except Exception as e:
            print(f"    [Error] Failed to move {file_path.name}: {e}")
            
    if moved_count > 0:
        print(f"  [Migrator] Successfully moved {moved_count} files.")
