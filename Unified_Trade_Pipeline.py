"""
Unified Trade Pipeline
=======================
Master script that orchestrates the complete data processing workflow:
1. Unifying_Data_Sources: Normalizes raw Binance data into Hive-partitioned Parquet files
2. trade_aggregator: Aggregates tick data into time bars with derived features

Both pipelines can also be run independently via their respective main.py files.

Usage:
    python Unified_Trade_Pipeline.py
"""

import subprocess
import sys
import time
from pathlib import Path
from datetime import datetime

# Paths to the independent scripts
SCRIPT_DIR = Path(__file__).parent
UNIFYING_MAIN = SCRIPT_DIR / "Unifying_Data_Sources" / "main.py"
AGGREGATOR_MAIN = SCRIPT_DIR / "run_pipeline.py"


def run_script(script_path: Path, stage_name: str) -> bool:
    """Run a Python script as a subprocess."""
    print(f"\n{'=' * 70}")
    print(f"STAGE: {stage_name}")
    print(f"Script: {script_path.name}")
    print("=" * 70 + "\n")
    
    start_time = time.time()
    
    try:
        # Run the script, capturing output in real-time
        result = subprocess.run(
            [sys.executable, str(script_path)],
            cwd=str(script_path.parent),
            check=True
        )
        
        elapsed = time.time() - start_time
        print(f"\n[✓] {stage_name} Complete in {elapsed:.1f}s")
        return True
        
    except subprocess.CalledProcessError as e:
        elapsed = time.time() - start_time
        print(f"\n[✗] {stage_name} FAILED after {elapsed:.1f}s (exit code: {e.returncode})")
        return False
    except Exception as e:
        print(f"\n[✗] {stage_name} FAILED: {e}")
        return False


def main():
    """Main entry point for the unified pipeline."""
    print("\n" + "#" * 70)
    print("#" + " " * 20 + "UNIFIED TRADE PIPELINE" + " " * 26 + "#")
    print("#" * 70)
    print(f"Started at: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    
    overall_start = time.time()
    
    # Stage 1: Normalize raw data
    if not run_script(UNIFYING_MAIN, "UNIFYING DATA SOURCES"):
        print("\n[ABORT] Pipeline halted due to Stage 1 failure.")
        sys.exit(1)
    
    # Stage 2: Aggregate and run diagnostics
    if not run_script(AGGREGATOR_MAIN, "TRADE AGGREGATOR + DIAGNOSTICS"):
        print("\n[ABORT] Pipeline halted due to Stage 2 failure.")
        sys.exit(1)
    
    # Summary
    total_elapsed = time.time() - overall_start
    print("\n" + "#" * 70)
    print(f"#  PIPELINE COMPLETE  |  Total Time: {total_elapsed/60:.1f} minutes")
    print("#" * 70)


if __name__ == "__main__":
    main()
