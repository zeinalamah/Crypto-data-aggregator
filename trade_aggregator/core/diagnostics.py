import pandas as pd
import numpy as np
from pathlib import Path
from typing import List, Tuple
from tqdm import tqdm
from ..config.settings import CFG

class DataDiagnostics:
    def __init__(self, output_root: Path, symbol: str):
        self.output_root = output_root
        self.symbol = symbol  # Now passed explicitly
        self.freqs = CFG.aggregation_freqs
        self.log_path = output_root / self.symbol / f"diagnostics_report_{symbol}.csv"
        
    def check_continuity(self, year: int) -> List[dict]:
        """
        Checks for time gaps in the aggregated data for each frequency.
        Returns a list of gap records.
        """
        gaps = []
        year_dir = self.output_root / self.symbol / str(year)
        
        for freq in self.freqs:
            file_path = year_dir / freq / f"{self.symbol}_{freq}_{year}.parquet"
            # Skipping '1D' for gap checks usually, but let's check all
            
            if not file_path.exists():
                gaps.append({
                    "year": year,
                    "freq": freq,
                    "status": "MISSING",
                    "error": "File Missing"
                })
                continue
                
            try:
                df = pd.read_parquet(file_path, columns=["ts"])
                if df.empty:
                    gaps.append({"year": year, "freq": freq, "status": "EMPTY", "error": "Empty File"})
                    continue
                    
                df = df.sort_values("ts")
                
                # Check Expected Frequency
                # Clean freq string (1Min -> 1T for pandas if needed, but min is T)
                # 1Min is valid in recent pandas
                
                expected_delta = pd.to_timedelta(freq)
                
                # Calculate actual deltas
                deltas = df["ts"].diff().dropna()
                
                # Tolerance: Allow small deviations? No, grid should be perfect if aggregation is correct.
                # However, if keep_empty_bars is False, we WILL have gaps.
                # If True, we shouldn't.
                
                # We identify gaps > expected_delta
                # We use a small epsilon for float comparison safety? Timedeltas are exact integers usually.
                
                gap_mask = deltas > expected_delta
                
                if "count" in df.columns:
                    filled_mask = df["count"] == 0
                    num_filled = filled_mask.sum()
                else:
                    num_filled = 0

                if gap_mask.any():
                    # ... existing gap logic ...
                    # (Keep existing block, just inject num_filled into the append)
                    
                    # Extract gap start/end
                    # gap_mask is aligned with deltas, which is aligned with df.index[1:]
                    gap_ends_indices = np.where(gap_mask)[0] # integer indices in deltas
                    
                    detailed_gap_list = []
                    
                    for i in gap_ends_indices:
                        # df index isn't RangeIndex necessarily if filtered, so use iloc
                        # deltas n corresponds to df.iloc[n+1] - df.iloc[n]
                        
                        ts_after = df.iloc[i+1]["ts"]
                        ts_before = df.iloc[i]["ts"]
                        duration = ts_after - ts_before
                        
                        detailed_gap_list.append({
                            "year": year,
                            "freq": freq,
                            "gap_start": ts_before,
                            "gap_end": ts_after,
                            "duration": duration,
                            "expected": expected_delta
                        })

                    # Log detailed gaps to a separate file for deep dive
                    details_file = self.output_root / "diagnostics_gap_details.csv"
                    write_header = not details_file.exists()
                    pd.DataFrame(detailed_gap_list).to_csv(details_file, mode='a', header=write_header, index=False)
                        
                    # Let's count gaps
                    num_gaps = gap_mask.sum()
                    max_gap = deltas.max()
                    
                    gaps.append({
                        "year": year,
                        "freq": freq,
                        "status": "GAPS_FOUND",
                        "gap_count": num_gaps,
                        "filled_count": num_filled,
                        "max_gap": str(max_gap),
                        "note": "See diagnostics_gap_details.csv for exact timestamps"
                    })
                else:
                    gaps.append({
                        "year": year,
                        "freq": freq,
                        "status": "OK",
                        "filled_count": num_filled
                    })
                    
            except Exception as e:
                gaps.append({
                    "year": year,
                    "freq": freq,
                    "status": "ERROR",
                    "error": str(e)
                })
                
        return gaps

    def run_diagnostics(self):
        print("Running Diagnostics...")
        years = range(pd.Timestamp(CFG.start_date).year, pd.Timestamp(CFG.end_date).year + 1)
        
        all_reports = []
        for y in tqdm(years, desc="Scanning"):
            all_reports.extend(self.check_continuity(y))
            
        # Save Report
        report_df = pd.DataFrame(all_reports)
        if not report_df.empty:
             report_df.to_csv(self.log_path, index=False)
             print(f"Diagnostics Report saved to: {self.log_path}")
             
            # Summarize to console
             print("\n--- Diagnostic Summary ---")
             print(report_df.groupby(["status", "freq"]).size())
             
             # Alert on gaps
             if "GAPS_FOUND" in report_df["status"].values:
                 print("\n[WARNING] Data gaps detected! Check report.")
        else:
            print("No diagnostics data generated.")
