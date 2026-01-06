import logging
import pandas as pd
import numpy as np
import pyarrow.dataset as ds
from pathlib import Path
from tqdm import tqdm
from typing import List, Dict

from ..config.settings import Config
from ..core.io import BinanceVisionResolver, StrictSchemaWriter
from ..features.registry import DerivationContext, DERIVED_REGISTRY
# Note: In a real package, imports should be carefully managed to avoid circular dependency.
# Since registry imports definitions, and pipeline imports registry, this is fine.

class StrategicPipeline:
    def __init__(self, cfg: Config, logger: logging.Logger, symbol: str):
        self.cfg = cfg
        self.log = logger
        self.symbol = symbol  # Current symbol being processed
        self.resolver = BinanceVisionResolver(cfg, symbol)
        self.context = DerivationContext()
        
        # Audit Logs
        self.audit_missing: List[str] = []
        self.audit_errors: List[str] = []
        
        # Merge Tracking
        self.yearly_tick_paths: List[Path] = []
        self.yearly_agg_paths: Dict[str, List[Path]] = {f: [] for f in cfg.aggregation_freqs}

        # Initialize Registry
        self.active_derivations = []
        for name in cfg.derived_vars_to_compute:
            if name not in DERIVED_REGISTRY:
                raise ValueError(f"Config request '{name}' not found in Registry.")
            self.active_derivations.append(DERIVED_REGISTRY[name])

        # Define Output Schema (Base + Derived)
        self.tick_output_schema = list(cfg.base_columns_to_keep) + list(cfg.derived_vars_to_compute)

    def _infer_ts_unit(self, series: pd.Series) -> str:
        """Heuristic for Integer Timestamps."""
        try:
            sample = series.dropna().iloc[:1000].astype(float)
            median = np.median(sample)
            if median > 1e16: return "ns"
            if median > 1e13: return "us"
            if median > 1e10: return "ms"
            return "s"
        except: return "ms"

    def _normalize_batch(self, df: pd.DataFrame) -> pd.DataFrame:
        """Standardizes input batch regardless of file variation."""
        # 1. Detect TS
        ts_col = next((c for c in self.cfg.ts_candidates if c in df.columns), None)
        if not ts_col: raise ValueError("Critical: No timestamp column found.")
        
        # 2. Parse TS
        if pd.api.types.is_numeric_dtype(df[ts_col]):
            unit = self._infer_ts_unit(df[ts_col]) if self.cfg.infer_int_ts_unit else "ms"
            df["ts"] = pd.to_datetime(df[ts_col], unit=unit, utc=True)
        else:
            df["ts"] = pd.to_datetime(df[ts_col], utc=True)
            
        # 3. Parse Numerics
        for col in ["price", "qty"]:
            if col in df.columns: df[col] = pd.to_numeric(df[col], errors="coerce")

        # 4. Filter columns early (save RAM)
        # We only keep what is needed for Base Output OR Derivations
        needed_cols = set(self.cfg.base_columns_to_keep)
        for dv in self.active_derivations:
            needed_cols.update(dv.required_cols)
        
        existing_cols = [c for c in needed_cols if c in df.columns]
        df = df[existing_cols].copy()

        # Rename isBuyerMaker -> is_buyer_maker for consistency
        if "isBuyerMaker" in df.columns:
            df = df.rename(columns={"isBuyerMaker": "is_buyer_maker"})
            
        return df

    def process_year(self, year: int):
        self.log.info(f"=== {self.symbol} | Year {year} ===")
        
        # Setup Dirs
        year_dir = self.cfg.output_root / self.symbol / str(year)
        year_dir.mkdir(parents=True, exist_ok=True)
        
        # Setup Writers
        tick_path = year_dir / f"{self.symbol}_ticks_{year}.parquet"
        tick_writer = None
        if self.cfg.save_tick_data:
            tick_writer = StrictSchemaWriter(tick_path, self.tick_output_schema, self.cfg.parquet_compression)
        
        agg_writers = {}
        # Fixed Schema for Aggregations - INCLUDES bar_features
        agg_schema = [
            "ts", "open", "high", "low", "close", 
            "volume", "quote_vol", "count", "vwap", 
            "ofi", "realized_vol", "illiq",
            "vol_buy_quote", "vol_sell_quote", 
            "count_buy", "count_sell", 
            "net_order_flow", "flow_imbalance",
            "intertrade_ms_median", 
            "large_trade_share_quote",
            "size_rounding_pct"
        ]
        # Add bar_features to schema
        agg_schema.extend(list(self.cfg.bar_features))
        
        for freq in self.cfg.aggregation_freqs:
            # Create subfolder for freq
            freq_dir = year_dir / freq
            freq_dir.mkdir(parents=True, exist_ok=True)
            
            p = freq_dir / f"{self.symbol}_{freq}_{year}.parquet"
            
            # Check overwrite policy
            if p.exists() and not self.cfg.overwrite_existing:
                self.log.info(f"  [SKIP] {p.name} exists, overwrite_existing=False")
                agg_writers[freq] = None  # Mark as skipped
            else:
                if p.exists():
                    self.log.info(f"  [OVERWRITE] {p.name}")
                agg_writers[freq] = StrictSchemaWriter(p, agg_schema, self.cfg.parquet_compression)

        # Date Generation
        start = pd.Timestamp(f"{year}-01-01")
        end = pd.Timestamp(f"{year}-12-31")
        dates = pd.date_range(max(start, pd.Timestamp(self.cfg.start_date)), 
                              min(end, pd.Timestamp(self.cfg.end_date)))
        
        total_ticks = 0
        
        for date in tqdm(dates, desc=f"Processing {self.symbol} {year}"):
            fp = self.resolver.get_path(date)
            
            # Note: Path checking logic might need tweak if using remote paths, but assuming local for now as per Draft.py
            if not fp.exists():
                self.audit_missing.append(str(fp))
                continue
            
            try:
                # Accumulators for Aggregation (Map-Reduce per day)
                daily_partials = {freq: [] for freq in self.cfg.aggregation_freqs}

                # STREAMING READ (RAM Optimization)
                pf = ds.dataset(fp, format="parquet")
                
                for batch in pf.to_batches(batch_size=self.cfg.batch_size):
                    df_batch = batch.to_pandas()
                    if df_batch.empty: continue

                    # 1. Normalize
                    df_batch = self._normalize_batch(df_batch)
                    df_batch = df_batch.sort_values("ts")

                    # 2. Apply Registry Logic
                    for dv in self.active_derivations:
                        # Check contract: do we have required columns?
                        # Note: Normalize rename happens before, so check for is_buyer_maker if isBuyerMaker was source
                        missing_reqs = [c for c in dv.required_cols if c not in df_batch.columns]
                        if missing_reqs:
                            # Log once per file/batch ideally, but simple warning here
                            # self.log.warning(f"Derivation {dv.name} skipped: missing {missing_reqs}")
                            df_batch[dv.name] = None 
                        else:
                            # EXECUTE LOGIC
                            df_batch[dv.name] = dv.fn(df_batch, self.context)
                    
                    # Update State (Context)
                    if not df_batch.empty:
                        self.context.prev_ts = df_batch["ts"].values[-1]
                        if "price" in df_batch.columns:
                            self.context.prev_price = df_batch["price"].values[-1]

                    # 3. Write Ticks
                    if tick_writer:
                        tick_writer.write_batch(df_batch)
                    total_ticks += len(df_batch)

                    # 4. Aggregate (Map Step)
                    # We ensure dollar_volume exists for VWAP even if not requested in output
                    if "dollar_volume" not in df_batch.columns and "price" in df_batch.columns and "qty" in df_batch.columns:
                        temp_dv = df_batch["price"] * df_batch["qty"]
                    elif "dollar_volume" in df_batch.columns:
                        temp_dv = df_batch["dollar_volume"]
                    else:
                        temp_dv = pd.Series(0, index=df_batch.index)

                    df_batch["_calc_dv"] = temp_dv # Temp col for aggregation
                    
                    # Helper for Large Trade Share: large_quote_vol
                    if "is_large_trade" in df_batch.columns:
                        # is_large_trade is 0/1. 
                        df_batch["_large_vol"] = df_batch["is_large_trade"] * temp_dv
                    else:
                        df_batch["_large_vol"] = 0.0

                    batch_idx = df_batch.set_index("ts")
                    for freq in self.cfg.aggregation_freqs:
                        if agg_writers[freq] is None:
                            continue  # Skip if overwrite=False and file exists
                            
                        res = batch_idx.resample(freq)
                        
                        agg_spec = {
                            "price": ["first", "max", "min", "last"],
                            "qty": "sum",
                            "_calc_dv": "sum"
                        }
                        
                        # Add custom aggregations if columns exist
                        # We use dictionary accumulation for cleaner loop
                        # Map: {col_name: func}
                        opt_aggs = {
                            "signed_vol": "sum",
                            "return_sq": "sum",
                            "illiq_contrib": "sum",
                            "vol_buy_quote_tick": "sum",
                            "vol_sell_quote_tick": "sum",
                            "is_buy_tick": "sum",
                            "is_sell_tick": "sum",
                            
                            # Microstructure
                            "intertrade_ms": "median",
                            "_large_vol": "sum",
                            "is_round_size": "sum"
                        }
                        
                        for col, func in opt_aggs.items():
                            if col in df_batch.columns:
                                agg_spec[col] = func

                        partial = res.agg(agg_spec)
                        
                        # Flatten columns
                        # agg_spec produces MultiIndex columns for price.
                        # Others are single if passed as "col": "func"? No, usually col -> func -> col_func.
                        # Let's standardize flattening.
                        partial.columns = ["_".join(c) if isinstance(c, tuple) else c for c in partial.columns]
                        
                        # Rename standard
                        rename_map = {
                            "price_first": "open", "price_max": "high", "price_min": "low", "price_last": "close",
                            "qty_sum": "volume", "_calc_dv_sum": "quote_vol",
                            "signed_vol_sum": "ofi", 
                            "return_sq_sum": "realized_variance_sum", # Intermediate for variance
                            "illiq_contrib_sum": "illiq_sum",
                            "vol_buy_quote_tick_sum": "vol_buy_quote",
                            "vol_sell_quote_tick_sum": "vol_sell_quote",
                            "is_buy_tick_sum": "count_buy",
                            "is_sell_tick_sum": "count_sell",
                            
                            "intertrade_ms_median": "intertrade_ms_median",
                            "_large_vol_sum": "large_quote_vol_sum",
                            "is_round_size_sum": "round_count_sum"
                        }
                        # Handle potential missing cols in rename
                        final_rename = {k: v for k, v in rename_map.items() if k in partial.columns}
                        
                        partial["count"] = res.size()
                        partial = partial.rename(columns=final_rename)
                        partial = partial[partial["count"] > 0]
                        daily_partials[freq].append(partial)

                # 5. Aggregate (Reduce Step - End of Day)
                for freq, partials in daily_partials.items():
                    if agg_writers[freq] is None:
                        continue  # Skip if overwrite=False
                    if not partials: continue
                    full_day = pd.concat(partials)
                    
                    # Columns to sum in reduce
                    sum_cols = ["volume", "quote_vol", "count"]
                    
                    potential_sums = [
                        "ofi", "realized_variance_sum", "illiq_sum", 
                        "vol_buy_quote", "vol_sell_quote", 
                        "count_buy", "count_sell",
                        "large_quote_vol_sum", "round_count_sum"
                    ]
                    
                    for c in potential_sums:
                        if c in full_day.columns: sum_cols.append(c)
                    
                    # Agg dict
                    agg_dict = {
                        "open": "first", "high": "max", "low": "min", "close": "last"
                    }
                    for c in sum_cols:
                        agg_dict[c] = "sum"
                        
                    # Handle Median: We can't sum medians. Mean of medians is approximation for split bars.
                    # Or 'last' if we assume sequence?
                    if "intertrade_ms_median" in full_day.columns:
                        agg_dict["intertrade_ms_median"] = "mean"

                    reduced = full_day.groupby(level=0).agg(agg_dict)
                    reduced["vwap"] = reduced["quote_vol"] / reduced["volume"]
                    
                    # Compute Derived Aggregates
                    
                    # Amihud: 1/N * sum(|r|/V)
                    if "illiq_sum" in reduced.columns:
                        reduced["illiq"] = reduced["illiq_sum"] / reduced["count"]
                        reduced = reduced.drop(columns=["illiq_sum"])
                    else:
                        reduced["illiq"] = 0.0
                    
                    # Realized Volatility = sqrt(sum of sq returns)
                    if "realized_variance_sum" in reduced.columns:
                        # RV = sqrt(sum(r^2))
                        reduced["realized_vol"] = np.sqrt(reduced["realized_variance_sum"])
                        reduced = reduced.drop(columns=["realized_variance_sum"])
                    else:
                        reduced["realized_vol"] = 0.0
                        
                    # Net Order Flow & Imbalance
                    if "vol_buy_quote" in reduced.columns and "vol_sell_quote" in reduced.columns:
                        reduced["net_order_flow"] = reduced["vol_buy_quote"] - reduced["vol_sell_quote"]
                        
                        total_flow = reduced["vol_buy_quote"] + reduced["vol_sell_quote"]
                        # Avoid div/0
                        reduced["flow_imbalance"] = reduced["net_order_flow"] / total_flow.replace(0, np.nan)
                        reduced["flow_imbalance"] = reduced["flow_imbalance"].fillna(0.0)
                    else:
                        reduced["net_order_flow"] = 0.0
                        reduced["flow_imbalance"] = 0.0
                        
                    # Microstructure Derived
                    # large_trade_share_quote
                    if "large_quote_vol_sum" in reduced.columns and "quote_vol" in reduced.columns:
                         reduced["large_trade_share_quote"] = reduced["large_quote_vol_sum"] / reduced["quote_vol"].replace(0, np.nan)
                         reduced["large_trade_share_quote"] = reduced["large_trade_share_quote"].fillna(0.0)
                         reduced = reduced.drop(columns=["large_quote_vol_sum"])
                    else:
                         reduced["large_trade_share_quote"] = 0.0
                         
                    # size_rounding_pct
                    if "round_count_sum" in reduced.columns:
                        reduced["size_rounding_pct"] = reduced["round_count_sum"] / reduced["count"]
                        reduced = reduced.drop(columns=["round_count_sum"])
                    else:
                        reduced["size_rounding_pct"] = 0.0
                        
                    # Fill missing columns for schema compliance
                    for req_col in ["ofi", "count_buy", "count_sell", "vol_buy_quote", "vol_sell_quote", "intertrade_ms_median", "large_trade_share_quote", "size_rounding_pct"]:
                        if req_col not in reduced.columns:
                            reduced[req_col] = 0.0

                    # Optional: Gap Filling
                    if self.cfg.keep_empty_bars:
                        idx = pd.date_range(reduced.index.min().floor(freq), reduced.index.max().ceil(freq), freq=freq, name="ts")
                        reduced = reduced.reindex(idx)
                        reduced["close"] = reduced["close"].ffill()
                        reduced[["open","high","low"]] = reduced[["open","high","low"]].fillna(reduced["close"])
                        
                        fill_cols = [
                            "volume","count","quote_vol","ofi","realized_vol","illiq", 
                            "vol_buy_quote", "vol_sell_quote", "count_buy", "count_sell", 
                            "net_order_flow", "flow_imbalance",
                            "intertrade_ms_median", "large_trade_share_quote", "size_rounding_pct"
                        ]
                        # safe fill
                        existing_fill = [c for c in fill_cols if c in reduced.columns]
                        reduced[existing_fill] = reduced[existing_fill].fillna(0)

                    # --- Post-Aggregation (Bar-Level) Features ---
                    # Now that we have a (possibly filled) time grid, we compute state variables.
                    # We iterate over cfg.bar_features.
                    # Note: We need to import the functions from registry or use context?
                    # Since they are simple timestamp checks, running them on the index is fastest.
                    
                    if hasattr(self.cfg, "bar_features"):
                        # Reset context basic vars for vectorized calls if needed, 
                        # but these functions usually take a df with 'ts' or index.
                        # Our 'reduced' has 'ts' as index.
                        
                        # We ensure 'ts' is a column for the functions if they expect it
                        # But typically they might expect the context/df.
                        # Let's standardize: we create a temporary DF with 'ts' col from index to pass to registry functions.
                        
                        # Actually, cleanest way is to just call the registry function on the DataFrame.
                        # The registry functions (like checks) utilize df["ts"].
                        
                        reduced_reset = reduced.reset_index() # ts becomes column
                        
                        for feature_name in self.cfg.bar_features:
                            if feature_name in DERIVED_REGISTRY:
                                dv = DERIVED_REGISTRY[feature_name]
                                reduced_reset[feature_name] = dv.fn(reduced_reset, self.context)
                        
                        # Set index back
                        reduced = reduced_reset.set_index("ts")

                    agg_writers[freq].write_batch(reduced.reset_index())

            except Exception as e:
                self.log.error(f"Failed processing {date}: {e}")
                self.audit_errors.append(f"{date}: {e}")

        # Cleanup Year
        if tick_writer:
            tick_writer.close()
        for w in agg_writers.values():
            if w is not None:
                w.close()
            
        if total_ticks > 0:
            if self.cfg.save_tick_data:
                self.yearly_tick_paths.append(tick_path)
            for freq in self.cfg.aggregation_freqs:
                freq_dir = year_dir / freq
                p = freq_dir / f"{self.symbol}_{freq}_{year}.parquet"
                if p.exists(): self.yearly_agg_paths[freq].append(p)
                
        self.log.info(f"{self.symbol} Year {year} Complete. Ticks: {total_ticks:,}")

    def _stream_merge(self, inputs: List[Path], out_path: Path):
        """Streaming merge to avoid RAM spikes."""
        if not inputs: return
        self.log.info(f"Merging {len(inputs)} files -> {out_path.name}")
        
        writer = None
        count = 0
        
        import pyarrow.parquet as pq # Ensure available
        
        for p in tqdm(inputs, desc="Merging"):
            try:
                ds_ = ds.dataset(p, format="parquet")
                for batch in ds_.to_batches(batch_size=self.cfg.batch_size):
                    if writer is None:
                        writer = pq.ParquetWriter(out_path, batch.schema, compression=self.cfg.parquet_compression)
                    writer.write_batch(batch)
                    count += batch.num_rows
            except Exception as e:
                self.log.error(f"Merge error on {p}: {e}")
        
        if writer: writer.close()
        self.log.info(f"Merge Complete. Total: {count:,}")

    def merge_all(self):
        if not self.cfg.merge_all_years: return
        
        self.log.info("--- Merging All Years ---")
        root = self.cfg.output_root / self.symbol / self.cfg.all_years_folder
        root.mkdir(parents=True, exist_ok=True)
        
        if self.cfg.save_tick_data:
            self._stream_merge(self.yearly_tick_paths, root / f"{self.symbol}_all_years_ticks.parquet")
        
        for freq, paths in self.yearly_agg_paths.items():
            self._stream_merge(paths, root / f"{self.symbol}_all_years_{freq}.parquet")

    def run(self):
        years = range(pd.Timestamp(self.cfg.start_date).year, pd.Timestamp(self.cfg.end_date).year + 1)
        
        for y in years:
            self.process_year(y)
            if not self.cfg.carry_last_ts_across_days:
                self.context = DerivationContext() # Reset

        self.merge_all()

        # Write Audits (per-symbol)
        if self.audit_missing:
            pd.DataFrame(self.audit_missing, columns=["path"]).to_csv(
                self.cfg.output_root / f"audit_missing_{self.symbol}.csv", index=False
            )
        if self.audit_errors:
            pd.DataFrame(self.audit_errors, columns=["error"]).to_csv(
                self.cfg.output_root / f"audit_errors_{self.symbol}.csv", index=False
            )
