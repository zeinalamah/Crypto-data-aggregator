from dataclasses import dataclass
from pathlib import Path
from typing import Tuple

@dataclass(frozen=True)
class Config:
    # ---- Data Source ----
    base_dir: Path = Path(r"D:\data_binance_vision\Converted_Data_parquet")
    exchange: str = "binance"
    market: str = "spot"
    freq: str = "trade_tick"
    
    # Multi-symbol support
    symbols: Tuple[str, ...] = ("BTCUSDT", "ETHUSDT", "SOLUSDT", "BNBUSDT", "XRPUSDT", "LINKUSDT")

    # ---- Execution Scope ----
    start_date: str = "2018-01-01"
    end_date: str = "2024-12-31"

    # ---- Output Paths ----
    output_root: Path = Path(r"C:\Folders\PhD Research Work\2 Regimes Crypto Market Paper\Data")
    log_root: Path = Path(r"C:\Folders\PhD Research Work\2 Regimes Crypto Market Paper\Data\Logs")
    all_years_folder: str = "all_years_merged"

    # ---- Performance & IO ----
    batch_size: int = 1_000_000  # Process 1M rows at a time
    parquet_compression: str = "snappy"
    overwrite_existing: bool = True  # If True, overwrite existing output files
    
    # ---- Schema Policy ----
    # Columns to attempt to read from source (if available)
    base_columns_to_keep: Tuple[str, ...] = ("ts", "id", "price", "qty", "isBuyerMaker")
    
    # Heuristics for timestamp parsing
    ts_candidates: Tuple[str, ...] = ("ts", "time", "timestamp", "trade_time", "T")
    infer_int_ts_unit: bool = True  # Auto-detect ms/us/ns
    
    # ---- Logic Control ----
    keep_empty_bars: bool = True 
    carry_last_ts_across_days: bool = True 

    # Active Features (Must exist in Registry)
    derived_vars_to_compute: Tuple[str, ...] = (
        "dt_sec", 
        "dollar_volume",
        "log_price",
        "log_return",
        "signed_vol",
        "return_sq",
        "illiq_contrib",
        "trade_size_bin",
        "vol_buy_quote_tick",
        "vol_sell_quote_tick",
        "is_buy_tick",
        "is_sell_tick",
        "intertrade_ms",
        "is_large_trade",
        "is_round_size"
    )

    # Post-Aggregation Features (Computed on Bars)
    bar_features: Tuple[str, ...] = ("is_us_bank_holiday", "is_nyse_open", "is_cme_open")

    # Time Bars to Generate (Use lowercase 's' and 'min' for pandas >= 2.2)
    aggregation_freqs: Tuple[str, ...] = ("1s", "1min", "5min", "15min")

    # Post-processing
    merge_all_years: bool = False  # Disabled - only year-by-year data
    save_tick_data: bool = False


CFG = Config()
