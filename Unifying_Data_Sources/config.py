from pathlib import Path

# ---------- CONFIG ----------
VISION_ROOT   = Path(r"D:\data_binance_vision\Data\exchange=binance\market=spot")      # ZIP-CSV tree
PARQUET_ROOT  = Path(r"D:\Binance_Data_Project\Data\Raw\exchange=binance")             # Existing Parquet tree
OUT_DIR       = Path(r"D:\data_binance_vision\Converted_Data_parquet")                 # Normalized Parquet outputs
SYMBOLS       = ["BTCUSDT", "ETHUSDT", "SOLUSDT", "BNBUSDT", "XRPUSDT", "LINKUSDT"]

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
DATE_FROM = "2018-01-01"           # e.g. "2023-06-01"
DATE_TO   = "2024-12-31"           # e.g. "2023-06-30"

# Hive Structure Defaults (Must match trade_aggregator expectations)
EXCHANGE = "binance"
MARKET   = "spot"
FREQ     = "trade_tick"
