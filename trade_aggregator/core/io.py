import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from pathlib import Path
from typing import List
from ..config.settings import Config

class BinanceVisionResolver:
    """Encapsulates file path logic for Binance Vision structure."""
    def __init__(self, cfg: Config, symbol: str):
        self.cfg = cfg
        self.symbol = symbol  # Now passed explicitly

    def get_path(self, date: pd.Timestamp) -> Path:
        month_str = f"month={date.strftime('%B').lower()}"
        year_str = f"year={date.year}"
        # Matches Unifying_Data_Sources format (e.g., ETHUSDT_trades_2024-01-01.parquet)
        fname = f"{self.symbol}_trades_{date.strftime('%Y-%m-%d')}.parquet"
        
        return (
            self.cfg.base_dir
            / f"exchange={self.cfg.exchange}"
            / f"market={self.cfg.market}"
            / f"symbol={self.symbol}"
            / f"freq={self.cfg.freq}"
            / year_str
            / month_str
            / fname
        )


class StrictSchemaWriter:
    """
    Enforces a rigid schema on Output Parquet files.
    If a batch is missing a column, it is filled with NULLs.
    This prevents 'Schema Drift' in long-term datasets.
    """
    def __init__(self, path: Path, schema_cols: List[str], compression: str = "snappy"):
        self.path = path
        self.schema_cols = schema_cols
        self.compression = compression
        self.writer = None
        self.schema = None

    def write_batch(self, df: pd.DataFrame):
        if df.empty: return

        # 1. Enforce Schema Contract
        for c in self.schema_cols:
            if c not in df.columns:
                df[c] = None  # Fill missing contract columns
        
        # 2. Strict Ordering & Filtering
        df = df[self.schema_cols]

        # 3. Write
        table = pa.Table.from_pandas(df, preserve_index=False)
        
        if self.writer is None:
            # Lock schema based on first batch of the year
            self.schema = table.schema
            self.writer = pq.ParquetWriter(self.path, self.schema, compression=self.compression)
        
        try:
            # Cast to locked schema to handle minor type variations (int vs float)
            table = table.cast(self.schema)
            self.writer.write_table(table)
        except Exception as e:
            raise IOError(f"Schema violation in {self.path.name}: {e}")

    def close(self):
        if self.writer: self.writer.close()
