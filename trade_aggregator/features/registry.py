from dataclasses import dataclass
from typing import Optional, Tuple, Callable, Dict, Any
import numpy as np
import pandas as pd
from .definitions import (
    derive_dt_sec, 
    derive_dollar_volume,
    compute_is_us_bank_holiday,
    compute_is_nyse_open,
    compute_is_cme_open,
    derive_log_price,
    derive_log_return,
    derive_signed_vol,
    derive_trade_size_bin,
    derive_return_sq,
    derive_illiq_contrib,
    derive_vol_buy_quote_tick,
    derive_vol_sell_quote_tick,
    derive_is_buy_tick,
    derive_is_sell_tick,
    derive_intertrade_ms,
    derive_is_large_trade,
    derive_is_round_size
)

@dataclass
class DerivationContext:
    """State passed to derivation functions (e.g. for cross-batch continuity)."""
    prev_ts: Optional[np.datetime64] = None
    prev_price: Optional[float] = None
    # Session State
    session_open_price: Optional[float] = None
    session_active: bool = False

@dataclass(frozen=True)
class DerivedVariable:
    """Definition of a feature: Logic + Dependency Contract."""
    name: str
    required_cols: Tuple[str, ...]
    fn: Callable[[pd.DataFrame, DerivationContext], pd.Series]
    description: str

# --- Registry Definition ---

DERIVED_REGISTRY: Dict[str, DerivedVariable] = {
    "dt_sec": DerivedVariable(
        name="dt_sec",
        required_cols=("ts",),
        fn=derive_dt_sec,
        description="Seconds since previous trade (inter-arrival time)"
    ),
    "dollar_volume": DerivedVariable(
        name="dollar_volume",
        required_cols=("price", "qty"),
        fn=derive_dollar_volume,
        description="Notional value (Price * Qty)"
    ),
    "is_us_bank_holiday": DerivedVariable(
        name="is_us_bank_holiday",
        required_cols=("ts",),
        fn=compute_is_us_bank_holiday,
        description="Settlement Rails (FedWire/SWIFT) Closed Check. 1=Holiday, 0=Normal."
    ),
    "is_nyse_open": DerivedVariable(
        name="is_nyse_open",
        required_cols=("ts",),
        fn=compute_is_nyse_open,
        description="US Equity Market Active Check (NYSE 9:30-16:00 ET). 1=Open, 0=Closed."
    ),
    "is_cme_open": DerivedVariable(
        name="is_cme_open",
        required_cols=("ts",),
        fn=compute_is_cme_open,
        description="Institutional Crypto Clock (CME BTC Futures). 1=Open, 0=Closed (Weekends/Breaks)."
    ),
    "log_price": DerivedVariable(
        name="log_price",
        required_cols=("price",),
        fn=derive_log_price,
        description="Logarithm of Price"
    ),
    "log_return": DerivedVariable(
        name="log_return",
        required_cols=("price",),
        fn=derive_log_return,
        description="Log Return (diff of log_price)"
    ),
    "signed_vol": DerivedVariable(
        name="signed_vol",
        required_cols=("qty", "is_buyer_maker"),
        fn=derive_signed_vol,
        description="Signed Volume (Qty * Direction)"
    ),
    "trade_size_bin": DerivedVariable(
        name="trade_size_bin",
        required_cols=("price", "qty"),
        fn=derive_trade_size_bin,
        description="Categorical Trade Size (Small/Medium/Large)"
    ),
    "illiq_contrib": DerivedVariable(
        name="illiq_contrib",
        required_cols=("price", "qty",),
        fn=derive_illiq_contrib,
        description="Amihud Illiquidity Contribution (|r|/V)"
    ),
    "return_sq": DerivedVariable(
        name="return_sq",
        required_cols=(), # Dependent on log_return
        fn=derive_return_sq,
        description="Squared Log Return"
    ),
    "vol_buy_quote_tick": DerivedVariable(
        name="vol_buy_quote_tick",
        required_cols=("is_buyer_maker", "qty", "price"),
        fn=derive_vol_buy_quote_tick,
        description="Tick Quote Volume (Buy)"
    ),
    "vol_sell_quote_tick": DerivedVariable(
        name="vol_sell_quote_tick",
        required_cols=("is_buyer_maker", "qty", "price"),
        fn=derive_vol_sell_quote_tick,
        description="Tick Quote Volume (Sell)"
    ),
    "is_buy_tick": DerivedVariable(
        name="is_buy_tick",
        required_cols=("is_buyer_maker",),
        fn=derive_is_buy_tick,
        description="Tick Buy Flag (1 or 0)"
    ),
    "is_sell_tick": DerivedVariable(
        name="is_sell_tick",
        required_cols=("is_buyer_maker",),
        fn=derive_is_sell_tick,
        description="Tick Sell Flag (1 or 0)"
    ),
    "intertrade_ms": DerivedVariable(
        name="intertrade_ms",
        required_cols=("ts",),
        fn=derive_intertrade_ms,
        description="Millis between trades"
    ),
    "is_large_trade": DerivedVariable(
        name="is_large_trade",
        required_cols=("price", "qty"),
        fn=derive_is_large_trade,
        description="Large Trade Flag (>= $100k)"
    ),
    "is_round_size": DerivedVariable(
        name="is_round_size",
        required_cols=("qty",),
        fn=derive_is_round_size,
        description="Round Lot Size Flag (Integer Qty)"
    ),
}
