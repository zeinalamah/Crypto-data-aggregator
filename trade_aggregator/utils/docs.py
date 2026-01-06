from pathlib import Path
from ..config.settings import CFG
from ..features.registry import DERIVED_REGISTRY

def generate_data_dictionary(output_root: Path):
    """
    Generates a text file 'dataset_definitions.txt' in the output root.
    It lists all variables present in the output schema (Aggregated + Ticks)
    and their definitions.
    """
    
    lines = []
    lines.append("DATASET DICTIONARY")
    lines.append("==================")
    lines.append(f"Symbols: {', '.join(CFG.symbols)}")
    lines.append(f"Frequencies: {', '.join(CFG.aggregation_freqs)}")
    lines.append("-" * 30)
    lines.append("")

    lines.append("NOTE ON CONTINUITY (keep_empty_bars=True)")
    lines.append("------------------------------------------")
    lines.append("This dataset enforces a continuous time grid (1S, 1Min, etc.).")
    lines.append("If a time interval has NO TRADES:")
    lines.append("  - 'close', 'open', 'high', 'low' carry forward the previous Close price.")
    lines.append("  - 'volume', 'count', 'ofi' and other activity metrics are set to 0.")
    lines.append("  - 'vwap' is undefined (or NaN/carried) if volume is 0.")
    lines.append("This ensures timestamp alignment for time-series analysis.")
    lines.append("")
    
    # 1. Base Variables
    lines.append("1. BASE VARIABLES (Raw Data Source)")
    base_vars = {
        "ts": "Timestamp (UTC)",
        "id": "Trade ID (Unique)",
        "price": "Trade Price",
        "qty": "Trade Quantity (Base Asset)",
        "is_buyer_maker": "True if Seller was Taker (Buy), False if Buyer was Taker (Buy - wait, inverted: T=SellAgg, F=BuyAgg)"
        # Correction on definition:
        # isBuyerMaker=True -> Maker was Buyer -> Taker was Seller (Sell Aggressive)
        # isBuyerMaker=False -> Maker was Seller -> Taker was Buyer (Buy Aggressive)
    }
    
    # Refined defs
    base_defs = [
        ("ts", "Timestamp of the trade (UTC)."),
        ("id", "Unique Trade Identifier."),
        ("price", "Execution Price."),
        ("qty", "Quantity of Base Asset traded."),
        ("volume", "Total Quantity (Sum of qty)."),
        ("quote_vol", "Total Notional Value (Sum of price * qty)."),
        ("is_buyer_maker", "True if the Buyer was the Maker (Passive). This implies the Taker was a SELLER."),
        ("count", "Number of trades in the interval.")
    ]
    
    lines.append(f"{'Variable':<25} | {'Definition'}")
    lines.append("-" * 80)
    for k, v in base_defs:
        lines.append(f"{k:<25} | {v}")
    lines.append("")
        
    # 2. Derived Feature Registry
    lines.append("2. DERIVED FEATURES (Tick Level Enrichment)")
    lines.append(f"{'Variable':<35} | {'Definition'}")
    lines.append("-" * 100)
    
    # Priority Variables (Market State)
    market_vars = ["is_us_bank_holiday", "is_nyse_open", "is_cme_open"]
    for name in market_vars:
        if name in DERIVED_REGISTRY:
             dv = DERIVED_REGISTRY[name]
             lines.append(f"{name:<35} | {dv.description}")
             
    lines.append("-" * 50)
    
    # Other Derived
    for name in CFG.derived_vars_to_compute:
        if name in market_vars: continue # Already listed
        if name in DERIVED_REGISTRY:
            dv = DERIVED_REGISTRY[name]
            lines.append(f"{name:<35} | {dv.description}")
        else:
            lines.append(f"{name:<35} | (Custom or internal)")
            
    lines.append("")
    
    # 3. Aggregated Metrics
    lines.append("3. AGGREGATED METRICS (OHLCV + Advanced)")
    lines.append(f"{'Variable':<25} | {'Definition'}")
    lines.append("-" * 80)
    
    agg_defs = [
        ("open", "First price of the interval."),
        ("high", "Max price of the interval."),
        ("low", "Min price of the interval."),
        ("close", "Last price of the interval."),
        ("vwap", "Volume Weighted Average Price (sum(P*Q) / sum(Q))."),
        ("ofi", "Order Flow Imbalance (sum of Signed Volume). (+ve = Net Buy Pressure)."),
        ("realized_vol", "Realized Volatility (Square root of sum(log_ret^2))."),
        ("illiq", "Amihud Illiquidity (Avg of |log_ret| / DollarVol)."),
        ("vol_buy_quote", "Total Dollar Volume initiated by Buyers."),
        ("vol_sell_quote", "Total Dollar Volume initiated by Sellers."),
        ("count_buy", "Number of Buy-initiated trades."),
        ("count_sell", "Number of Sell-initiated trades."),
        ("net_order_flow", "Net Dollar Flow (Buy Vol - Sell Vol)."),
        ("flow_imbalance", "Normalized Imbalance (Net / Total Flow). Range [-1, 1]."),
        ("intertrade_ms_median", "Median time (ms) between consecutive trades in interval."),
        ("large_trade_share_quote", "Share of Dollar Volume from Large Trades (>= $100k)."),
        ("size_rounding_pct", "Percentage of trades with Round size (Integer quantity).")
    ]
    
    for k, v in agg_defs:
        lines.append(f"{k:<25} | {v}")
        
    # Write to file
    out_file = output_root / "dataset_definitions.txt"
    with open(out_file, "w") as f:
        f.write("\n".join(lines))
        
    print(f"Data Dictionary generated at: {out_file}")
