# Extended Aggregation Framework

**Goal**: Create a professional-grade financial dataset for microstructure analysis (ML/HFT).

## 1. The Extended Variable List (Aggregated Bars)

| Category | Variable Name | Definition | Why it matters? |
| :--- | :--- | :--- | :--- |
| **Price** | `open`, `high`, `low`, `close` | Standard OHLC. | Basic trend analysis. |
| **Price** | `vwap` | Volume Weighted Average Price. | Institutional benchmark. |
| **Volume** | `vol_base` | Total Quantity (Base Asset). | Standard volume. |
| **Volume** | `vol_quote` | Total Notional Value (Quote Asset). | **Dollar-volume** (Standardized liquidity metric). |
| **Activity** | `count_total` | Total number of trades. | Market activity proxy. |
| **Flow** | `vol_buy_quote` | Total Quote Volume initiated by Buyers. | Buying pressure. |
| **Flow** | `vol_sell_quote` | Total Quote Volume initiated by Sellers. | Selling pressure. |
| **Flow** | `count_buy` | Number of trades initiated by Buyers. | Retail (high count) vs Inst (low count) buy side. |
| **Flow** | `count_sell` | Number of trades initiated by Sellers. | Sell side granular activity. |
| **Net Flow** | `net_order_flow` | `vol_buy_quote - vol_sell_quote` | Money entering vs leaving. |
| **Liquidity** | `flow_imbalance` | `(Buy - Sell) / (Buy + Sell)` | Normalized imbalance (-1 to +1). **Key ML Feature.** |
| **Volatility** | `realized_vol` | `sqrt(sum(log_ret^2))` | High-frequency volatility proxy. |

## 2. Processing Logic

### Step A: Pre-calculation (Tick Level)
Add columns to raw ticks before grouping:
*   **Side**:
    *   `BUY` if `is_buyer_maker == False`
    *   `SELL` if `is_buyer_maker == True`
*   **Quote Flows**:
    *   `q_vol_buy` = `quote_qty` if Side is BUY, else 0.
    *   `q_vol_sell` = `quote_qty` if Side is SELL, else 0.
*   **Tick Return**:
    *   `log_return` = $ln(P_t / P_{t-1})$
    *   `return_sq` = $log\_return^2$

### Step B: Aggregation (Map-Reduce)
Group by interval (e.g., 1Min) and sum:
*   `vol_buy_quote` = sum(`q_vol_buy`)
*   `vol_sell_quote` = sum(`q_vol_sell`)
*   `count_buy` = count where Side=BUY (or sum of buy indicator)
*   `count_sell` = count where Side=SELL
*   `realized_variance` = sum(`return_sq`)

### Step C: Post-Aggregation Derivation
*   `vwap` = `sum_quote_vol / sum_base_vol`
*   `realized_vol` = `sqrt(realized_variance)`
*   `net_order_flow` = `vol_buy_quote - vol_sell_quote`
*   `flow_imbalance` = `net_order_flow / vol_quote`
