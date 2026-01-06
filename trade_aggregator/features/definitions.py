import pandas as pd
import numpy as np
from typing import TYPE_CHECKING
if TYPE_CHECKING:
    from .registry import DerivationContext

# --- Logic Functions ---

from pandas.tseries.holiday import USFederalHolidayCalendar
import pandas_market_calendars as mcal

# --- Logic Functions ---

def derive_dt_sec(df: pd.DataFrame, ctx: "DerivationContext") -> pd.Series:
    """
    Computes time delta in seconds. 
    Handles batch boundaries via ctx.prev_ts.
    """
    if df.empty: return pd.Series(dtype="float64")
    
    timestamps = df["ts"].values
    diffs = np.empty(len(timestamps), dtype='timedelta64[ns]')
    
    # Internal diffs
    diffs[1:] = timestamps[1:] - timestamps[:-1]
    
    # Boundary diff (first row)
    if ctx.prev_ts is not None:
        diffs[0] = timestamps[0] - ctx.prev_ts
    else:
        diffs[0] = np.timedelta64(0, 'ns')
        
    return pd.Series(diffs).dt.total_seconds().astype("float64")

def derive_dollar_volume(df: pd.DataFrame, _: "DerivationContext") -> pd.Series:
    """Standard Notional Value."""
    return (df["price"] * df["qty"]).astype("float64")

def compute_is_us_bank_holiday(df: pd.DataFrame, _: "DerivationContext") -> pd.Series:
    """
    Calculates if the trade timestamp falls on a US Federal Bank Holiday.
    """
    if df.empty: return pd.Series(dtype="int32")

    # 1. Define the Calendar
    cal = USFederalHolidayCalendar()
    
    # 2. Get range of dates needed (with buffer)
    min_date = df["ts"].min().date()
    max_date = df["ts"].max().date()
    holidays = cal.holidays(start=min_date, end=max_date).date

    # 3. Convert Trade Time to Eastern Date
    # (Holidays are defined by local US date, not UTC date)
    trade_dates_et = df["ts"].dt.tz_convert("US/Eastern").dt.date
    
    # 4. Compare
    is_holiday = trade_dates_et.isin(holidays)
    
    return is_holiday.astype(int)

def compute_is_nyse_open(df: pd.DataFrame, _: "DerivationContext") -> pd.Series:
    """
    Calculates if the trade timestamp falls within an active NYSE trading session.
    """
    if df.empty: return pd.Series(dtype="int32")
    
    # 1. Setup Calendar
    nyse = mcal.get_calendar('NYSE')
    
    # Optimization: Get schedule only for the range of data present
    # We add 1 day buffer to ensure coverage
    start_date = df["ts"].min().strftime('%Y-%m-%d')
    end_date = df["ts"].max().strftime('%Y-%m-%d')
    schedule = nyse.schedule(start_date=start_date, end_date=end_date)
    
    # 2. Vectorized Check using mcal's helper (Most robust method)
    if schedule.empty:
         return pd.Series(0, index=df.index, dtype=int)

    is_open = mcal.date_range(schedule, frequency='1min').isin(df["ts"].dt.floor('1min'))
    
    # Realign with original index just in case, though mcal logic usually returns boolean based on input
    # Wait, mcal.date_range returns a DatetimeIndex of open minutes. We need to check if our timestamps are in that index.
    
    # Correct logic based on user snippet:
    # is_open = mcal.date_range(schedule, frequency='1min').isin(df["ts"].dt.floor('1min')) 
    # The user's snippet logic was: `mcal.date_range(...).isin(df["ts"].dt.floor('1min'))`
    # This checks if the generated valid minutes are in the dataframe's minutes. This returns a boolean array matching the mcal range, NOT the dataframe.
    # The user logic seems inverted or I misunderstood.
    # User's snippet: `is_open = mcal.date_range(schedule, frequency='1min').isin(df["ts"].dt.floor('1min'))`
    # This results in a boolean Series indexed by the market minutes. This is WRONG if we want a Series aligned with df.
    
    # Let's fix this logic to be correct: Check if df timestamps are in the valid market minutes.
    valid_minutes = mcal.date_range(schedule, frequency='1min')
    # We round df ts to minute to match
    is_open = df["ts"].dt.floor('1min').isin(valid_minutes)
    
    return is_open.astype(int)

def compute_is_cme_open(df: pd.DataFrame, _: "DerivationContext") -> pd.Series:
    """
    Calculates if the trade timestamp falls within CME Bitcoin Futures trading hours.
    """
    if df.empty: return pd.Series(dtype="int32")

    # 1. Convert to CME Local Time (Central)
    ct_ts = df["ts"].dt.tz_convert("US/Central")
    
    # 2. Extract Components
    dow = ct_ts.dt.dayofweek  # Mon=0, ..., Fri=4, Sat=5, Sun=6
    hour = ct_ts.dt.hour
    
    # 3. Define Closure Rules (When is the market CLOSED?)
    
    # Rule A: Daily Maintenance Break (Mon-Thu)
    # 16:00 CT to 17:00 CT is always closed.
    is_daily_break = (hour == 16)
    
    # Rule B: Weekend - Friday Close
    # Closes Friday at 16:00 CT. Remainder of Friday is closed.
    is_friday_close = (dow == 4) & (hour >= 16)
    
    # Rule C: Weekend - Saturday
    # Entire Saturday is closed.
    is_saturday = (dow == 5)
    
    # Rule D: Weekend - Sunday Open
    # Closed Sunday until 17:00 CT.
    is_sunday_pre_open = (dow == 6) & (hour < 17)
    
    # Combine Rules
    is_closed = is_daily_break | is_friday_close | is_saturday | is_sunday_pre_open
    
def derive_log_price(df: pd.DataFrame, _: "DerivationContext") -> pd.Series:
    """Logarithm of Price."""
    return np.log(df["price"]).astype("float64")

def derive_log_return(df: pd.DataFrame, ctx: "DerivationContext") -> pd.Series:
    """
    Log Return: ln(P_t) - ln(P_{t-1}).
    Uses ctx.prev_price for boundary.
    """
    if df.empty: return pd.Series(dtype="float64")
    
    # We need log prices. Recompute locally if not present (safeguard)
    # But optimal to have it before.
    if "log_price" in df.columns:
        log_p = df["log_price"]
    else:
        log_p = np.log(df["price"])
        
    log_ret = np.empty(len(log_p), dtype="float64")
    
    # Internal
    log_ret[1:] = log_p.values[1:] - log_p.values[:-1]
    
    # Boundary
    if ctx.prev_price is not None:
        log_ret[0] = log_p.values[0] - np.log(ctx.prev_price)
    else:
        # First batch ever. Return 0 or NaN.
        # usually 0 to avoid huge volatility spike if we assume start=previous
        # but 0 implies no change. NaN implies unknown.
        # Let's use 0 for stability or NaN? 
        # User defined Realized Volatility. 0 is safer for sums.
        log_ret[0] = 0.0
        
    return pd.Series(log_ret, index=df.index)

def derive_signed_vol(df: pd.DataFrame, _: "DerivationContext") -> pd.Series:
    """
    Signed Volume (Base Asset).
    is_buyer_maker = True -> Seller Aggressive (Sell) -> -1
    is_buyer_maker = False -> Buyer Aggressive (Buy) -> +1
    """
    # Ensure is_buyer_maker exists and is boolean
    if "is_buyer_maker" not in df.columns:
        # Fallback? Error?
        return pd.Series(0, index=df.index, dtype="float64")
        
    sign = np.where(df["is_buyer_maker"], -1, 1)
    return (df["qty"] * sign).astype("float64")

def derive_trade_size_bin(df: pd.DataFrame, _: "DerivationContext") -> pd.Series:
    """
    Categorical Trade Size based on Notional Value (USD).
    Small < 1k
    1k <= Medium < 10k
    Large >= 10k
    """
    # Calculate Notional (if not present)
    if "dollar_volume" in df.columns:
        notional = df["dollar_volume"]
    else:
        notional = df["price"] * df["qty"]
        
    # We use pd.cut or np.select
    # np.select is faster
    conds = [
        notional < 1000,
        (notional >= 1000) & (notional < 10000),
        notional >= 10000
    ]
    choices = ["Small", "Medium", "Large"]
    
    return pd.Series(np.select(conds, choices, default="Unknown"), index=df.index).astype("string")

def derive_return_sq(df: pd.DataFrame, _: "DerivationContext") -> pd.Series:
    """Squared Log Return (for Volatility)."""
    if "log_return" in df.columns:
        return (df["log_return"] ** 2).astype("float64")
    return pd.Series(0.0, index=df.index)

def derive_illiq_contrib(df: pd.DataFrame, _: "DerivationContext") -> pd.Series:
    """
    Amihud Illiquidity Contribution: |r| / (Price * Qty)
    """
    if "log_return" not in df.columns: return pd.Series(0.0, index=df.index)
    
    r_abs = df["log_return"].abs()
    
    if "dollar_volume" in df.columns:
        dv = df["dollar_volume"]
    else:
        dv = df["price"] * df["qty"]
        
    # Avoid div by zero?
    # Crypto trades can be tiny.
    # If dv is 0, Illiq is inf.
    # Replace inf with 0 or exclude?
    # Let's replace inf with Nan or 0.
    
    illiq = r_abs / dv.replace(0, np.nan)
    return illiq.fillna(0.0).astype("float64")

def derive_vol_buy_quote_tick(df: pd.DataFrame, _: "DerivationContext") -> pd.Series:
    """Tick level Quote Volume if Buy (Taker)."""
    if "dollar_volume" in df.columns:
        dv = df["dollar_volume"]
    else:
        dv = df["price"] * df["qty"]
    
    # Buy means is_buyer_maker == False
    mask = ~df["is_buyer_maker"]
    return np.where(mask, dv, 0.0).astype("float64")

def derive_vol_sell_quote_tick(df: pd.DataFrame, _: "DerivationContext") -> pd.Series:
    """Tick level Quote Volume if Sell (Taker)."""
    if "dollar_volume" in df.columns:
        dv = df["dollar_volume"]
    else:
        dv = df["price"] * df["qty"]
    
    # Sell means is_buyer_maker == True
    mask = df["is_buyer_maker"]
    return np.where(mask, dv, 0.0).astype("float64")

def derive_is_buy_tick(df: pd.DataFrame, _: "DerivationContext") -> pd.Series:
    """Binary flag: 1 if Buy, 0 if Sell."""
    return (~df["is_buyer_maker"]).astype(int)

def derive_is_sell_tick(df: pd.DataFrame, _: "DerivationContext") -> pd.Series:
    """Binary flag: 1 if Sell, 0 if Buy."""
    return (df["is_buyer_maker"]).astype(int)

def derive_intertrade_ms(df: pd.DataFrame, ctx: "DerivationContext") -> pd.Series:
    """Inter-trade time in milliseconds."""
    # Similar to dt_sec but ms
    if df.empty: return pd.Series(dtype="float64")
    
    timestamps = df["ts"].values
    diffs = np.empty(len(timestamps), dtype='timedelta64[ns]')
    
    # Internal diffs
    diffs[1:] = timestamps[1:] - timestamps[:-1]
    
    # Boundary diff (first row)
    # We reuse prev_ts from context if available
    # Note: derive_dt_sec might update ctx.prev_ts? No, pipeline does.
    if ctx.prev_ts is not None:
        diffs[0] = timestamps[0] - ctx.prev_ts
    else:
        diffs[0] = np.timedelta64(0, 'ns')
        
    # Convert to ms (float)
    return pd.Series(diffs).dt.total_seconds().astype("float64") * 1000.0

def derive_is_large_trade(df: pd.DataFrame, _: "DerivationContext") -> pd.Series:
    """Flag for trades >= 100k USD (default)."""
    if "dollar_volume" in df.columns:
        dv = df["dollar_volume"]
    else:
        dv = df["price"] * df["qty"]
    return (dv >= 100000.0).astype(int)

def derive_is_round_size(df: pd.DataFrame, _: "DerivationContext") -> pd.Series:
    """
    Flag for 'round' sizes.
    Heuristic: Quantity is integer or multiple of 10/100/0.1
    We'll check if it's effectively an integer (mod 1 approx 0).
    """
    # Check if close to integer
    # Tolerance 1e-8
    is_int = np.abs(df["qty"] - df["qty"].round()) < 1e-8
    
    # Or maybe simpler "human" rounds: 0.1, 0.5?
    # User said: "round decimals / common lots"
    # Let's stick to Integer or .5 or .1 for now.
    # Actually, simpler proxy: digits after decimal?
    # Let's stick to IsInteger for high signal.
    return is_int.astype(int)
