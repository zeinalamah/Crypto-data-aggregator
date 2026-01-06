# Crypto-data-aggregator

A high-performance pipeline for aggregating and processing cryptocurrency trade data into OHLCV and microstructure features.

## Description
This project unifies data from multiple sources (e.g., Binance, NYSE, CME) and generates processed datasets for quantitative research, specifically focusing on market regimes and microstructure variables.

## Features
-   **Multi-Source Integration**: Aggregates trades from various exchanges.
-   **Advanced Microstructure Variables**: Calculates session returns, intertrade latency, VPIN, and more.
-   **Scalable Pipeline**: Designed to handle large volumes of tick data with year-by-year processing.
-   **Regime-Aware**: Includes market state dummies for major trading sessions.

## Installation
```bash
pip install -r trade_aggregator/requirements.txt
```

## Usage
Run the pipeline using the provided script:
```bash
python run_pipeline.py
```

## Project Structure
- `trade_aggregator/`: Core logic and feature definitions.
- `Unifying_Data_Sources/`: Scripts for normalizing raw data from different sources.
- `Unified_Trade_Pipeline.py`: The main entry point for the daily aggregation process.
