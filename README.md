# CASAQ
### Casablanca Analytics and Quantitative Pipeline


A production-grade data engineering pipeline for the **Bourse de Casablanca (CSE)**, Morocco's primary equity market. CASAQ fetches, cleans, and transforms historical stock data into a structured analytical layer, producing technical indicators, risk metrics, and cross-asset correlations that are otherwise unavailable through the exchange's public interface.

## The Problem

The Casablanca Stock Exchange is one of Africa's largest capital markets, yet quantitative analysis of its equities remains largely inaccessible. The exchange provides raw historical data (open, close, high, low, volume, market cap) but no derived analytics. There is no public API for technical indicators, no cross-asset correlation data, no risk-adjusted return metrics. Analysts working on CSE equities have to compute everything from scratch, repeatedly, with no standardised source of truth.

CASAQ solves this by building a fully automated, reproducible pipeline that ingests raw market data and produces a clean analytical dataset ready to feed dashboards, quantitative models, or investment research.

## What We Are Trying to Understand

The gold layer is built around five core analytical questions:

**How is each stock trending?**
SMA-50, SMA-200, and RSI-14 are computed daily for every ticker. The crossover of short and long moving averages is a classic regime indicator; RSI flags overbought and oversold conditions. On a thin, emerging market like the CSE these signals behave differently than on deep liquid markets, and the pipeline makes it easy to study that divergence.

**How risky is each stock?**
30-day annualised volatility is computed per ticker per day. At the aggregate level, annualised volatility alongside VaR at 95% confidence (both daily and annual) gives a risk profile for each instrument that can be compared across the market and over time.

**Is a stock generating alpha or just riding the market?**
Beta is computed against an equal-weight market portfolio constructed from all CSE tickers. Alpha is the intercept of that regression, representing the return a stock generates independent of broad market movement. On a concentrated market like the CSE, separating market beta from stock-specific performance is non-trivial and high-value.

**Are risk-adjusted returns competitive?**
The Sharpe ratio (using a 2% annual risk-free rate as a Morocco-appropriate benchmark) normalises return by volatility, making it possible to rank instruments on a risk-adjusted basis regardless of their absolute price level.

**Which stocks move together?**
The full pairwise correlation matrix across all CSE tickers is computed from daily log returns. This is the foundation for portfolio construction, identifying diversification opportunities, detecting sector clustering, and spotting unusual co-movement that might indicate market microstructure effects specific to the CSE.

## Architecture

The pipeline follows a medallion architecture (raw, silver, gold) orchestrated by Dagster, with storage on MinIO using Apache Iceberg as the table format.

![Architecture](diagram-export-25-02-2026-23_20_42.png)

## Stack

| Layer | Technology |
|---|---|
| Orchestration | Dagster |
| Compute | PySpark 3.5 (local mode) |
| Table format | Apache Iceberg 1.5.2 |
| Object storage | MinIO (Docker) |
| Data source | casabourse Python library |

## Gold Layer Tables

| Table | Grain | Content |
|---|---|---|
| `dim_stock` | ticker | Trading window, market metadata |
| `dim_date` | date | Calendar attributes and flags |
| `fact_daily_prices` | date x ticker | OHLCV, market cap, adjusted price |
| `fact_daily_metrics` | date x ticker | SMA-50/200, EMA-50/200, RSI-14, volatility, cumulative return |
| `fact_stock_metrics` | ticker | Annualised return/vol, Sharpe ratio, beta, alpha, VaR-95 |
| `fact_correlations` | ticker pair | Pairwise daily return correlation |

Fact tables are partitioned by `date_key` and populated on a rolling 30-day write window, with a 250-day lookback buffer to ensure indicator accuracy at the boundary.


<!-- dagster dev -m casaq.definitions -->