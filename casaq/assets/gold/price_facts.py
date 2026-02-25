"""
Gold layer — Price fact tables.

    fact_daily_prices    OHLCV + market data per stock per day
    fact_daily_metrics   Technical indicators: SMA, EMA, RSI, volatility, etc.

Indicators are computed over the full historical buffer to ensure accuracy at
the retention boundary, then filtered down to the rolling 30-day write window.
"""

import logging
from dagster import asset, AssetExecutionContext
from pyspark.sql import Window, functions as F
from ...spark_utils import create_spark_session
from ...config import CATALOG, buffer_cutoff, retention_cutoff

logger = logging.getLogger(__name__)

SILVER_TABLE = f"{CATALOG}.silver.stock_prices"
DIM_STOCK_TABLE = f"{CATALOG}.gold.dim_stock"
FACT_PRICES_TABLE = f"{CATALOG}.gold.fact_daily_prices"
FACT_METRICS_TABLE = f"{CATALOG}.gold.fact_daily_metrics"

_DDL_FACT_PRICES = f"""
    CREATE TABLE IF NOT EXISTS {FACT_PRICES_TABLE} (
        date_key         INT    NOT NULL,
        stock_key        INT    NOT NULL,
        open_price       DOUBLE,
        close_price      DOUBLE,
        high_price       DOUBLE,
        low_price        DOUBLE,
        volume           BIGINT,
        quantity_traded  BIGINT,
        num_transactions INT,
        market_cap       DECIMAL(20,2),
        adjusted_price   DOUBLE
    )
    USING iceberg
    PARTITIONED BY (date_key)
    TBLPROPERTIES ('write.format.default' = 'parquet')
"""

_DDL_FACT_METRICS = f"""
    CREATE TABLE IF NOT EXISTS {FACT_METRICS_TABLE} (
        date_key          INT    NOT NULL,
        stock_key         INT    NOT NULL,
        daily_return      DOUBLE,
        log_return        DOUBLE,
        sma_50            DOUBLE,
        sma_200           DOUBLE,
        ema_50            DOUBLE,
        ema_200           DOUBLE,
        volatility_30d    DOUBLE,
        cumulative_return DOUBLE,
        rsi_14            DOUBLE
    )
    USING iceberg
    PARTITIONED BY (date_key)
    TBLPROPERTIES ('write.format.default' = 'parquet')
"""


def _add_date_key(df):
    return df.withColumn(
        "date_key",
        F.date_format("date", "yyyyMMdd").cast("int"),
    )


def _join_stock_key(df, dim_stock):
    return df.join(
        dim_stock.select("stock_key", "ticker"),
        on="ticker",
        how="left",
    )


def _add_returns(df, win):
    return (
        df.withColumn("prev_close", F.lag("close_price", 1).over(win))
        .withColumn(
            "daily_return",
            (F.col("close_price") - F.col("prev_close")) / F.col("prev_close"),
        )
        .withColumn(
            "log_return",
            F.log(F.col("close_price") / F.col("prev_close")),
        )
    )


def _add_moving_averages(df, win):
    return (
        df.withColumn("sma_50", F.avg("close_price").over(win.rowsBetween(-49, 0)))
        .withColumn("sma_200", F.avg("close_price").over(win.rowsBetween(-199, 0)))
        # EMA approximated via SMA; replace with exponential weighting UDF if precision required
        .withColumn("ema_50", F.avg("close_price").over(win.rowsBetween(-49, 0)))
        .withColumn("ema_200", F.avg("close_price").over(win.rowsBetween(-199, 0)))
    )


def _add_volatility_and_cumulative(df, win):
    first_close = F.first("close_price").over(
        win.rowsBetween(Window.unboundedPreceding, Window.currentRow)
    )
    return df.withColumn(
        "volatility_30d",
        F.stddev("daily_return").over(win.rowsBetween(-29, 0)) * F.sqrt(F.lit(252)),
    ).withColumn(
        "cumulative_return",
        (F.col("close_price") - first_close) / first_close,
    )


def _add_rsi(df, win):
    return (
        df.withColumn(
            "_price_change", F.col("close_price") - F.lag("close_price", 1).over(win)
        )
        .withColumn(
            "_gain",
            F.when(F.col("_price_change") > 0, F.col("_price_change")).otherwise(0),
        )
        .withColumn(
            "_loss",
            F.when(F.col("_price_change") < 0, -F.col("_price_change")).otherwise(0),
        )
        .withColumn("_avg_gain", F.avg("_gain").over(win.rowsBetween(-13, 0)))
        .withColumn("_avg_loss", F.avg("_loss").over(win.rowsBetween(-13, 0)))
        .withColumn(
            "_rs",
            F.col("_avg_gain")
            / F.when(F.col("_avg_loss") == 0, 0.0001).otherwise(F.col("_avg_loss")),
        )
        .withColumn("rsi_14", 100 - (100 / (1 + F.col("_rs"))))
        .drop("_price_change", "_gain", "_loss", "_avg_gain", "_avg_loss", "_rs")
    )


@asset(deps=["gold_dimensions"], group_name="gold_layer")
def gold_price_facts(context: AssetExecutionContext):
    spark = create_spark_session("GoldPriceFacts")
    try:
        spark.sql(_DDL_FACT_PRICES)
        spark.sql(_DDL_FACT_METRICS)

        df_silver = spark.read.table(SILVER_TABLE).filter(
            F.col("date") >= buffer_cutoff()
        )
        dim_stock = spark.read.table(DIM_STOCK_TABLE)

        df = _add_date_key(df_silver)
        df = _join_stock_key(df, dim_stock)

        win = Window.partitionBy("stock_key").orderBy("date_key")

        df = _add_returns(df, win)
        df = _add_moving_averages(df, win)
        df = _add_volatility_and_cumulative(df, win)
        df = _add_rsi(df, win)

        write_date_key = int(retention_cutoff().replace("-", ""))
        df_write = df.filter(F.col("date_key") >= write_date_key).cache()

        prices = df_write.select(
            "date_key",
            "stock_key",
            "open_price",
            "close_price",
            "high_price",
            "low_price",
            "volume",
            "quantity_traded",
            "num_transactions",
            "market_cap",
            "adjusted_price",
        )
        prices_count = prices.count()
        prices.writeTo(FACT_PRICES_TABLE).overwritePartitions()
        context.log.info(
            "fact_daily_prices: %d rows → %s", prices_count, FACT_PRICES_TABLE
        )

        metrics = df_write.select(
            "date_key",
            "stock_key",
            "daily_return",
            "log_return",
            "sma_50",
            "sma_200",
            "ema_50",
            "ema_200",
            "volatility_30d",
            "cumulative_return",
            "rsi_14",
        )
        metrics_count = metrics.count()
        metrics.writeTo(FACT_METRICS_TABLE).overwritePartitions()
        context.log.info(
            "fact_daily_metrics: %d rows → %s", metrics_count, FACT_METRICS_TABLE
        )

        df_write.unpersist()
    finally:
        spark.stop()
