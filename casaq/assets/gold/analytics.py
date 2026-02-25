"""
Gold layer — Analytics fact tables.

    fact_stock_metrics   Per-ticker aggregates: annualized return/vol, Sharpe,
                         beta, alpha, VaR (full history, no retention filter)
    fact_correlations    Pairwise return correlations across all tickers
"""

import logging
from dagster import asset, AssetExecutionContext
from pyspark.sql import functions as F
from ...spark_utils import create_spark_session
from ...config import CATALOG, buffer_cutoff

logger = logging.getLogger(__name__)

SILVER_TABLE = f"{CATALOG}.silver.stock_prices"
DIM_STOCK_TABLE = f"{CATALOG}.gold.dim_stock"
FACT_METRICS_TABLE = f"{CATALOG}.gold.fact_stock_metrics"
FACT_CORR_TABLE = f"{CATALOG}.gold.fact_correlations"

RF_DAILY = 0.02 / 252  # 2% annual risk-free rate, scaled to daily
TRADING_DAYS = 252

_DDL_FACT_STOCK_METRICS = f"""
    CREATE TABLE IF NOT EXISTS {FACT_METRICS_TABLE} (
        stock_key             INT,
        trading_days          BIGINT,
        avg_price             DOUBLE,
        min_price             DOUBLE,
        max_price             DOUBLE,
        current_price         DOUBLE,
        avg_daily_return      DOUBLE,
        annualized_return     DOUBLE,
        annualized_volatility DOUBLE,
        sharpe_ratio          DOUBLE,
        beta                  DOUBLE,
        alpha                 DOUBLE,
        var_95_daily          DOUBLE,
        var_95_annual         DOUBLE,
        avg_volume            DOUBLE,
        avg_market_cap        DOUBLE
    )
    USING iceberg
    TBLPROPERTIES ('write.format.default' = 'parquet')
"""

_DDL_FACT_CORRELATIONS = f"""
    CREATE TABLE IF NOT EXISTS {FACT_CORR_TABLE} (
        stock_key_1 INT,
        stock_key_2 INT,
        correlation DOUBLE
    )
    USING iceberg
    TBLPROPERTIES ('write.format.default' = 'parquet')
"""


def _compute_stock_metrics(df_with_returns):
    """
    Aggregate per-stock metrics. Requires daily_return and m_ret columns to be
    present (m_ret = equal-weight market return on that date).
    """
    td = TRADING_DAYS
    sqrt_td = F.sqrt(F.lit(td))

    agg = df_with_returns.groupBy("stock_key").agg(
        F.count("date_key").alias("trading_days"),
        F.avg("close_price").alias("avg_price"),
        F.min("close_price").alias("min_price"),
        F.max("close_price").alias("max_price"),
        F.last("close_price").alias("current_price"),
        F.avg("daily_return").alias("avg_daily_return"),
        (F.avg("daily_return") * td).alias("annualized_return"),
        (F.stddev("daily_return") * sqrt_td).alias("annualized_volatility"),
        F.avg("volume").alias("avg_volume"),
        F.avg("market_cap").alias("avg_market_cap"),
        F.covar_pop("daily_return", "m_ret").alias("_cov_dm"),
        F.var_pop("m_ret").alias("_var_m"),
        F.avg("m_ret").alias("avg_m_ret"),
    )

    return (
        agg.withColumn("beta", F.col("_cov_dm") / F.col("_var_m"))
        .withColumn(
            "sharpe_ratio",
            (F.col("avg_daily_return") - RF_DAILY)
            / (F.col("annualized_volatility") / sqrt_td)
            * sqrt_td,
        )
        .withColumn(
            "alpha",
            (
                F.col("avg_daily_return")
                - (RF_DAILY + F.col("beta") * (F.col("avg_m_ret") - RF_DAILY))
            )
            * td,
        )
        .withColumn(
            "var_95_daily",
            F.col("avg_daily_return")
            - (1.645 * (F.col("annualized_volatility") / sqrt_td)),
        )
        .withColumn(
            "var_95_annual",
            F.col("annualized_return") - (1.645 * F.col("annualized_volatility")),
        )
        .select(
            "stock_key",
            "trading_days",
            "avg_price",
            "min_price",
            "max_price",
            "current_price",
            "avg_daily_return",
            "annualized_return",
            "annualized_volatility",
            "sharpe_ratio",
            "beta",
            "alpha",
            "var_95_daily",
            "var_95_annual",
            "avg_volume",
            "avg_market_cap",
        )
    )


def _compute_correlations(spark, df_returns):
    """
    Build a pairwise correlation table from pivoted daily returns.
    Only upper-triangle pairs are emitted (stock_key_1 < stock_key_2).
    """
    piv = (
        df_returns.select("date_key", "stock_key", "daily_return")
        .groupBy("date_key")
        .pivot("stock_key")
        .agg(F.first("daily_return"))
    )

    stock_keys = [
        r.stock_key for r in df_returns.select("stock_key").distinct().collect()
    ]
    piv_cols = set(piv.columns)
    rows = []

    for i, s1 in enumerate(stock_keys):
        for s2 in stock_keys[i + 1 :]:
            c1, c2 = str(s1), str(s2)
            if c1 not in piv_cols or c2 not in piv_cols:
                continue
            val = piv.select(F.corr(c1, c2)).collect()[0][0]
            if val is None:
                continue
            key1, key2 = (s1, s2) if s1 < s2 else (s2, s1)
            rows.append({"stock_key_1": key1, "stock_key_2": key2, "correlation": val})

    if not rows:
        logger.warning(
            "No correlation pairs computed — check that silver data has multiple tickers"
        )
        return None

    return spark.createDataFrame(rows)


@asset(deps=["gold_price_facts"], group_name="gold_layer")
def gold_analytics(context: AssetExecutionContext):
    spark = create_spark_session("GoldAnalytics")
    try:
        spark.sql(_DDL_FACT_STOCK_METRICS)
        spark.sql(_DDL_FACT_CORRELATIONS)

        # ── Load silver with returns computed from buffer window ───────────────
        df_silver = spark.read.table(SILVER_TABLE).filter(
            F.col("date") >= buffer_cutoff()
        )
        dim_stock = spark.read.table(DIM_STOCK_TABLE)

        df = df_silver.withColumn(
            "date_key", F.date_format("date", "yyyyMMdd").cast("int")
        ).join(dim_stock.select("stock_key", "ticker"), on="ticker", how="left")

        # Daily return
        from pyspark.sql import Window

        win = Window.partitionBy("stock_key").orderBy("date_key")
        df = df.withColumn("prev_close", F.lag("close_price", 1).over(win)).withColumn(
            "daily_return",
            (F.col("close_price") - F.col("prev_close")) / F.col("prev_close"),
        )

        # Equal-weight market return per date
        m_returns = df.groupBy("date_key").agg(F.avg("daily_return").alias("m_ret"))
        df = df.join(m_returns, on="date_key", how="left").cache()

        # ── fact_stock_metrics ────────────────────────────────────────────────
        metrics = _compute_stock_metrics(df)
        metrics_count = metrics.count()
        metrics.writeTo(FACT_METRICS_TABLE).createOrReplace()
        context.log.info(
            "fact_stock_metrics: %d rows → %s", metrics_count, FACT_METRICS_TABLE
        )

        # ── fact_correlations ─────────────────────────────────────────────────
        corr_df = _compute_correlations(spark, df)
        if corr_df is not None:
            corr_count = corr_df.count()
            corr_df.writeTo(FACT_CORR_TABLE).createOrReplace()
            context.log.info(
                "fact_correlations: %d pairs → %s", corr_count, FACT_CORR_TABLE
            )

        df.unpersist()
    finally:
        spark.stop()
