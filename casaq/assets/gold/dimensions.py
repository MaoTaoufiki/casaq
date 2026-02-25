"""
Gold layer — Dimension tables.

    dim_stock   one row per ticker, trading window + metadata
    dim_date    one row per calendar date with derived flags
"""

import logging
from dagster import asset, AssetExecutionContext
from pyspark.sql import Window, functions as F
from pyspark.sql.types import StringType
from ...spark_utils import create_spark_session
from ...config import CATALOG

logger = logging.getLogger(__name__)

SILVER_TABLE = f"{CATALOG}.silver.stock_prices"
DIM_STOCK_TABLE = f"{CATALOG}.gold.dim_stock"
DIM_DATE_TABLE = f"{CATALOG}.gold.dim_date"

_DDL_DIM_STOCK = f"""
    CREATE TABLE IF NOT EXISTS {DIM_STOCK_TABLE} (
        stock_key          INT           NOT NULL,
        ticker             STRING        NOT NULL,
        first_trading_date DATE,
        last_trading_date  DATE,
        company_name       STRING,
        sector             STRING,
        industry           STRING,
        market             STRING,
        is_active          BOOLEAN
    )
    USING iceberg
    TBLPROPERTIES ('write.format.default' = 'parquet')
"""

_DDL_DIM_DATE = f"""
    CREATE TABLE IF NOT EXISTS {DIM_DATE_TABLE} (
        date             DATE    NOT NULL,
        date_key         INT     NOT NULL,
        year             INT,
        quarter          INT,
        month            INT,
        month_name       STRING,
        week             INT,
        day              INT,
        day_of_week      INT,
        day_name         STRING,
        is_weekend       BOOLEAN,
        is_month_start   BOOLEAN,
        is_month_end     BOOLEAN,
        is_quarter_start BOOLEAN,
        is_quarter_end   BOOLEAN,
        is_year_start    BOOLEAN,
        is_year_end      BOOLEAN
    )
    USING iceberg
    TBLPROPERTIES ('write.format.default' = 'parquet')
"""


def _build_dim_stock(df):
    win_rank = Window.orderBy("ticker")
    return (
        df.groupBy("ticker")
        .agg(
            F.min("date").alias("first_trading_date"),
            F.max("date").alias("last_trading_date"),
        )
        .withColumn("stock_key", F.dense_rank().over(win_rank).cast("int"))
        .withColumn("company_name", F.lit(None).cast(StringType()))
        .withColumn("sector", F.lit(None).cast(StringType()))
        .withColumn("industry", F.lit(None).cast(StringType()))
        .withColumn("market", F.lit("Casablanca Stock Exchange"))
        .withColumn("is_active", F.lit(True))
        .select(
            "stock_key",
            "ticker",
            "first_trading_date",
            "last_trading_date",
            "company_name",
            "sector",
            "industry",
            "market",
            "is_active",
        )
    )


def _build_dim_date(df):
    last_day_col = F.dayofmonth(F.last_day("date"))
    return (
        df.select("date")
        .distinct()
        .withColumn(
            "date_key",
            F.date_format("date", "yyyyMMdd").cast("int"),
        )
        .withColumn("year", F.year("date"))
        .withColumn("quarter", F.quarter("date"))
        .withColumn("month", F.month("date"))
        .withColumn("month_name", F.date_format("date", "MMMM"))
        .withColumn("week", F.weekofyear("date"))
        .withColumn("day", F.dayofmonth("date"))
        .withColumn("day_of_week", F.dayofweek("date"))
        .withColumn("day_name", F.date_format("date", "EEEE"))
        .withColumn("is_weekend", F.dayofweek("date").isin([1, 7]))
        .withColumn("is_month_start", F.dayofmonth("date") == 1)
        .withColumn("is_month_end", F.dayofmonth("date") == last_day_col)
        .withColumn(
            "is_quarter_start",
            (F.month("date").isin([1, 4, 7, 10])) & (F.dayofmonth("date") == 1),
        )
        .withColumn(
            "is_quarter_end",
            (F.month("date").isin([3, 6, 9, 12]))
            & (F.dayofmonth("date") == last_day_col),
        )
        .withColumn(
            "is_year_start", (F.month("date") == 1) & (F.dayofmonth("date") == 1)
        )
        .withColumn(
            "is_year_end", (F.month("date") == 12) & (F.dayofmonth("date") == 31)
        )
        .select(
            "date",
            "date_key",
            "year",
            "quarter",
            "month",
            "month_name",
            "week",
            "day",
            "day_of_week",
            "day_name",
            "is_weekend",
            "is_month_start",
            "is_month_end",
            "is_quarter_start",
            "is_quarter_end",
            "is_year_start",
            "is_year_end",
        )
    )


@asset(deps=["raw_to_silver"], group_name="gold_layer")
def gold_dimensions(context: AssetExecutionContext):
    spark = create_spark_session("GoldDimensions")
    try:
        spark.sql(_DDL_DIM_STOCK)
        spark.sql(_DDL_DIM_DATE)

        df = spark.read.table(SILVER_TABLE)

        dim_stock = _build_dim_stock(df)
        stock_count = dim_stock.count()
        dim_stock.writeTo(DIM_STOCK_TABLE).createOrReplace()
        context.log.info(
            "dim_stock: %d tickers written to %s", stock_count, DIM_STOCK_TABLE
        )

        dim_date = _build_dim_date(df)
        date_count = dim_date.count()
        dim_date.writeTo(DIM_DATE_TABLE).createOrReplace()
        context.log.info("dim_date: %d dates written to %s", date_count, DIM_DATE_TABLE)
    finally:
        spark.stop()
