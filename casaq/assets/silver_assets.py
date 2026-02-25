import logging
from dagster import asset, AssetExecutionContext
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DateType,
    DecimalType,
    DoubleType,
    IntegerType,
    LongType,
)
from ..spark_utils import create_spark_session
from ..config import CATALOG, RAW_PATH

logger = logging.getLogger(__name__)

SILVER_TABLE = f"{CATALOG}.silver.stock_prices"

_DDL = f"""
    CREATE TABLE IF NOT EXISTS {SILVER_TABLE} (
        ticker              STRING        NOT NULL,
        date                DATE          NOT NULL,
        open_price          DOUBLE,
        close_price         DOUBLE,
        last_price          DOUBLE,
        high_price          DOUBLE,
        low_price           DOUBLE,
        volume              BIGINT,
        quantity_traded     BIGINT,
        num_transactions    INT,
        market_cap          DECIMAL(20,2),
        adjusted_price      DOUBLE,
        consolidation_ratio DOUBLE
    )
    USING iceberg
    PARTITIONED BY (months(date))
    TBLPROPERTIES (
        'write.format.default' = 'parquet',
        'write.parquet.compression-codec' = 'snappy'
    )
"""


@asset(deps=["fetch_data"], group_name="silver_layer")
def raw_to_silver(context: AssetExecutionContext):
    spark = create_spark_session("RawToSilver")
    try:
        spark.sql(f"DROP TABLE IF EXISTS {SILVER_TABLE}")
        spark.sql(_DDL)

        df_raw = (
            spark.read.option("header", "true")
            .option("inferSchema", "true")
            .csv(RAW_PATH)
        )

        df_silver = (
            df_raw.withColumn(
                "ticker",
                F.regexp_extract(F.input_file_name(), r"([^/]+)\.csv$", 1),
            )
            .select(
                F.col("ticker"),
                F.col("Date").cast(DateType()).alias("date"),
                F.col("Ouverture").cast(DoubleType()).alias("open_price"),
                F.col("Clôture").cast(DoubleType()).alias("close_price"),
                F.col("Dernier cours").cast(DoubleType()).alias("last_price"),
                F.col("Plus haut").cast(DoubleType()).alias("high_price"),
                F.col("Plus bas").cast(DoubleType()).alias("low_price"),
                F.col("Volume").cast(LongType()).alias("volume"),
                F.col("Quantité échangée").cast(LongType()).alias("quantity_traded"),
                F.col("Nombre de transactions")
                .cast(IntegerType())
                .alias("num_transactions"),
                F.col("Capitalisation").cast(DecimalType(20, 2)).alias("market_cap"),
                F.col("Cours ajusté").cast(DoubleType()).alias("adjusted_price"),
                F.col("Ratio consolidé")
                .cast(DoubleType())
                .alias("consolidation_ratio"),
            )
            .orderBy("ticker", "date")
        )

        row_count = df_silver.count()
        df_silver.writeTo(SILVER_TABLE).overwritePartitions()

        context.log.info(
            "raw_to_silver complete: %d rows written to %s", row_count, SILVER_TABLE
        )
    finally:
        spark.stop()
