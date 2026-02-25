import io
import logging
import casabourse as cb
from datetime import datetime
from dagster import asset, Output, AssetExecutionContext
from minio import Minio
from ..config import MINIO_ENDPOINT, MINIO_ACCESS_KEY, MINIO_SECRET_KEY, BUCKET_RAW

logger = logging.getLogger(__name__)


def _minio_client() -> Minio:
    return Minio(
        MINIO_ENDPOINT.replace("http://", "").replace("https://", ""),
        access_key=MINIO_ACCESS_KEY,
        secret_key=MINIO_SECRET_KEY,
        secure=MINIO_ENDPOINT.startswith("https"),
    )


@asset(group_name="raw_layer")
def fetch_data(context: AssetExecutionContext):
    today_str = datetime.now().strftime("%d-%m-%Y")
    start_date = "01-01-2020"

    client = _minio_client()
    if not client.bucket_exists(BUCKET_RAW):
        client.make_bucket(BUCKET_RAW)
        logger.info("Created bucket: %s", BUCKET_RAW)

    context.log.info("Fetching data from %s to %s", start_date, today_str)

    tickers = cb.get_available_instrument()
    count = 0

    for ticker in tickers["Symbole"]:
        df = cb.get_historical_data(ticker, from_date=start_date, to_date=today_str)
        if df is None or df.empty:
            logger.debug("No data for ticker: %s — skipping", ticker)
            continue

        csv_bytes = df.to_csv(index=False).encode("utf-8")
        object_name = f"stock_prices/{ticker}.csv"

        client.put_object(
            bucket_name=BUCKET_RAW,
            object_name=object_name,
            data=io.BytesIO(csv_bytes),
            length=len(csv_bytes),
            content_type="text/csv",
        )
        count += 1
        logger.debug("Uploaded %s — %d rows", object_name, len(df))

    context.log.info(
        "Upload complete: %d tickers → s3://%s/stock_prices/", count, BUCKET_RAW
    )
    return Output(
        f"s3a://{BUCKET_RAW}/stock_prices/",
        metadata={"tickers_uploaded": count},
    )
