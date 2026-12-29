import io
import os
from pathlib import Path

import pandas as pd
import dagster as dg

from dotenv import load_dotenv
from google.cloud import bigquery
from dagster_gcp import BigQueryResource
from dagster_gcp.gcs import GCSResource
from uktradedashboard.defs.assets.constants import direction_dict, bucket_name, destination_blob_name, stg_dataset, stg_trade
from uktradedashboard.defs.assets.lake import lake_trade
from uktradedashboard.defs.partitions import staging_partition

import datetime

import logging
logger = logging.getLogger(__name__)


ROOT_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = ROOT_DIR / "data"

load_dotenv(ROOT_DIR / ".env")

BQ_DATASET = os.getenv("BQ_DATASET", "TRADE_STAGING")
BQ_TABLE = os.getenv("BQ_TABLE", "trade")



@dg.asset(
    partitions_def=staging_partition,
    deps=[
        # Each (direction, month) partition depends on the lake_trade partition of the same direction
        dg.AssetDep(
            lake_trade,
            partition_mapping=dg.MultiToSingleDimensionPartitionMapping(
                partition_dimension_name="direction"
            ),
        )
    ],
)
def staging_trade(context, gcs: GCSResource, bigquery_resource: BigQueryResource):
    #Define parameter and constants
    month = context.partition_key.keys_by_dimension["month"] #Date partition key in YYYY-MM-DD format
    direction = context.partition_key.keys_by_dimension["direction"] #Direction partition key (import/export)
    file_name = direction_dict[direction][1] #File name in the XLSX file corresponding to the direction
    sheet_name = direction_dict[direction][2] #Sheet name in the XLSX file corresponding to the direction


    # Initialize GCS client and get the relevant blob for the direction's file
    client = gcs.get_client()
    bucket = client.bucket(bucket_name)
    blob = bucket.blob(f"{destination_blob_name}/{file_name}")
    logger.info("Initializing GCS client and accessing bucket and blob")

    # Download file contents into memory as bytes
    file_bytes = blob.download_as_bytes()
    logger.info("Downloaded file contents from GCS")
    
    # Wrap bytes in a BytesIO stream and read with pandas
    frame = pd.read_excel(
        io.BytesIO(file_bytes),
        sheet_name=sheet_name,
        engine="openpyxl",
        skiprows=3,  # Skip the first 3 rows which usually contain metadata or headers
    )
    logger.info("Read Excel file into DataFrame in memory")
    frame.columns = [str(column).strip().upper() for column in frame.columns]

    #Change month format to match the expected format in the XLSX file (e.g., "MMM_YYYY")
    month_date = datetime.datetime.strptime(month, "%Y-%m-%d")
    month_excel = month_date.strftime("%Y%b").upper() #Adjust format into ONS Excel's expected format
    month_bq = month_date.strftime("%b_%Y").upper() #Adjust format into BigQuery's expected format
    logger.info("Converting month partition into the format from Excel File and BigQuery table")

    '''
    required_columns = {"COMMODITY", "COUNTRY", "DIRECTION", month_format}
    missing = required_columns - set(frame.columns)
    if missing:
        raise ValueError(f"Workbook is missing columns: {sorted(missing)}")
    '''

    result = frame[["COMMODITY", "COUNTRY", "DIRECTION", month_excel]].rename(
        columns={
            "COMMODITY": "Commodity",
            "COUNTRY": "Country",
            "DIRECTION": "Direction",
            month_excel: "trade_value",
        }
    )
    result["trade_value"] = pd.to_numeric(result["trade_value"], errors="coerce")
    result = result.dropna(subset=["Commodity", "Country", "Direction", "trade_value"])
    result = result.drop_duplicates(subset=["Commodity", "Country", "Direction"], keep="last")
    logger.info("Cleaning and deduplicating DataFrame completed")

    # Define the temporary table name
    temp_table = f"{stg_dataset}.temp_trade_{month_bq}"

    temp_rows = [
        {
            "Commodity": str(row.Commodity),
            "Country": str(row.Country),
            "Direction": str(row.Direction),
            "trade_value": str(row.trade_value),
        }
        for row in result.itertuples(index=False)
    ]
    load_config = bigquery.LoadJobConfig(
        schema=[
            bigquery.SchemaField("Commodity", "STRING"),
            bigquery.SchemaField("Country", "STRING"),
            bigquery.SchemaField("Direction", "STRING"),
            bigquery.SchemaField("trade_value", "NUMERIC"),
        ],
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
    )

    with bigquery_resource.get_client() as client:
        # Add the month column to the BigQuery table if it doesn't exist
        client.query(f"ALTER TABLE `{stg_dataset}.{stg_trade}` ADD COLUMN IF NOT EXISTS `{month_bq}` NUMERIC").result()
        logger.info(f"Executed Alter Table for column {month_bq}.")

        # Load the new values into a temporary table (auto-expires after 1 hour)
        client.load_table_from_json(temp_rows, temp_table, job_config=load_config).result()
        temp = client.get_table(temp_table)
        temp.expires = datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(hours=1)
        client.update_table(temp, ["expires"])

        try:
            query = f"""
                UPDATE `{stg_dataset}.{stg_trade}` AS t
                SET `{month_bq}` = s.trade_value
                FROM `{temp_table}` AS s
                WHERE t.Commodity = s.Commodity
                    AND t.Country = s.Country
                    AND t.Direction = s.Direction
            """
            job = client.query(query)
            job.result()
            logger.info(f"Updated {job.num_dml_affected_rows} rows for month {month_bq}.")
        finally:
            client.delete_table(temp_table, not_found_ok=True)

'''
@dg.asset(deps=[download_xlsx], partitions_def=partitions)
def update_values(context: dg.AssetExecutionContext, bigquery_resource: BigQueryResource, gcs: GCSResource) -> None:
    keys = context.partition_key.keys_by_dimension
    direction, month = keys["direction"], keys["month"]  

    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", month):
        raise ValueError(f"Unexpected month format (expected YYYY-MM-DD): {month}")

    month_date = datetime.datetime.strptime(month, "%Y-%m-%d")
    # month_format is interpolated into DDL/DML, so it must be strictly MON_YYYY
    month_format = month_date.strftime("%b_%Y").upper()

    file_name = constants.direction_dict[direction][1]
    blob = gcs.get_client().bucket(constants.bucket_name).blob(f"{constants.destination_blob_name}/{file_name}")
    values = read_month_values(
        io.BytesIO(blob.download_as_bytes()), SHEET_NAMES[direction], month_date.strftime("%Y%b").upper()
    )

    with bigquery_resource.get_client() as client:
        _load_values(client, month_format, values)


def _load_values(client: bigquery.Client, month_format: str, values: pd.DataFrame) -> None:

    table = f"{client.project}.{BQ_DATASET}.{BQ_TABLE}"
    temp_table = f"{client.project}.{BQ_DATASET}._tmp_trade_{month_format}"

    # Add the month column to the BigQuery table if it doesn't exist
    client.query(f"ALTER TABLE `{table}` ADD COLUMN IF NOT EXISTS `{month_format}` NUMERIC").result()
    logger.info(f"Executed Alter Table for column {month_format}.")

    # Load the new values into a temporary table (auto-expires after 1 hour)
    rows = [
        {
            "Commodity": str(row.Commodity),
            "Country": str(row.Country),
            "Direction": str(row.Direction),
            "trade_value": str(row.trade_value),
        }
        for row in values.itertuples(index=False)
    ]
    load_config = bigquery.LoadJobConfig(
        schema=[
            bigquery.SchemaField("Commodity", "STRING"),
            bigquery.SchemaField("Country", "STRING"),
            bigquery.SchemaField("Direction", "STRING"),
            bigquery.SchemaField("trade_value", "NUMERIC"),
        ],
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
    )
    client.load_table_from_json(rows, temp_table, job_config=load_config).result()
    temp = client.get_table(temp_table)
    temp.expires = datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(hours=1)
    client.update_table(temp, ["expires"])

    try:
        query = f"""
            UPDATE `{table}` AS t
            SET `{month_format}` = s.trade_value
            FROM `{temp_table}` AS s
            WHERE t.Commodity = s.Commodity
              AND t.Country = s.Country
              AND t.Direction = s.Direction
        """
        job = client.query(query)
        job.result()
        logger.info(f"Updated {job.num_dml_affected_rows} rows for month {month_format}.")
    finally:
        client.delete_table(temp_table, not_found_ok=True)
'''