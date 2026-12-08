import os
import re
from pathlib import Path

import pandas as pd
from dotenv import load_dotenv
from google.cloud import bigquery

import datetime

import sys

import logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)


ROOT_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = ROOT_DIR / "data"

load_dotenv(ROOT_DIR / ".env")

BQ_DATASET = os.getenv("BQ_DATASET", "TRADE_STAGING")
BQ_TABLE = os.getenv("BQ_TABLE", "trade")


def read_latest_month(workbook: Path, sheet_name: str, month_input: str) -> tuple[str, pd.DataFrame]:
    frame = pd.read_excel(workbook, sheet_name=sheet_name, skiprows=3)
    frame.columns = [str(column).strip().upper() for column in frame.columns]

    # Check for commodity, country, and direction columns
    required_columns = {"COMMODITY", "COUNTRY", "DIRECTION"}
    missing = required_columns - set(frame.columns)
    if missing:
        raise ValueError(f"{workbook.name} is missing columns: {sorted(missing)}")

    # Check whether the month_input is 'latest' or a specific date
    if month_input.lower() == 'latest':
        '''Look for month columns in the format YYYYMON (e.g., 2023JAN, 2023FEB),
            by matching the column names against the MONTH_PATTERN regex
        '''
        MONTH_PATTERN = re.compile(r"^(\d{4})(JAN|FEB|MAR|APR|MAY|JUN|JUL|AUG|SEP|OCT|NOV|DEC)$")
        month_columns = [column for column in frame.columns if MONTH_PATTERN.fullmatch(column)]
        if not month_columns:
            raise ValueError(f"No YYYYMON month columns found in {workbook.name}")

        #The month is the latest month column from Excel File based on the datetime comparison
        month = max(month_columns, key=lambda column: (datetime.datetime.strptime(column, "%Y%b")))
        logger.info(f"Latest month found in {workbook.name}: {month}")
        
    else:
        # Validate the month_input format
        try:
            ori_date = datetime.datetime.strptime(month_input, "%Y-%m-%d")
            month = ori_date.strftime("%Y%b").upper()
        except ValueError:
            raise ValueError("Invalid date format. Please enter a date in YYYY-MM-DD format.")

        # Check if the month exists in the Excel file, if not raise error
        if month not in frame.columns:
            raise ValueError(f"Month {month} not found in {workbook.name}")


    
    result = frame[["COMMODITY", "COUNTRY", "DIRECTION", month]].copy()
    result = result.rename(
        columns={
            "COMMODITY": "Commodity",
            "COUNTRY": "Country",
            "DIRECTION": "Direction",
            month: "trade_value",
        }
    )
    result["trade_value"] = pd.to_numeric(result["trade_value"], errors="coerce")
    result = result.dropna(subset=["Commodity", "Country", "Direction", "trade_value"])
    result = result.drop_duplicates(subset=["Commodity", "Country", "Direction"], keep="last")
    return month, result


def update_values(client: bigquery.Client, month: str, values: pd.DataFrame) -> None:
    # month is interpolated into DDL/DML, so it must be strictly YYYYMON
    if not re.fullmatch(r"\d{4}[A-Z]{3}", month):
        raise ValueError(f"Unexpected month column name: {month}")

    table = f"{client.project}.{BQ_DATASET}.{BQ_TABLE}"
    temp_table = f"{client.project}.{BQ_DATASET}._tmp_trade_{month}"

    # Add the month column to the BigQuery table if it doesn't exist
    client.query(f"ALTER TABLE `{table}` ADD COLUMN IF NOT EXISTS `{month}` NUMERIC").result()
    logger.info(f"Executed Alter Table for column {month}.")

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
            SET `{month}` = s.trade_value
            FROM `{temp_table}` AS s
            WHERE t.Commodity = s.Commodity
              AND t.Country = s.Country
              AND t.Direction = s.Direction
        """
        job = client.query(query)
        job.result()
        logger.info(f"Updated {job.num_dml_affected_rows} rows for month {month}.")
    finally:
        client.delete_table(temp_table, not_found_ok=True)


def main(month_input, workbook, sheet) -> None:
    client = bigquery.Client(project=os.getenv("BQ_PROJECT") or None)

    workbook = DATA_DIR / workbook
    month, values = read_latest_month(workbook, sheet, month_input)
    update_values(client, month, values)
    logger.info(f"Updated {len(values)} rows in {BQ_DATASET}.{BQ_TABLE} from {workbook} for {month}.")


if __name__ == "__main__":
    # Check if the user passed any arguments
    if len(sys.argv) > 1:
        # Pass all arguments except the script name itself
        main(sys.argv[1:])
    else:
        logger.warning("No arguments were provided!")