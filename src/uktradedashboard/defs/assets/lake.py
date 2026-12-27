import dagster as dg
import logging
from pathlib import Path
import requests
import io
from uktradedashboard.defs.assets import constants
from uktradedashboard.defs.partitions import direction_partitions
from dagster_gcp.gcs import GCSResource


logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)


@dg.asset(partitions_def=direction_partitions)
def download_xlsx(context, gcs: GCSResource):
    """Downloads an XLSX file from a URL and streams it directly to GCS."""

    direction_key = context.partition_key

    url = constants.direction_dict[direction_key][0]
    file_name = constants.direction_dict[direction_key][1]
    
    # 1. Download the file from the web
    # Adding a User-Agent header prevents 403 Forbidden errors from sites like ONS/gov portals
    headers = {"User-Agent": "Mozilla/5.0"}
    logger.info("Establishing user agent")
    response = requests.get(url, headers=headers, timeout=30)
    logger.info(f"Downloading {direction_key} file from URL: {url}")
    response.raise_for_status()  # Raises an error for bad HTTP status codes (4xx or 5xx)

    # 2. Load content into an in-memory binary stream
    file_stream = io.BytesIO(response.content)
    logger.info(f"Loaded {direction_key} file into in-memory stream")

    # 3. Initialize the GCS client and upload
    storage_client = gcs.get_client()
    logger.info("Connect to Google Cloud Storage Client")
    bucket = storage_client.bucket(constants.bucket_name)
    blob = bucket.blob(f"{constants.destination_blob_name}/{file_name}")

    # Specify the correct MIME type for .xlsx files
    content_type = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"

    blob.upload_from_file(file_stream, content_type=content_type)
    logger.info(f"Successfully uploaded {url} to gs://{constants.bucket_name}/{constants.destination_blob_name}")

'''
@dg.asset
def export_xlsx() -> None:
    download_xlsx(constants.export_url, constants.export_file_name, constants.data_file_path)

@dg.asset
def import_xlsx() -> None:
    download_xlsx(constants.import_url, constants.import_file_name, constants.data_file_path)
'''