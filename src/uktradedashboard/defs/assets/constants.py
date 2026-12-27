from pathlib import Path

#partitioned by direction
import_key = "import"
export_key = "export"

# ONS Source URLs for trade data
export_url = "https://www.ons.gov.uk/file?uri=/economy/nationalaccounts/balanceofpayments/datasets/uktradecountrybycommodityexports/current/countrybycommodityexports.xlsx"
export_file_name = 'trade_export.xlsx'

import_url = "https://www.ons.gov.uk/file?uri=/economy/nationalaccounts/balanceofpayments/datasets/uktradecountrybycommodityimports/current/countrybycommodityimports.xlsx"
import_file_name = 'trade_import.xlsx'

direction_dict = {
    import_key: [import_url, import_file_name],
    export_key: [export_url, export_file_name]
}

# Anchored to this file (src/uktradedashboard/data) so it doesn't depend on the process's working directory
data_file_path = str(Path(__file__).resolve().parents[2] / 'data')

#GCP Project ID
gcp_project_id = "uktradedashboard"

# GCS bucket and blob details
bucket_name = "lake_uktrade"
destination_blob_name = "main_ons"