from pathlib import Path

#partitioned by direction
import_key = "import"
export_key = "export"

# ONS Source URLs for trade data
export_url = "https://www.ons.gov.uk/file?uri=/economy/nationalaccounts/balanceofpayments/datasets/uktradecountrybycommodityexports/current/countrybycommodityexports.xlsx"
export_file_name = 'trade_export.xlsx'
export_sheet_name = '3. Monthly exports'

import_url = "https://www.ons.gov.uk/file?uri=/economy/nationalaccounts/balanceofpayments/datasets/uktradecountrybycommodityimports/current/countrybycommodityimports.xlsx"
import_file_name = 'trade_import.xlsx'
import_sheet_name = '3. Monthly imports'

direction_dict = {
    import_key: [import_url, import_file_name, import_sheet_name],
    export_key: [export_url, export_file_name, export_sheet_name]
}

# GCS bucket and blob details
bucket_name = "lake_uktrade"
destination_blob_name = "main_ons"

# Staging BigQuery dataset and table
stg_dataset = "TRADE_STAGING"
stg_trade = "TRADE"