import os
from typing import Optional

import dagster as dg
from dagster_gcp.gcs import GCSResource
from dagster_gcp import BigQueryResource
from uktradedashboard.defs.assets import constants

@dg.definitions
def resources():
    return dg.Definitions(resources={
        "gcs": GCSResource(project=constants.gcp_project_id),
        "bigquery_resource": BigQueryResource(project=constants.gcp_project_id),
    })