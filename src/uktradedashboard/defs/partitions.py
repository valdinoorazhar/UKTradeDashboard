import dagster as dg
from uktradedashboard.defs.assets import constants

#Define monthly partition 

monthly_partitions = dg.MonthlyPartitionsDefinition(
    start_date="2017-01-01",
    timezone="Europe/London",
)

direction_partitions = dg.StaticPartitionsDefinition([constants.import_key, constants.export_key])

staging_partition = dg.MultiPartitionsDefinition({
    "direction": direction_partitions,
    "month": monthly_partitions,
})