# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse_name": "lh_programmes"
# META     },
# META     "environment": {
# META       "environmentName": "env_lakehouse"
# META     }
# META   }
# META }

# MARKDOWN ********************

# # Bronze: land raw files
# 
# Loads new CSV files from `Files/landing` into bronze Delta tables as strings, with `_source_file`, `_ingested_at` and `_run_id`. Files already ingested are skipped.

# CELL ********************

# The `lakehouse` package comes from the env_lakehouse Environment (custom wheel built from src/).
# Quick alternative for a one-off run: upload the wheel to Files/wheels and uncomment:
# %pip install /lakehouse/default/Files/wheels/fabric_lakehouse_demo-0.1.0-py3-none-any.whl
from lakehouse.paths import default_paths
paths = default_paths()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from lakehouse import bronze

run_id = ""  # parameter: set by the pipeline (@pipeline().RunId)
import uuid
run_id = run_id or uuid.uuid4().hex
print(bronze.run(spark, paths, run_id))
mssparkutils.notebook.exit(run_id)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
