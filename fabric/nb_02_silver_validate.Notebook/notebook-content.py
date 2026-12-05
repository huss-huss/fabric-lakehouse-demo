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

# # Silver: type, validate, de-duplicate
# 
# Casts types, runs the data-quality checks, sends failing rows to `silver_quarantine` with reasons, keeps the latest correction per business key and MERGEs into `silver_service_delivery`. Blocking checks stop the run before gold.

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

from lakehouse import silver, quality as dq

run_id = ""  # parameter
results = silver.run(spark, paths, run_id)
dq.results_df(spark, results).write.format("delta").mode("append").save(paths.table("silver", "dq_results"))
display(dq.results_df(spark, results))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
