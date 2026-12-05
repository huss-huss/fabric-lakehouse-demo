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

# # Gold: star schema for Power BI
# 
# Builds dimensions, the fact table, a monthly KPI aggregate and the RLS user-access table. The semantic model reads these through Direct Lake.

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

from lakehouse import gold, quality as dq

run_id = ""  # parameter
results = gold.run(spark, paths, run_id)
dq.results_df(spark, results).write.format("delta").mode("append").save(paths.table("silver", "dq_results"))
spark.sql("OPTIMIZE delta.`%s`" % paths.table("gold", "fact_service_delivery"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
