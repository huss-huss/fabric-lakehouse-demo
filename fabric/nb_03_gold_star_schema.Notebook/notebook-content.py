# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# MARKDOWN ********************

# # Gold: star schema for Power BI
# 
# Builds dimensions, the fact table, a monthly KPI aggregate and the RLS user-access table. The semantic model reads these through Direct Lake.

# CELL ********************

# Install the `lakehouse` package (wheel built with `uv build`, uploaded to the lakehouse at Files/wheels).
# Only the driver needs it: the pipeline uses Spark built-ins, no Python UDFs.
import glob, subprocess, sys
wheel = sorted(glob.glob("/lakehouse/default/Files/wheels/fabric_lakehouse_demo-*.whl"))[-1]
subprocess.check_call([sys.executable, "-m", "pip", "install", "-q", "--force-reinstall", "--no-deps", wheel])

from lakehouse.paths import default_paths
paths = default_paths()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from lakehouse.bronze import latest_run_id

run_id = ""  # parameter: set by the pipeline (@pipeline().RunId)
run_id = run_id or latest_run_id(spark, paths)
print("run_id:", run_id)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from lakehouse import gold, quality as dq

results = gold.run(spark, paths, run_id)
res = dq.results_df(spark, results)
res.write.format("delta").mode("append").save(paths.table("silver", "dq_results"))
display(res)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
