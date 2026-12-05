# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# MARKDOWN ********************

# # Bronze: land raw files
# 
# Loads new CSV files from `Files/landing` into bronze Delta tables as strings, with `_source_file`, `_ingested_at` and `_run_id`. Files already ingested are skipped.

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

import uuid
from lakehouse import bronze

run_id = ""  # parameter: set by the pipeline (@pipeline().RunId)
run_id = run_id or uuid.uuid4().hex
print(run_id, bronze.run(spark, paths, run_id))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
