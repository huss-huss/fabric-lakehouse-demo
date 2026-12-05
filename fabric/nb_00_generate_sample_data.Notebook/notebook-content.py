# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# MARKDOWN ********************

# # Generate sample source files
# 
# Writes 12 months of synthetic, aggregate clinic reports (with deliberate data problems) into `Files/landing`. Skip this in a real deployment: partner extracts land there instead.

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

from lakehouse.generate import generate

months = 12  # parameter
print(generate(paths.fs_landing, months=months), "rows written to", paths.fs_landing)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
