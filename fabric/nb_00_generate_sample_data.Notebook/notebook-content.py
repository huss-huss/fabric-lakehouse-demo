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

# # Generate sample source files
# 
# Writes 12 months of synthetic, aggregate clinic reports (with deliberate data problems) into `Files/landing`. Skip this in a real deployment: partner extracts land there instead.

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

from lakehouse.generate import generate

months = 12  # parameter
print(generate(paths.landing, months=months), "rows written to", paths.landing)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
