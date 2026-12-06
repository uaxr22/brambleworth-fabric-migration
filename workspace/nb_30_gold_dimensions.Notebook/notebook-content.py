# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "ddae16d3-ab2f-5e1c-8b10-8d6b72ab2949",
# META       "default_lakehouse_name": "LH_Gold",
# META       "default_lakehouse_workspace_id": "00000000-0000-0000-0000-000000000000",
# META       "known_lakehouses": [
# META         {
# META           "id": "ddae16d3-ab2f-5e1c-8b10-8d6b72ab2949"
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

# # 30 - Gold dimensions
#
# **Replaces:** `dw.usp_Load_DimDate` (WHILE loop), `dw.usp_Load_DimCustomer` (SCD2 UPDATE+INSERT),
# `dw.usp_Load_DimProduct` (SCD1 UPDATE FROM + INSERT WHERE NOT EXISTS).
#
# Dimensions are rebuilt as a DataFrame and atomically overwritten (Delta keeps prior versions -
# use `DESCRIBE HISTORY` / time travel for audit). Surrogate keys are stable; `-1` is the Unknown member.

# PARAMETERS CELL ********************

run_id = ""
load_date = ""  # yyyy-MM-dd; defaults to today (UTC)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

%run nb_lib_bwb

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import datetime as dt
import json
import notebookutils

spark.conf.set("spark.sql.parquet.vorder.default", "true")  # read-optimised for Direct Lake
layout = fabric_layout()
load_date = load_date or dt.datetime.now(dt.timezone.utc).date().isoformat()
result = run_gold_dimensions(spark, layout, run_id, load_date)
print(result)
notebookutils.notebook.exit(json.dumps(result))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
