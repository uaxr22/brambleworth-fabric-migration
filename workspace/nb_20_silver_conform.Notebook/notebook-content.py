# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "fe9bd22a-6230-5179-91a8-f75c41d67c75",
# META       "default_lakehouse_name": "LH_Silver",
# META       "default_lakehouse_workspace_id": "00000000-0000-0000-0000-000000000000",
# META       "known_lakehouses": [
# META         {
# META           "id": "fe9bd22a-6230-5179-91a8-f75c41d67c75"
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

# # 20 - Silver conform
#
# **Replaces:** `stg.vw_Customer_Clean`, `stg.vw_Product_Clean` and the staging/dedupe block of `dw.usp_Load_FactSales`.
#
# * normalises business keys (UPPER/TRIM - Spark comparisons are case-sensitive, Synapse collation was not)
# * keeps the latest version per key (`ROW_NUMBER()` -> `Window` + `row_number`)
# * applies named data-quality rules; failing rows go to `silver_sales_order_line_quarantine`
# * upserts into current-state silver tables with Delta `MERGE`

# PARAMETERS CELL ********************

run_id = ""
full_reload = False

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

import json
import notebookutils

layout = fabric_layout()
result = run_silver(spark, layout, run_id, full_reload=bool(full_reload))
print(result)
notebookutils.notebook.exit(json.dumps(result, default=str))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Inspect quarantine for this run (interactive use)
if result.get("quarantined"):
    display(read_table(spark, layout, "silver", "silver_sales_order_line_quarantine").where(F.col("_run_id") == run_id))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
