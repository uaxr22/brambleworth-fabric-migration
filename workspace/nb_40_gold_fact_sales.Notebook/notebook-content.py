# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "aaaaaaaa-0000-0000-0000-000000000003",
# META       "default_lakehouse_name": "LH_Gold",
# META       "default_lakehouse_workspace_id": "11111111-1111-1111-1111-111111111111",
# META       "known_lakehouses": [
# META         {
# META           "id": "aaaaaaaa-0000-0000-0000-000000000003"
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

# # 40 - Gold fact_sales
#
# **Replaces:** `dw.usp_Load_FactSales` (CTAS to `#stage` + DELETE/INSERT + watermark in `dw.EtlWatermark`).
#
# * incremental on `silver_sales_order_line._silver_loaded_at` (watermark in `LH_Bronze.ops_etl_watermark`)
# * point-in-time join to `dim_customer` (SCD2) and current `dim_product`; missing members -> `-1`
# * Delta `MERGE`: update changed lines, insert new lines, **delete cancelled lines**
# * `full_reload = True` rebuilds the whole table from silver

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

spark.conf.set("spark.sql.parquet.vorder.default", "true")
layout = fabric_layout()
result = run_gold_fact_sales(spark, layout, run_id, full_reload=bool(full_reload))
print(result)
notebookutils.notebook.exit(json.dumps(result, default=str))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
