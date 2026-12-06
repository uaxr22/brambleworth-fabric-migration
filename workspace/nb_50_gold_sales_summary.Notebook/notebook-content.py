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

# # 50 - Gold weekly sales summary
#
# **Replaces:** `dw.usp_Build_SalesSummaryWeekly` and view `dw.vw_RetailerSalesPerformance`.
#
# Window functions (`AVG ... ROWS BETWEEN 3 PRECEDING`, `LAG`, `DENSE_RANK`) map 1:1 to `pyspark.sql.Window`.

# PARAMETERS CELL ********************

run_id = ""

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
result = run_gold_sales_summary(spark, layout, run_id)
print(result)
notebookutils.notebook.exit(json.dumps(result))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
