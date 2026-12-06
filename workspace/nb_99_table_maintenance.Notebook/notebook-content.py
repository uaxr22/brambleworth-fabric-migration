# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# MARKDOWN ********************

# # 99 - Table maintenance (weekly)
#
# **Replaces:** `ALTER INDEX ALL ... REBUILD` and `UPDATE STATISTICS` jobs on the dedicated pool.
#
# Compacts small files (V-Order applied) and removes unreferenced files older than the retention period.
# Keep retention >= 7 days so time travel and concurrent readers are safe.

# PARAMETERS CELL ********************

retention_hours = 168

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

from delta.tables import DeltaTable

layout = fabric_layout()
tables = {
    "bronze": ["bronze_erp_customers", "bronze_erp_products", "bronze_erp_sales_order_lines", "ops_run_log"],
    "silver": ["silver_customer", "silver_product", "silver_sales_order_line"],
    "gold": ["dim_customer", "dim_product", "dim_date", "fact_sales", "agg_sales_weekly"],
}
for layer, names in tables.items():
    for name in names:
        if not table_exists(spark, layout, layer, name):
            continue
        dt_ = DeltaTable.forPath(spark, layout.table(layer, name))
        dt_.optimize().executeCompaction()
        dt_.vacuum(int(retention_hours))
        print(f"maintained {layer}.{name}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
