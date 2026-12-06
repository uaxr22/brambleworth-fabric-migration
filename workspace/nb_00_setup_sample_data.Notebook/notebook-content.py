# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "aaaaaaaa-0000-0000-0000-000000000001",
# META       "default_lakehouse_name": "LH_Bronze",
# META       "default_lakehouse_workspace_id": "11111111-1111-1111-1111-111111111111",
# META       "known_lakehouses": [
# META         {
# META           "id": "aaaaaaaa-0000-0000-0000-000000000001"
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

# # 00 - Generate sample ERP extracts (tutorial only)
#
# Writes fictitious Brambleworth Brands ERP extracts to `LH_Bronze/Files/landing/erp/<entity>/batch=<batch>/`
# and a simulated extract of the legacy Synapse `dw.FactSales` table to `LH_Bronze/Tables/legacy_dw_factsales`.
#
# * `batch = "day1"` - history Jan-Nov 2025 (initial load)
# * `batch = "day2"` - 1 Dec 2025 delta (SCD2 changes, updates, cancellations, duplicates, bad rows)
#
# In a real migration the landing files come from the ERP export and `legacy_dw_factsales`
# comes from `pl_01_migrate_history_from_synapse`. **Do not deploy-run this notebook in PROD.**

# PARAMETERS CELL ********************

batch = "day1"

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

layout = fabric_layout()
counts = run_generate_sample_data(spark, layout, batch)
print(counts)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
