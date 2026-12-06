# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# MARKDOWN ********************

# # 90 - Reconciliation (migration sign-off)
#
# Compares monthly row counts, quantities and net sales between the extract of the legacy Synapse
# `dw.FactSales` (`LH_Bronze.legacy_dw_factsales`) and `LH_Gold.fact_sales`. Results are appended
# to `LH_Bronze.ops_reconciliation`. The notebook **fails** (and therefore the pipeline fails) when any
# month differs by more than GBP 0.01, unless `fail_on_mismatch = False`.
#
# Run during parallel-run; disable in the pipeline after decommissioning Synapse.

# PARAMETERS CELL ********************

run_id = ""
fail_on_mismatch = True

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
rec = run_reconciliation(spark, layout, run_id, fail_on_mismatch=False)
display(rec)
bad = rec.where("status <> 'MATCH'").count()
if bad and bool(fail_on_mismatch):
    raise AssertionError(f"{bad} month(s) failed reconciliation - see ops_reconciliation")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
