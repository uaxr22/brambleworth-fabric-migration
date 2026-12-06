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

# # 10 - Bronze ingest
#
# **Replaces:** `COPY INTO stg.*` + `TRUNCATE TABLE stg.*` in `dw.usp_Run_Nightly_Load`.
#
# Reads every file under `Files/landing/erp/<entity>/` with an enforced schema, adds audit
# columns (`_ingested_at`, `_source_file`, `_run_id`), appends to `bronze_erp_<entity>` and moves the
# processed files to `Files/archive/erp/<entity>/<run_id>/`.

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

run_id = run_id or new_run_id()
layout = fabric_layout()
result = run_bronze(spark, layout, run_id, archive_fn=lambda src, dst: notebookutils.fs.mv(src, dst, True))
print(result)
notebookutils.notebook.exit(json.dumps({"run_id": run_id, **result}))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
