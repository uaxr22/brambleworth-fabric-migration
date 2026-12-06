## What changed
<!-- Which legacy object(s) does this convert / which wave? Link to migration/inventory/object_inventory.csv row -->

## Checklist
- [ ] Logic lives in `src/bwb_fabric/` with unit tests; notebook only calls a `run_*` job
- [ ] `python scripts/build_lib_notebook.py` run (CI fails if `nb_lib_bwb` is stale)
- [ ] New/changed T-SQL behaviour documented in `docs/04-tsql-to-pyspark-conversion-playbook.md`
- [ ] Reconciliation evidence attached for migrated tables (ops_reconciliation screenshot / query)
- [ ] No GUIDs, secrets or connection strings in notebook code (use `parameter.yml`)
