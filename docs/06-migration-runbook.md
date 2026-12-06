# 06 · Migration plan, parallel run and cut-over

## 1. Timeline (contract of about 20 weeks)

| Weeks | Phase | Exit criteria |
|---|---|---|
| 1–2 | **Discover:** inventory, dependency map, consumer list, environments, CI/CD skeleton | `object_inventory.csv` agreed; DEV/TEST/PROD workspaces deploy from `main` |
| 3–5 | **Wave 0–1:** Bronze ingestion, dimensions, historical copy (`pl_01`) | `dim_*` reconcile with `legacy_dw_dim*` (counts, current members, SCD2 versions) |
| 6–9 | **Wave 2:** `fact_sales`, DQ, watermark, nightly pipeline in TEST | Nightly TEST runs green for 10 days; reconciliation `MATCH` for all historical months |
| 10–12 | **Wave 3:** aggregates, views, semantic model, report rebinding | UAT sign-off by Commercial Finance and Category teams |
| 13–16 | **Parallel run in PROD:** both platforms load nightly; `nb_90` gates every run | **Two consecutive clean month-ends** reconciled and signed off by Finance |
| 17 | **Cut-over** | See section 3 |
| 18–20 | **Hypercare and handover:** pair with the internal team, run the runbooks, decommission Synapse | See [07](07-handover-and-standards.md) |

## 2. Parallel-run rules

* The ERP lands each extract in **both** ADLS (legacy) and `LH_Bronze/Files/landing` (Fabric). An ADF Copy can do this, or so can a OneLake shortcut over the same container with a copy into landing.
* `pl_01` refreshes `legacy_dw_factsales` after the legacy nightly finishes. Then `pl_10` runs with `run_reconciliation = true`.
* Any `MISMATCH` blocks the run. The on-call engineer investigates the same day, and every difference is logged in an issue with its root cause (Fabric bug, legacy bug, or agreed improvement).

## 3. Cut-over checklist

- [ ] Final month-end reconciled and signed off (attach `ops_reconciliation` extract)
- [ ] All reports in the consumer list are rebound to `SM_BWB_Sales` and UAT-approved
- [ ] PROD schedule enabled for `pl_10` (02:00) and `nb_99` (Sunday 04:00)
- [ ] Alerts tested by forcing a failure in TEST
- [ ] Legacy ADF trigger **disabled**, not deleted
- [ ] Synapse pool **paused**. Keep it for 30 days as a fallback, then take a final restore point and delete it.
- [ ] `run_reconciliation` default set to `false` in `pl_10` (there is no legacy any more)
- [ ] Comms sent: new report links and support contacts

## 4. Fallback

Until Synapse is deleted, the fallback is to resume the pool, re-enable the ADF trigger and repoint reports to the legacy dataset. Bronze keeps landing files, so Fabric can catch up after the issue is fixed by running `pl_10` (watermarks make it incremental).

## 5. RAID (top items)

| Type | Item | Mitigation |
|---|---|---|
| Risk | Hidden consumers of Synapse (Excel, ad-hoc SQL) | Inventory query 4 run weekly; expose the SQL analytics endpoint with familiar table names |
| Risk | Logic differences in rarely-hit branches | Reconciliation plus edge-case unit tests; two month-ends in parallel |
| Risk | Capacity throttling during the copy and the nightly run | Run `pl_01` slices outside the nightly window; monitor with the Capacity Metrics app |
| Assumption | ERP extract format unchanged during the project | Schema enforced (`FAILFAST`), so a change is detected on the first run |
| Issue | The legacy watermark skips late rows | Fixed in Fabric (`_silver_loaded_at`); agreed with Finance as an accepted difference |
| Dependency | Tenant admin must enable service-principal API access | Raised in week 1 |
