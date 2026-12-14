# 05 · CI/CD and Git workflow

## 1. Branching model (trunk-based)

```mermaid
gitGraph
  commit id: "main"
  branch feature/wave2-fact-sales
  checkout feature/wave2-fact-sales
  commit id: "convert usp_Load_FactSales"
  commit id: "tests + regen nb_lib"
  checkout main
  merge feature/wave2-fact-sales id: "PR #12 (CI green, 1 review)"
  commit id: "CD: DEV → TEST → PROD"
```

* `main` is always deployable and protected. Changes reach it only through a PR with green CI and at least 1 review.
* Developers work on short-lived `feature/*` branches. Each developer can connect a **personal Fabric workspace** to their feature branch with Fabric Git integration (Git folder: `workspace`), so notebook edits made in the Fabric UI are committed back to the branch.
* **Hotfix:** create a branch from `main`, open a PR, and the same pipeline runs. There is no separate hotfix route into PROD.

## 2. What is in Git

| Path | Edited where | Notes |
|---|---|---|
| `src/bwb_fabric/**` | VS Code | Source of truth for all logic |
| `workspace/nb_lib_bwb.Notebook` | **Generated** | `python scripts/build_lib_notebook.py`; CI fails if it's stale |
| `workspace/nb_*.Notebook` | Fabric UI (synced) or VS Code | Thin wrappers: parameters plus one `run_*` call |
| `workspace/*.DataPipeline` | Fabric UI (synced) | |
| `workspace/*.Lakehouse` | Rarely | Definition only. **Data is never in Git.** |
| `workspace/parameter.yml` | VS Code | Environment-specific ID replacement |

## 3. CI (`.github/workflows/ci.yml`): runs on every PR

| Job | Checks |
|---|---|
| Lint + validate | `ruff check`, `ruff format --check`, `build_lib_notebook.py --check`, `validate_fabric_items.py`. The validator checks `.platform` type and name, unique logical IDs, that notebook cells compile, `%run nb_lib_bwb` usage, pipeline `dependsOn` and notebook references, and that `parameter.yml` covers every environment. |
| PySpark tests (parquet) | Unit tests and the end-to-end day 1 / day 2 parity test |
| PySpark tests (delta) | The same suite on real Delta Lake 3.2 (the Fabric Runtime 1.3 versions), which exercises `MERGE` |

## 4. CD (`.github/workflows/cd.yml`): runs on merge to `main`

```
ci  ─►  test (approval, then smoke: nb_00 day1 + pl_10 + reconciliation)  ─►  prod (approval, main only)

DEV is not a CD target: BWB-DE-DEV is connected to `main` with Fabric Git integration and
already tracks it (Source control > Update all).
```

* Each stage calls `_deploy.yml`, which logs in to Azure with **OIDC** (no stored secret), runs `deploy/deploy.py` (fabric-cicd `publish_all_items` then `unpublish_all_orphan_items`, never deleting `LH_*`), and optionally runs `deploy/run_pipeline.py`.
* `concurrency: fabric-deploy` means two deployments never overlap.
* PROD excludes `nb_00_setup_sample_data`.

### One-time setup

See [Lab 9](03-hands-on-guide.md#lab-9--set-up-cicd-dev--test--prod) for click-by-click steps. In summary:

| Item | Value |
|---|---|
| Entra app | `sp-bwb-fabric-deploy`, with federated credentials for subjects `repo:<owner>@<owner_id>/<repo>@<repo_id>:environment:dev`, `…:test` and `…:prod` (GitHub's immutable-ID subject format) |
| Tenant setting | *Service principals can use Fabric APIs* enabled for a group containing the app |
| Workspace role | The app is Admin (or Member) on each workspace |
| GitHub Environment variables | `FABRIC_WORKSPACE_ID`, `AZURE_CLIENT_ID`, `AZURE_TENANT_ID` |
| Optional secret | `AZURE_CLIENT_SECRET`, only if you can't use OIDC (`deploy_auth.py` picks it up) |

### Branch protection on `main`

| Setting | Value | Why |
|---|---|---|
| Require a pull request before merging | On, **0 approvals** | Solo maintainer: GitHub does not let you approve your own PR. Raise to 1+ once the internal team joins. |
| Required status checks | `Lint + validate Fabric items`, `PySpark tests (parquet)`, `PySpark tests (delta)` | These are the names CI reports **on pull requests**. Don't pick the `ci / …` names: those come from CD's reusable-workflow call and never appear on a PR, so the merge would wait forever. |
| Force pushes / deletions | Blocked | Protects history that DEV's Git sync and CD depend on. |
| Allow bypass for admins | On | Fabric Git integration commits from the DEV workspace push to `main` as the connected user. |

## 5. Rollback

| Scenario | Action |
|---|---|
| Bad code reached PROD | `git revert <sha>`, open a PR, merge. CD redeploys the previous definitions. Item definitions are cheap to redeploy. |
| Bad data written by a bad run | Delta time travel, for example `RESTORE TABLE delta.\`<path>\` TO VERSION AS OF <n>` (in a notebook, via `spark.sql`), for each affected Gold or Silver table, then reset `ops_etl_watermark` to the matching value |
| Rebuild Gold from Silver | Run `pl_10` with `full_reload = true` |
| Rebuild everything from Bronze | Bronze is append-only, so truncate Silver and Gold and run with `full_reload = true` |

## 6. Versioning

Bump `src/bwb_fabric/__init__.py:__version__` (semantic versioning) for any library change. The version appears in the `nb_lib_bwb` header so you can see which library a workspace is running. Tag releases (`v1.2.0`) when they're deployed to PROD.
