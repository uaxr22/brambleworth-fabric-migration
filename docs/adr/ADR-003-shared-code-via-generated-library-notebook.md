# ADR-003 · Shared code through a generated library notebook

**Status:** Accepted · **Date:** 2026-01-20

## Context
Notebooks need shared logic. The options are:

* (a) copy and paste between notebooks
* (b) build a wheel and install it in a Fabric **Environment**
* (c) use `%run` on a shared notebook

Copy and paste can't be tested. A wheel needs an extra deploy step and Environment publishing, which is slow (several minutes), and makes the Spark session start slower.

## Decision
`src/bwb_fabric` is a normal Python package and the **single source of truth**. `scripts/build_lib_notebook.py` concatenates its modules into `workspace/nb_lib_bwb.Notebook`. The script checks that no top-level names clash and strips imports within the package. Consumer notebooks run `%run nb_lib_bwb`. CI fails if the generated notebook is stale and checks that its cells run.

## Consequences
* ✅ Fully unit-tested logic, simple deployment (it's just a notebook), and session start-up is unaffected.
* ❌ Module-level names must be unique across modules; the build enforces this.
* ❌ Nobody may edit `nb_lib_bwb` in the Fabric UI; its header says so, and the next deploy would overwrite any edits.
* Move to option (b) if the library grows past about 5k lines or other teams start consuming it.
