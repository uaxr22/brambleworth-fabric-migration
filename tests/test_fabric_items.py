"""Guards on the deployable Fabric items."""

import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def _run(script, *args):
    return subprocess.run(
        [sys.executable, str(ROOT / "scripts" / script), *args], capture_output=True, text=True, check=False
    )


def test_lib_notebook_is_in_sync_with_package():
    res = _run("build_lib_notebook.py", "--check")
    assert res.returncode == 0, res.stdout + res.stderr


def test_lib_notebook_executes_and_exposes_jobs():
    sys.path.insert(0, str(ROOT / "scripts"))
    from validate_fabric_items import notebook_code_cells

    text = (ROOT / "workspace" / "nb_lib_bwb.Notebook" / "notebook-content.py").read_text()
    namespace: dict = {}
    for cell in notebook_code_cells(text):
        exec(compile(cell, "nb_lib_bwb", "exec"), namespace)  # noqa: S102
    for name in (
        "fabric_layout",
        "run_bronze",
        "run_silver",
        "run_gold_dimensions",
        "run_gold_fact_sales",
        "run_gold_sales_summary",
        "run_reconciliation",
        "read_table",
        "table_exists",
    ):
        assert callable(namespace.get(name)), name


def test_fabric_items_are_valid():
    res = _run("validate_fabric_items.py")
    assert res.returncode == 0, res.stdout + res.stderr
