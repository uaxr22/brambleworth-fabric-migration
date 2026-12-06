"""Generate the ``nb_lib_bwb`` Fabric notebook from ``src/bwb_fabric``.

Why: the transformation library is unit tested as a normal Python package, but
Fabric notebooks share code most simply via ``%run nb_lib_bwb``. This script
concatenates the package modules (dependency order) into one notebook so there
is a single source of truth. CI fails if the committed notebook is stale.

Usage:
    python scripts/build_lib_notebook.py          # write the notebook
    python scripts/build_lib_notebook.py --check  # exit 1 if out of date
"""

import ast
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PKG = ROOT / "src" / "bwb_fabric"
ITEM_DIR = ROOT / "workspace" / "nb_lib_bwb.Notebook"
LOGICAL_ID = "5e1f2a3b-0000-4000-8000-00000000b0b0"

MODULE_ORDER = [
    "config",
    "schemas",
    "storage",
    "quality",
    "bronze",
    "silver",
    "dimensions",
    "facts",
    "aggregates",
    "reconciliation",
    "sample_data",
    "jobs",
]

HEADER = "# Fabric notebook source\n\n"
SEP = "# METADATA ********************\n\n"


def meta_block(obj: dict) -> str:
    lines = json.dumps(obj, indent=2).splitlines()
    return "".join(f"# META {ln}\n" for ln in lines)


def render_notebook(cells: list, default_lakehouse: dict | None = None) -> str:
    """cells: list of (kind, text) with kind in {'markdown', 'code', 'parameters'}."""
    nb_meta = {"kernel_info": {"name": "synapse_pyspark"}, "dependencies": {}}
    if default_lakehouse:
        nb_meta["dependencies"]["lakehouse"] = default_lakehouse
    out = [HEADER, SEP, meta_block(nb_meta), "\n"]
    code_meta = meta_block({"language": "python", "language_group": "synapse_pyspark"})
    for kind, text in cells:
        text = text.strip("\n")
        if kind == "markdown":
            out.append("# MARKDOWN ********************\n\n")
            out.append("".join(f"# {ln}".rstrip() + "\n" for ln in text.splitlines()))
            out.append("\n")
            continue
        marker = "# PARAMETERS CELL ********************" if kind == "parameters" else "# CELL ********************"
        out.append(f"{marker}\n\n{text}\n\n{SEP}{code_meta}\n")
    return "".join(out).rstrip("\n") + "\n"


def platform_file(display_name: str, item_type: str, logical_id: str, description: str = "") -> str:
    data = {
        "$schema": "https://developer.microsoft.com/json-schemas/fabric/gitIntegration/platformProperties/2.0.0/schema.json",
        "metadata": {"type": item_type, "displayName": display_name, "description": description},
        "config": {"version": "2.0", "logicalId": logical_id},
    }
    return json.dumps(data, indent=2) + "\n"


def _strip_internal_imports(source: str) -> str:
    out, skipping = [], False
    for line in source.splitlines():
        if skipping:
            if line.strip().endswith(")"):
                skipping = False
            continue
        if line.startswith("from bwb_fabric"):
            if line.rstrip().endswith("("):
                skipping = True
            continue
        out.append(line)
    return "\n".join(out).strip("\n")


def _check_no_name_clashes() -> None:
    seen = {}
    for mod in MODULE_ORDER:
        tree = ast.parse((PKG / f"{mod}.py").read_text())
        for node in tree.body:
            names = []
            if isinstance(node, (ast.FunctionDef, ast.ClassDef)):
                names = [node.name]
            elif isinstance(node, ast.Assign):
                names = [t.id for t in node.targets if isinstance(t, ast.Name)]
            for n in names:
                if n in seen and seen[n] != mod:
                    raise SystemExit(f"Name clash: '{n}' defined in {seen[n]} and {mod}")
                seen[n] = mod


def build() -> dict:
    _check_no_name_clashes()
    version = ast.literal_eval(
        next(
            ln.split("=", 1)[1] for ln in (PKG / "__init__.py").read_text().splitlines() if ln.startswith("__version__")
        )
    )
    cells = [
        (
            "markdown",
            f"# nb_lib_bwb - shared library (v{version})\n\n"
            "**GENERATED FILE - DO NOT EDIT IN FABRIC.** Source: `src/bwb_fabric/` in Git.\n"
            "Regenerate with `python scripts/build_lib_notebook.py`.\n\n"
            "Use from other notebooks with `%run nb_lib_bwb`.",
        )
    ]
    for mod in MODULE_ORDER:
        body = _strip_internal_imports((PKG / f"{mod}.py").read_text())
        cells.append(("code", f"# ---- bwb_fabric.{mod} ----\n{body}"))
    return {
        "notebook-content.py": render_notebook(cells),
        ".platform": platform_file("nb_lib_bwb", "Notebook", LOGICAL_ID, "Generated shared library - do not edit"),
    }


def main() -> int:
    files = build()
    if "--check" in sys.argv:
        stale = [n for n, c in files.items() if not (ITEM_DIR / n).exists() or (ITEM_DIR / n).read_text() != c]
        if stale:
            print(f"nb_lib_bwb is out of date ({stale}). Run: python scripts/build_lib_notebook.py")
            return 1
        print("nb_lib_bwb is up to date")
        return 0
    ITEM_DIR.mkdir(parents=True, exist_ok=True)
    for name, content in files.items():
        (ITEM_DIR / name).write_text(content)
    print(f"Wrote {ITEM_DIR}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
