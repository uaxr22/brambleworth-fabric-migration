"""Static validation of the Fabric items in ./workspace (runs in CI, no Fabric access needed).

Checks:
  * every <name>.<Type> folder has a valid .platform whose type/displayName match the folder
  * logicalIds are unique GUIDs
  * notebooks: Fabric source header, every code cell compiles, consumers %run nb_lib_bwb
  * notebooks carry no default lakehouse (Git sync can't rebind it)
  * pipelines: lakehouse references are logicalIds of Lakehouses in this repo
    (Fabric Git sync fails with "Missing Dependencies" otherwise)
  * pipelines: valid JSON, dependsOn targets exist, notebookId references resolve to repo items
  * parameter.yml: every find_replace entry defines DEV, TEST and PROD
"""

import json
import re
import sys
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1] / "workspace"
GUID = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$", re.I)
ENVS = {"DEV", "TEST", "PROD"}
errors: list = []


def err(msg: str) -> None:
    errors.append(msg)


def notebook_code_cells(text: str) -> list:
    cells, cur, in_code = [], [], False
    for line in text.splitlines():
        if line.startswith("# CELL ****") or line.startswith("# PARAMETERS CELL ****"):
            in_code, cur = True, []
            continue
        if line.startswith("# METADATA ****") or line.startswith("# MARKDOWN ****"):
            if in_code:
                cells.append("\n".join(cur))
            in_code = False
            continue
        if in_code:
            cur.append(line)
    return cells


def walk_activities(acts):
    for a in acts:
        yield a
        tp = a.get("typeProperties", {})
        for key in ("activities", "ifTrueActivities", "ifFalseActivities"):
            yield from walk_activities(tp.get(key, []))


def main() -> int:
    logical_ids = {}
    items = [p for p in ROOT.iterdir() if p.is_dir() and "." in p.name]
    for item in items:
        name, item_type = item.name.rsplit(".", 1)
        plat = item / ".platform"
        if not plat.exists():
            err(f"{item.name}: missing .platform")
            continue
        meta = json.loads(plat.read_text())
        if meta["metadata"]["type"] != item_type:
            err(f"{item.name}: type mismatch {meta['metadata']['type']}")
        if meta["metadata"]["displayName"] != name:
            err(f"{item.name}: displayName mismatch")
        lid = meta["config"]["logicalId"]
        if not GUID.match(lid):
            err(f"{item.name}: logicalId is not a GUID")
        if lid in logical_ids:
            err(f"{item.name}: duplicate logicalId with {logical_ids[lid]}")
        logical_ids[lid] = item.name

    for item in items:
        name, item_type = item.name.rsplit(".", 1)
        if item_type == "Notebook":
            text = (item / "notebook-content.py").read_text()
            if not text.startswith("# Fabric notebook source"):
                err(f"{item.name}: missing Fabric header")
            for i, cell in enumerate(notebook_code_cells(text)):
                code = "\n".join("pass  # magic" if ln.lstrip().startswith("%") else ln for ln in cell.splitlines())
                try:
                    compile(code, f"{item.name}[cell {i}]", "exec")
                except SyntaxError as exc:
                    err(f"{item.name}: cell {i} does not compile: {exc}")
            # Git sync does not rebind a notebook's default lakehouse, so none may be committed;
            # code resolves lakehouse paths at runtime via fabric_layout().
            if "default_lakehouse" in text:
                err(f"{item.name}: commit notebooks without a default lakehouse (see parameter.yml)")
            if name != "nb_lib_bwb" and "%run nb_lib_bwb" not in text:
                err(f"{item.name}: does not %run nb_lib_bwb")
        elif item_type == "DataPipeline":
            content = json.loads((item / "pipeline-content.json").read_text())
            acts = list(walk_activities(content["properties"]["activities"]))
            names = {a["name"] for a in acts}
            for a in acts:
                for dep in a.get("dependsOn", []):
                    if dep["activity"] not in names:
                        err(f"{item.name}: '{a['name']}' depends on unknown '{dep['activity']}'")
                lh = (
                    a.get("typeProperties", {})
                    .get("sink", {})
                    .get("datasetSettings", {})
                    .get("linkedService", {})
                    .get("properties", {})
                    .get("typeProperties", {})
                    .get("artifactId")
                )
                if lh and logical_ids.get(lh, "").split(".")[-1] != "Lakehouse":
                    err(f"{item.name}: '{a['name']}' sink lakehouse {lh} is not a Lakehouse logicalId in this repo")
                nb_id = a.get("typeProperties", {}).get("notebookId")
                if nb_id and nb_id not in logical_ids:
                    err(f"{item.name}: '{a['name']}' references unknown notebook {nb_id}")

    params = yaml.safe_load((ROOT / "parameter.yml").read_text())
    for entry in params.get("find_replace", []):
        missing = ENVS - set(entry["replace_value"])
        if missing:
            err(f"parameter.yml: {entry['find_value']} missing envs {missing}")

    for e in errors:
        print(f"ERROR: {e}")
    print(f"Validated {len(items)} items: {'FAILED' if errors else 'OK'}")
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
