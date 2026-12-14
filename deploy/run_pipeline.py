"""Run a Fabric item (pipeline or notebook) and wait for it - post-deployment smoke test.

Uses the Fabric REST API job scheduler:
  POST /v1/workspaces/{ws}/items/{item}/jobs/instances?jobType=Pipeline|RunNotebook
  GET  <Location header>  until status is Completed / Failed / Cancelled

  python deploy/run_pipeline.py --workspace-id <guid> --item nb_00_setup_sample_data \
      --type Notebook --param batch=day1
  python deploy/run_pipeline.py --workspace-id <guid> --item pl_10_nightly_medallion \
      --param run_reconciliation=true --timeout-min 60
"""

import argparse
import json
import sys
import time

import requests

from deploy_auth import credential

API = "https://api.fabric.microsoft.com/v1"
SCOPE = "https://api.fabric.microsoft.com/.default"
JOB_TYPES = {"DataPipeline": "Pipeline", "Notebook": "RunNotebook"}


def _parse_param(raw: str):
    key, value = raw.split("=", 1)
    if value.lower() in ("true", "false"):
        return key, value.lower() == "true"
    return key, value


def _body(item_type: str, params: dict) -> dict:
    if item_type == "Notebook":
        typed = {k: {"value": v, "type": "bool" if isinstance(v, bool) else "string"} for k, v in params.items()}
        return {"executionData": {"parameters": typed}}
    return {"executionData": {"parameters": params}}


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--workspace-id", required=True)
    ap.add_argument("--item", "--pipeline", dest="item", required=True)
    ap.add_argument("--type", default="DataPipeline", choices=sorted(JOB_TYPES))
    ap.add_argument("--param", action="append", default=[])
    ap.add_argument("--timeout-min", type=int, default=60)
    args = ap.parse_args()

    token = credential().get_token(SCOPE).token
    h = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}

    items = requests.get(f"{API}/workspaces/{args.workspace_id}/items?type={args.type}", headers=h, timeout=60)
    items.raise_for_status()
    match = [i for i in items.json()["value"] if i["displayName"] == args.item]
    if not match:
        print(f"{args.type} {args.item} not found")
        return 1
    params = dict(_parse_param(p) for p in args.param)
    r = requests.post(
        f"{API}/workspaces/{args.workspace_id}/items/{match[0]['id']}/jobs/instances?jobType={JOB_TYPES[args.type]}",
        headers=h,
        data=json.dumps(_body(args.type, params)),
        timeout=60,
    )
    r.raise_for_status()
    location = r.headers["Location"]
    print(f"Started {args.type} {args.item}")
    deadline = time.time() + args.timeout_min * 60
    while time.time() < deadline:
        time.sleep(30)
        s = requests.get(location, headers=h, timeout=60).json()
        status = s.get("status")
        print(f"status={status}")
        if status in ("Completed", "Failed", "Cancelled", "Deduped"):
            if status != "Completed":
                print(json.dumps(s.get("failureReason"), indent=2))
            return 0 if status == "Completed" else 1
    print(f"Timed out waiting for {args.item}")
    return 1


if __name__ == "__main__":
    sys.exit(main())
