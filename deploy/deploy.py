"""Deploy the Fabric items in ./workspace to a target workspace with fabric-cicd.

Authentication (first match wins):
  1. AZURE_CLIENT_ID + AZURE_TENANT_ID + AZURE_CLIENT_SECRET -> ClientSecretCredential
  2. otherwise AzureCliCredential (GitHub Actions: azure/login with OIDC; locally: `az login`)

Examples:
  python deploy/deploy.py --environment DEV --workspace-id <guid>
  python deploy/deploy.py --environment PROD --workspace-id <guid> --exclude "^nb_00_.*"
"""

import argparse
import sys
from pathlib import Path

from fabric_cicd import FabricWorkspace, publish_all_items, unpublish_all_orphan_items

from deploy_auth import credential

REPO_DIR = Path(__file__).resolve().parents[1] / "workspace"
ITEM_TYPES = ["Lakehouse", "Notebook", "DataPipeline"]


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--environment", required=True, choices=["DEV", "TEST", "PROD"])
    ap.add_argument("--workspace-id", required=True)
    ap.add_argument("--exclude", default=None, help="regex of item names not to publish")
    ap.add_argument("--no-orphan-cleanup", action="store_true")
    args = ap.parse_args()

    ws = FabricWorkspace(
        workspace_id=args.workspace_id,
        environment=args.environment,
        repository_directory=str(REPO_DIR),
        item_type_in_scope=ITEM_TYPES,
        token_credential=credential(),
    )
    if args.exclude:
        publish_all_items(ws, item_name_exclude_regex=args.exclude)
    else:
        publish_all_items(ws)
    if not args.no_orphan_cleanup:
        # Lakehouses are never deleted automatically: losing one loses data.
        unpublish_all_orphan_items(ws, item_name_exclude_regex=r"^LH_.*")
    print(f"Deployed {REPO_DIR} to {args.environment} ({args.workspace_id})")
    return 0


if __name__ == "__main__":
    sys.exit(main())
