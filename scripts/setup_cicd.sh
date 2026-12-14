#!/usr/bin/env bash
# One-time CI/CD setup for brambleworth-fabric-migration.
#
# Creates / reuses:
#   1. Entra app + service principal  sp-bwb-fabric-deploy
#   2. Federated credentials (OIDC) for GitHub Environments dev / test / prod
#   3. Fabric workspaces BWB-DE-DEV / -TEST / -PROD on your capacity (or uses IDs you pass)
#      and makes the service principal Admin on each
#   4. GitHub Environments dev / test / prod with variables and approval rules
#   5. Branch protection on main (PR + green CI required)
#
# Prerequisites (run on your own machine):
#   az login                      # an account allowed to create app registrations + Fabric workspaces
#   gh auth login                 # repo admin on the GitHub repo
#   jq installed
#   A Fabric admin has enabled: Tenant settings > Developer settings >
#   "Service principals can use Fabric APIs" (for everyone, or a group you then add the SPN to)
#
# Usage:
#   FABRIC_CAPACITY_ID=<capacity-guid> ./scripts/setup_cicd.sh
#   # or reuse existing workspaces:
#   DEV_WORKSPACE_ID=.. TEST_WORKSPACE_ID=.. PROD_WORKSPACE_ID=.. ./scripts/setup_cicd.sh
#
# Safe to re-run: existing app, credentials, workspaces and environments are reused.

set -euo pipefail

REPO="${GITHUB_REPO:-uaxr22/brambleworth-fabric-migration}"
APP_NAME="${APP_NAME:-sp-bwb-fabric-deploy}"
WS_PREFIX="${WS_PREFIX:-BWB-DE}"
REVIEWER="${REVIEWER:-${REPO%%/*}}"          # GitHub user who approves TEST/PROD
FABRIC_API="https://api.fabric.microsoft.com/v1"
FABRIC_RES="https://api.fabric.microsoft.com"

log() { printf '\n\033[1;34m==> %s\033[0m\n' "$*"; }
need() { command -v "$1" >/dev/null || { echo "Missing tool: $1"; exit 1; }; }
need az; need gh; need jq

az account show >/dev/null 2>&1 || { echo "Run: az login --allow-no-subscriptions"; exit 1; }
gh auth status >/dev/null 2>&1 || { echo "Run: gh auth login"; exit 1; }
TENANT_ID=$(az account show --query tenantId -o tsv)

# --------------------------------------------------------------------------- 1. app + SPN
log "Entra app registration: $APP_NAME"
APP_ID=$(az ad app list --display-name "$APP_NAME" --query "[0].appId" -o tsv)
if [ -z "$APP_ID" ]; then
  APP_ID=$(az ad app create --display-name "$APP_NAME" --query appId -o tsv)
  echo "created app $APP_ID"
else
  echo "reusing app $APP_ID"
fi
SP_OBJECT_ID=$(az ad sp list --filter "appId eq '$APP_ID'" --query "[0].id" -o tsv)
if [ -z "$SP_OBJECT_ID" ]; then
  SP_OBJECT_ID=$(az ad sp create --id "$APP_ID" --query id -o tsv)
fi
echo "service principal object id $SP_OBJECT_ID"

# --------------------------------------------------------------------------- 2. OIDC creds
log "Federated credentials for GitHub Environments"
# GitHub now issues OIDC subjects with immutable owner/repo IDs:
#   repo:<owner>@<owner_id>/<repo>@<repo_id>:environment:<env>
OWNER_ID=$(gh api "repos/$REPO" --jq .owner.id)
REPO_ID=$(gh api "repos/$REPO" --jq .id)
SUBJECT_PREFIX="repo:${REPO%%/*}@${OWNER_ID}/${REPO##*/}@${REPO_ID}"
for env in dev test prod; do
  name="github-${env}"
  if az ad app federated-credential list --id "$APP_ID" --query "[?name=='$name'].name" -o tsv | grep -q .; then
    echo "exists: $name"
  else
    az ad app federated-credential create --id "$APP_ID" --parameters "$(jq -n \
      --arg n "$name" --arg s "${SUBJECT_PREFIX}:environment:${env}" \
      '{name:$n, issuer:"https://token.actions.githubusercontent.com", subject:$s, audiences:["api://AzureADTokenExchange"]}')" >/dev/null
    echo "created: $name"
  fi
done

# --------------------------------------------------------------------------- 3. workspaces
fabric() { az rest --resource "$FABRIC_RES" "$@"; }

ensure_workspace() {  # $1 = DEV|TEST|PROD, $2 = existing id (optional)
  local env="$1" id="${2:-}" name="${WS_PREFIX}-$1"
  if [ -z "$id" ]; then
    id=$(fabric --method get --url "$FABRIC_API/workspaces" \
          | jq -r --arg n "$name" '.value[] | select(.displayName==$n) | .id' | head -1)
  fi
  if [ -z "$id" ]; then
    [ -n "${FABRIC_CAPACITY_ID:-}" ] || { echo "Set FABRIC_CAPACITY_ID or ${env}_WORKSPACE_ID" >&2; exit 1; }
    id=$(fabric --method post --url "$FABRIC_API/workspaces" \
          --body "$(jq -n --arg n "$name" --arg c "$FABRIC_CAPACITY_ID" '{displayName:$n, capacityId:$c}')" | jq -r .id)
    echo "created workspace $name ($id)" >&2
  else
    echo "using workspace $name ($id)" >&2
  fi
  # SPN as Admin (ignore 'already exists')
  fabric --method post --url "$FABRIC_API/workspaces/$id/roleAssignments" \
    --body "$(jq -n --arg p "$SP_OBJECT_ID" '{principal:{id:$p, type:"ServicePrincipal"}, role:"Admin"}')" \
    >/dev/null 2>&1 && echo "  SPN added as Admin" >&2 || echo "  SPN role already present (or add it manually)" >&2
  echo "$id"
}

log "Fabric workspaces"
DEV_WS=$(ensure_workspace DEV "${DEV_WORKSPACE_ID:-}")
TEST_WS=$(ensure_workspace TEST "${TEST_WORKSPACE_ID:-}")
PROD_WS=$(ensure_workspace PROD "${PROD_WORKSPACE_ID:-}")

# --------------------------------------------------------------------------- 4. GitHub envs
log "GitHub Environments on $REPO"
REVIEWER_ID=$(gh api "users/$REVIEWER" --jq .id)

gh api -X PUT "repos/$REPO/environments/dev" >/dev/null
gh api -X PUT "repos/$REPO/environments/test" --input - >/dev/null <<EOF
{"reviewers":[{"type":"User","id":$REVIEWER_ID}]}
EOF
gh api -X PUT "repos/$REPO/environments/prod" --input - >/dev/null <<EOF
{"reviewers":[{"type":"User","id":$REVIEWER_ID}],
 "deployment_branch_policy":{"protected_branches":true,"custom_branch_policies":false}}
EOF

set_vars() {  # $1 env, $2 workspace id
  gh variable set FABRIC_WORKSPACE_ID --env "$1" --repo "$REPO" --body "$2"
  gh variable set AZURE_CLIENT_ID     --env "$1" --repo "$REPO" --body "$APP_ID"
  gh variable set AZURE_TENANT_ID     --env "$1" --repo "$REPO" --body "$TENANT_ID"
}
set_vars dev "$DEV_WS"; set_vars test "$TEST_WS"; set_vars prod "$PROD_WS"
echo "environments dev/test/prod configured (approver: $REVIEWER)"

# --------------------------------------------------------------------------- 5. branch protection
log "Branch protection on main"
gh api -X PUT "repos/$REPO/branches/main/protection" --input - >/dev/null <<'EOF' \
  && echo "main protected" || echo "Could not set branch protection (private repos need a paid plan) - set it in Settings > Branches"
{
  "required_status_checks": {"strict": true, "contexts": [
    "Lint + validate Fabric items", "PySpark tests (parquet)", "PySpark tests (delta)"]},
  "enforce_admins": false,
  "required_pull_request_reviews": {"required_approving_review_count": 0},
  "restrictions": null
}
EOF

log "Done"
cat <<EOF
App (client) id : $APP_ID
Tenant id       : $TENANT_ID
DEV workspace   : $DEV_WS
TEST workspace  : $TEST_WS
PROD workspace  : $PROD_WS

Next:
  1. Confirm the Fabric tenant setting "Service principals can use Fabric APIs" includes $APP_NAME.
  2. Start a deployment:   gh workflow run cd.yml --repo $REPO
     then approve TEST/PROD in the Actions tab.
EOF
