#!/usr/bin/env bash
# Create VandalReach's MongoDB Atlas home: its own project, a FREE M0 cluster, two scoped database users,
# and an IP allow-list entry for this machine. Writes the connection strings to env.sh (gitignored,
# chmod 600) and never prints a password. Safe to re-run: reuses what already exists.
#
# Free-tier guard: the tier is hard-coded to M0, and after creation the script reads the tier back;
# if it is anything but M0 the cluster is deleted at once and the script fails.
#
#   atlas auth login            # once, interactive (you)
#   infra/atlas_setup.sh        # everything else
set -euo pipefail
cd "$(dirname "$0")/.."
PROJECT_NAME="${ATLAS_PROJECT:-wikiwatch}"
CLUSTER="${ATLAS_CLUSTER:-wikiwatch}"
PROVIDER="${ATLAS_PROVIDER:-GCP}"          # same cloud + region as the Spark jobs
REGION="${ATLAS_REGION:-CENTRAL_US}"       # GCP us-central1 (Iowa)
DB="${MDB_DB:-wikiwatch}"
APP_USER="wikiwatch_app"                   # readWrite on the wikiwatch database only
MCP_USER="wikiwatch_mcp"                   # read on the wikiwatch database only (Claude over MCP)
json() { python3 -c "import json,sys; d=json.load(sys.stdin); print($1)"; }

# 1. project
PID="$(atlas projects list --output json | json "next((p['id'] for p in d.get('results', []) if p['name'] == '$PROJECT_NAME'), '')")"
if [ -z "$PID" ]; then
  ORG="${ATLAS_ORG_ID:-$(atlas orgs list --output json | json "d['results'][0]['id'] if len(d['results']) == 1 else ''")}"
  [ -n "$ORG" ] || { echo "several Atlas orgs: set ATLAS_ORG_ID" >&2; exit 1; }
  PID="$(atlas projects create "$PROJECT_NAME" --orgId "$ORG" --output json | json "d['id']")"
  echo "created project $PROJECT_NAME"
else
  echo "reusing project $PROJECT_NAME"
fi

# 2. free M0 cluster
tier() {
  atlas clusters describe "$CLUSTER" --projectId "$PID" --output json | json "
(lambda rc: rc.get('electableSpecs', {}).get('instanceSize') or d.get('providerSettings', {}).get('instanceSizeName'))(
  (d.get('replicationSpecs') or [{}])[0].get('regionConfigs', [{}])[0])"
}
if ! atlas clusters describe "$CLUSTER" --projectId "$PID" >/dev/null 2>&1; then
  atlas clusters create "$CLUSTER" --projectId "$PID" --provider "$PROVIDER" --region "$REGION" --tier M0 \
    --output json >/dev/null
  echo "creating M0 cluster $CLUSTER on $PROVIDER $REGION ..."
fi
T="$(tier)"
if [ "$T" != "M0" ]; then
  echo "REFUSING: cluster tier is '$T', not M0 (free). Deleting it." >&2
  atlas clusters delete "$CLUSTER" --projectId "$PID" --force
  exit 1
fi
atlas clusters watch "$CLUSTER" --projectId "$PID" >/dev/null
echo "cluster $CLUSTER is ready, tier $T (free)"

# 3. users with generated passwords (rotated on every run, so env.sh always matches)
pw() { python3 -c "import secrets; print(secrets.token_urlsafe(24))"; }
APP_PW="$(pw)"; MCP_PW="$(pw)"
for spec in "$APP_USER:readWrite@$DB:$APP_PW" "$MCP_USER:read@$DB:$MCP_PW"; do
  IFS=: read -r u role p <<<"$spec"
  if atlas dbusers describe "$u" --projectId "$PID" >/dev/null 2>&1; then
    atlas dbusers update "$u" --projectId "$PID" --password "$p" --role "$role" >/dev/null
  else
    atlas dbusers create --projectId "$PID" --username "$u" --password "$p" --role "$role" >/dev/null
  fi
  echo "user $u ($role) ready"
done

# 4. allow this machine's current IP (re-run when you change networks)
atlas accessLists create --currentIp --projectId "$PID" --comment "wikiwatch laptop" >/dev/null 2>&1 || true
echo "allow-listed this machine's current IP"

# 5. env.sh
HOST="$(atlas clusters connectionStrings describe "$CLUSTER" --projectId "$PID" --output json \
        | json "d['standardSrv'].split('//', 1)[1]")"
umask 077
cat > env.sh <<EOF
# VandalReach secrets: written by infra/atlas_setup.sh. Gitignored. Never commit or print.
export ATLAS_PROJECT_ID="$PID"
export MDB_DB="$DB"
export MDB_URI="mongodb+srv://$APP_USER:$APP_PW@$HOST/?retryWrites=true&w=majority&appName=wikiwatch"
export MDB_READONLY_URI="mongodb+srv://$MCP_USER:$MCP_PW@$HOST/?appName=wikiwatch-mcp"
export MDB_MCP_CONNECTION_STRING="\$MDB_READONLY_URI"
EOF
chmod 600 env.sh   # umask alone misses an env.sh that already existed
echo "wrote env.sh (mode 600); source it before running the loaders"
