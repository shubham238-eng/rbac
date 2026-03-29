#!/usr/bin/env bash
# seed.sh – inject COUNT grants and run a handful of sanity reads.
#
# Usage:
#   ./scripts/seed.sh                  # defaults: 100 grants → localhost:8080
#   COUNT=500 ./scripts/seed.sh
#   BASE_URL=http://10.0.0.5:8080 COUNT=200 ./scripts/seed.sh
set -euo pipefail

BASE_URL="${BASE_URL:-http://localhost:8080}"
COUNT="${COUNT:-100}"

NAMESPACES=("ns-1" "ns-2" "ns-3")
USERS=("alice" "bob" "charlie" "diana" "eve")
RESOURCE_TYPES=("reports" "dashboards" "datasets")
ACTIONS=("read" "write" "delete" "admin")

pick() { local -n _arr=$1; echo "${_arr[$RANDOM % ${#_arr[@]}]}"; }

echo "Seeding $COUNT grants → $BASE_URL"
echo ""

ok=0; failed=0

for i in $(seq 1 "$COUNT"); do
  ns=$(pick NAMESPACES)
  user=$(pick USERS)
  rt=$(pick RESOURCE_TYPES)
  resource="resource-$(printf '%02d' $(( RANDOM % 20 + 1 )))"
  action=$(pick ACTIONS)

  status=$(curl -s -o /dev/null -w "%{http_code}" \
    -X POST "$BASE_URL/rbac/grant" \
    -H "Content-Type: application/json" \
    -d "{\"namespace\":\"$ns\",\"resource_type\":\"$rt\",\"user_id\":\"$user\",\"resource_id\":\"$resource\",\"action\":\"$action\"}")

  if [[ "$status" == "200" ]]; then
    (( ok++ ))
  else
    (( failed++ ))
    echo "  ✗ grant $i failed (HTTP $status): $ns/$user/$rt/$resource/$action"
  fi

  if (( i % 10 == 0 )); then
    echo "  … $i/$COUNT  ok=$ok  failed=$failed"
  fi
done

echo ""
echo "── Seed complete ──────────────────────────────────────────"
echo "  ok=$ok  failed=$failed"

# ── Sanity reads ──────────────────────────────────────────────
echo ""
echo "── Sanity reads ───────────────────────────────────────────"

echo ""
echo "Route 1  — specific permission check:"
echo "  GET /ns-1/alice/reports/resource-01/read"
curl -s "$BASE_URL/ns-1/alice/reports/resource-01/read" | python3 -m json.tool 2>/dev/null || \
  curl -s "$BASE_URL/ns-1/alice/reports/resource-01/read"

echo ""
echo "Route 2  — all permissions on a resource:"
echo "  GET /ns-1/alice/reports/resource-01"
curl -s "$BASE_URL/ns-1/alice/reports/resource-01" | python3 -m json.tool 2>/dev/null || \
  curl -s "$BASE_URL/ns-1/alice/reports/resource-01"

echo ""
echo "Route 3  — all resources for a permission:"
echo "  GET /ns-1/alice/reports/permissions/read"
curl -s "$BASE_URL/ns-1/alice/reports/permissions/read" | python3 -m json.tool 2>/dev/null || \
  curl -s "$BASE_URL/ns-1/alice/reports/permissions/read"

echo ""
echo "Route 4  — all user permissions:"
echo "  GET /rbac/ns-1/alice/permissions"
curl -s "$BASE_URL/rbac/ns-1/alice/permissions" | python3 -m json.tool 2>/dev/null || \
  curl -s "$BASE_URL/rbac/ns-1/alice/permissions"

echo ""
