#!/usr/bin/env bash
# Deploys a small design through Meshery Server and checks in the cluster that
# its objects arrived with the values of the design, then undeploys it and
# checks that they are gone.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
MESHERY_NAMESPACE="${MESHERY_NAMESPACE:-meshery}"
PORT="${PORT:-19081}"
SERVER="http://localhost:$PORT"
NS="design-deploy-test"

response=$(mktemp)
payload=$(mktemp)
kubectl --namespace "$MESHERY_NAMESPACE" port-forward service/meshery "$PORT:9081" > /dev/null &
trap 'kill %1 2> /dev/null || true; rm -f "$response" "$payload"' EXIT

fail() {
  echo "FAIL: $*"
  echo "Last answer of the server:"
  head -c 4000 "$response"
  echo ""
  kubectl --namespace "$NS" get configmap,deployment 2>&1 || true
  exit 1
}

request() { # method path [curl arguments]
  local method=$1 path=$2
  shift 2
  curl -sS -o "$response" -w '%{http_code}' -X "$method" -H 'Cookie: meshery-provider=Local;' "$@" "$SERVER$path" || true
}

expect() { # what, expected, actual
  [ "$2" = "$3" ] || fail "$1 is '$3' in the cluster, the design says '$2'"
  echo "ok: $1 is '$3'"
}

# The server needs the definitions of the design's components before it can deploy it.
for kind in Namespace ConfigMap Deployment; do
  for try in $(seq 1 60); do
    request GET "/api/registry/models/kubernetes/components/$kind?pagesize=1" > /dev/null
    jq -e --arg kind "$kind" 'any(.components[]?; .component.kind == $kind)' "$response" > /dev/null 2>&1 && break
    [ "$try" -lt 60 ] || fail "the registry has no definition for $kind after 5 minutes"
    sleep 5
  done
  echo "ok: the registry knows $kind (try $try)"
done

jq -Rs '{patternFile: .}' "$SCRIPT_DIR/deploy-design.yaml" > "$payload"

echo "Deploying the design..."
code=$(request POST "/api/pattern/deploy?contexts=all" -H 'Content-Type: application/json' --data-binary "@$payload")
echo "server answered $code"
[ "$code" = 200 ] || fail "deploy answered $code"

kubectl get namespace "$NS" || fail "namespace $NS is not in the cluster"
kubectl --namespace "$NS" get configmap settings || fail "configmap settings is not in the cluster"
kubectl --namespace "$NS" get deployment web || fail "deployment web is not in the cluster"
expect "the ConfigMap's data" hello "$(kubectl --namespace "$NS" get configmap settings -o jsonpath='{.data.greeting}')"
expect "the image" nginx:1.14.2 "$(kubectl --namespace "$NS" get deployment web -o jsonpath='{.spec.template.spec.containers[0].image}')"
expect "the number of replicas" 2 "$(kubectl --namespace "$NS" get deployment web -o jsonpath='{.spec.replicas}')"

echo "Undeploying the design..."
code=$(request DELETE "/api/pattern/deploy?contexts=all" -H 'Content-Type: application/json' --data-binary "@$payload")
echo "server answered $code"
[ "$code" = 200 ] || fail "undeploy answered $code"

for object in configmap/settings deployment/web; do
  kubectl --namespace "$NS" wait --for=delete "$object" --timeout=60s || fail "$object is still in the cluster"
done
kubectl wait --for=delete "namespace/$NS" --timeout=120s || fail "namespace $NS is still in the cluster"
echo "ok: the design was deployed, matched and removed"
