#!/usr/bin/env bash
# Test for meshery issue 20853 on a throwaway kind cluster.
# Usage: limited.sh before|after namespace-only|namespace-and-cluster-id|admin
#   before = release v1.0.88 (MeshKit v1.0.29), after = edge-6b334b05 (MeshKit v1.0.33, has meshkit PR 1178)
# Meshery runs in Docker OUTSIDE the cluster, so the only credential it ever has is the uploaded one.
set -uo pipefail
case $1 in before) IMG=meshery/meshery:stable-v1.0.88;; after) IMG=meshery/meshery:edge-6b334b05;; *) exit 2;; esac
SERVER=$1; USER_KIND=$2; API=http://127.0.0.1:19081; COOKIE='Cookie: meshery-provider=Local;'
mkdir -p answers
say() { echo "$(date +%T) $*"; }
die() { say "ABORT: $*"; exit 1; }

docker pull -q "$IMG" & PULL=$!
kind create cluster --name limited || exit 1
wait $PULL || die "no image"
docker image inspect "$IMG" --format 'image {{index .RepoDigests 0}}'
docker run -d --name meshery --network kind -p 19081:9081 -e PORT=9081 -e EVENT=mesheryLocal \
  -e PROVIDER_BASE_URLS=https://cloud.meshery.io "$IMG" > /dev/null || die "server does not start"

# team-a: the user's namespace. team-b: exists, the user has no rights there. team-c: does not exist.
kubectl create namespace team-a; kubectl create namespace team-b
kubectl -n team-a create serviceaccount deployer
SA=system:serviceaccount:team-a:deployer
if [ "$USER_KIND" = admin ]; then
  kubectl create clusterrolebinding deployer --clusterrole=cluster-admin --serviceaccount=team-a:deployer
else
  kubectl -n team-a create rolebinding deployer --clusterrole=edit --serviceaccount=team-a:deployer
fi
if [ "$USER_KIND" = namespace-and-cluster-id ]; then
  kubectl create clusterrole cluster-id --verb=get --resource=namespaces --resource-name=kube-system
  kubectl create clusterrolebinding cluster-id --clusterrole=cluster-id --serviceaccount=team-a:deployer
fi
can() { echo "  can $*: $(kubectl auth can-i "$@" --as=$SA 2> /dev/null)"; }
say "RIGHTS of the user:"
can create namespaces; can patch namespaces; can get namespaces/kube-system; can get namespaces/team-a
can create deployments.apps -n team-a; can create configmaps -n team-a; can create configmaps -n team-b

TOKEN=$(kubectl -n team-a create token deployer --duration=2h) || die "no token"; echo "::add-mask::$TOKEN"
CA=$(kubectl config view --minify --raw -o jsonpath='{.clusters[0].cluster.certificate-authority-data}')
cat > limited.kubeconfig <<K
apiVersion: v1
kind: Config
current-context: limited
clusters: [{name: limited, cluster: {server: "https://limited-control-plane:6443", certificate-authority-data: "$CA"}}]
users: [{name: deployer, user: {token: "$TOKEN"}}]
contexts: [{name: limited, context: {cluster: limited, user: deployer, namespace: team-a}}]
K

# Control without Meshery: the same user can do the same thing with kubectl.
sed 's|limited-control-plane:6443|'"$(kubectl config view --minify -o jsonpath='{.clusters[0].cluster.server}' | sed 's|https://||')"'|' limited.kubeconfig > direct.kubeconfig
kubectl --kubeconfig direct.kubeconfig -n team-a create configmap direct --from-literal=k=v && say "CONTROL kubectl as this user in team-a: works"

curl -s -o /dev/null --retry 60 --retry-delay 2 --retry-all-errors "$API/api/system/version" || die "server does not answer"
for kind in Namespace ConfigMap Deployment; do
  for i in $(seq 1 120); do
    curl -s --max-time 20 -H "$COOKIE" "$API/api/registry/models/kubernetes/components/$kind?pagesize=1" | jq -e --arg k $kind 'any(.components[]?; .component.kind == $k)' > /dev/null 2>&1 && break
    [ "$i" -lt 120 ] || die "the registry does not know $kind"; sleep 3
  done
done
say "the registry knows the three kinds"

ID=""
for i in $(seq 1 6); do
  c=$(curl -s --max-time 60 -o answers/upload.json -w '%{http_code}' -H "$COOKIE" -F "k8sfile=@limited.kubeconfig;type=application/octet-stream" "$API/api/system/kubernetes")
  sleep 5
  curl -s --max-time 20 -H "$COOKIE" "$API/api/system/kubernetes/contexts?page=0&pagesize=10" > contexts.json
  ID=$(jq -r '.contexts[0].id // empty' contexts.json 2> /dev/null)
  [ -n "$ID" ] && break
done
say "RESULT connect: upload answered $c, clusters Meshery knows: $(jq -r '.total_count // (.contexts|length)' contexts.json 2> /dev/null)"
jq -c '{registered: (.registeredContexts // .registered_contexts // [] | length), connected: (.connectedContexts // .connected_contexts // [] | length), ignored: (.ignoredContexts // .ignored_contexts // [] | length), errored: (.erroredContexts // .errored_contexts // [] | length), skipped: (.skippedContexts // .skipped_contexts // []), error, message}' answers/upload.json 2> /dev/null || head -c 600 answers/upload.json
sed -i "s/$TOKEN/TOKEN/g" answers/upload.json 2> /dev/null
curl -s --max-time 20 -H "$COOKIE" "$API/api/integrations/connections?page=0&pagesize=20&kind=%5B%22kubernetes%22%5D" | jq -c '.connections[]? | {name, kind, status}'

design() { # name, namespace, greeting, with Namespace component?
  cat <<D
name: $1
schemaVersion: designs.meshery.io/v1beta3
version: 0.0.1
components:
D
  [ "$4" = no ] || cat <<D
  - id: 6f1f3f0e-6c43-4d0e-9a57-0d6a1c1b0001
    schemaVersion: components.meshery.io/v1beta2
    version: v1.0.0
    displayName: $2
    component: {kind: Namespace, version: v1}
    modelReference: {name: kubernetes}
    configuration: {}
D
  cat <<D
  - id: 6f1f3f0e-6c43-4d0e-9a57-0d6a1c1b0002
    schemaVersion: components.meshery.io/v1beta2
    version: v1.0.0
    displayName: $1-settings
    component: {kind: ConfigMap, version: v1}
    modelReference: {name: kubernetes}
D
  [ "$4" = no ] || echo "    metadata: {dependsOn: [$2]}"
  cat <<D
    configuration: {metadata: {namespace: $2}, data: {greeting: $3}}
  - id: 6f1f3f0e-6c43-4d0e-9a57-0d6a1c1b0003
    schemaVersion: components.meshery.io/v1beta2
    version: v1.0.0
    displayName: $1-web
    component: {kind: Deployment, version: apps/v1}
    modelReference: {name: kubernetes}
D
  [ "$4" = no ] || echo "    metadata: {dependsOn: [$2]}"
  cat <<D
    configuration:
      metadata: {namespace: $2}
      spec:
        replicas: 1
        selector: {matchLabels: {app: $1}}
        template:
          metadata: {labels: {app: $1}}
          spec: {containers: [{name: web, image: "registry.k8s.io/pause:3.10"}]}
D
}
found() { # design name, namespace: what is really in the cluster
  echo "settings=$(kubectl -n "$2" get configmap "$1-settings" -o jsonpath='{.data.greeting}' 2> /dev/null || true) web=$(kubectl -n "$2" get deployment "$1-web" -o jsonpath='{.spec.replicas}' 2> /dev/null || true)"; }
n=0
call() { # label, method, query, name, namespace, greeting, with Namespace component?
  n=$((n + 1)); local f; f=answers/$(printf %02d $n)-$(echo "$1" | tr ' ' '-').json
  design "$4" "$5" "$6" "$7" | jq -Rs '{patternFile: .}' > payload.json
  local code; code=$(curl -s --max-time 120 -o "$f" -w '%{http_code}' -X "$2" -H "$COOKIE" -H 'Content-Type: application/json' --data-binary @payload.json "$API/api/pattern/deploy?contexts=${ID:-all}$3")
  sleep 3
  say "RESULT $1: HTTP $code, in $5: $(found "$4" "$5")"
  jq -r '[.. | objects | select(.success? == false or (.error? // "") != "") | (.error // .message // .) | tostring | .[0:330]] | unique | .[0:3][] | "    says: " + .' "$f" 2> /dev/null || { echo "    says: $(head -c 400 "$f")"; }
}
DRY='&dryRun=true'
call "dry run own namespace"            POST   "$DRY" app  team-a hello no
call "deploy own namespace"             POST   ""     app  team-a hello no
call "deploy again with a change"       POST   ""     app  team-a changed no
call "undeploy own namespace"           DELETE ""     app  team-a changed no
call "dry run design with Namespace"    POST   "$DRY" full team-a hello yes
call "deploy design with Namespace"     POST   ""     full team-a hello yes
[ "$USER_KIND" = admin ] || call "undeploy design with Namespace" DELETE "" full team-a hello yes
call "dry run foreign namespace"        POST   "$DRY" app  team-b hello no
call "deploy foreign namespace"         POST   ""     app  team-b hello no
call "dry run missing namespace"        POST   "$DRY" app  team-c hello no
call "deploy missing namespace"         POST   ""     app  team-c hello no
say "END namespaces: $(kubectl get namespace -o jsonpath='{range .items[*]}{.metadata.name}={.status.phase} {end}')"
