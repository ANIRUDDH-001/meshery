#!/usr/bin/env bash
# Test for meshery issue 27155 on a throwaway kind cluster. Usage: outage.sh operator|embedded server|meshsync|both|broker
# Everything is the released software, nothing is changed: Meshery Server from master (abed9bfc), the operator chart,
# its broker and its MeshSync. The server keeps its database on a volume, so it survives a restart.
set -uo pipefail
MODE=$1; CASE=$2; NS=outage-test; M="kubectl -n meshery"; T="kubectl -n $NS"; N=5
API=http://127.0.0.1:19081; COOKIE='Cookie: meshery-provider=Local;'
say() { echo "$(date +%T) $*"; }
die() { say "ABORT: $*"; $M get pod; $M logs deployment/meshery --tail=60; $M logs deployment/meshery-meshsync --tail=40; exit 1; }

kind create cluster --name outage || exit 1
kubectl create namespace meshery; kubectl create namespace $NS
helm install meshery install/kubernetes/helm/meshery -n meshery --set image.tag=edge-abed9bfc --set image.pullPolicy=IfNotPresent \
  --set persistence.enabled=true --set env.MESHSYNC_DEFAULT_DEPLOYMENT_MODE=$MODE > /dev/null || exit 1
if [ "$MODE" = operator ]; then
  helm install meshery-operator install/kubernetes/helm/meshery-operator -n meshery --dependency-update > /dev/null || exit 1
fi
$M wait --for=condition=available deployment/meshery --timeout=300s || die "server not ready"
if [ "$MODE" = operator ]; then
  for i in $(seq 1 90); do $M get statefulset/meshery-nats deployment/meshery-meshsync > /dev/null 2>&1 && break; sleep 2; done
  $M rollout status statefulset/meshery-nats --timeout=180s || die "broker not ready"
  $M rollout status deployment/meshery-meshsync --timeout=180s || die "MeshSync not ready"
fi
(while true; do kubectl -n meshery port-forward service/meshery 19081:9081 > /dev/null 2>&1; sleep 1; done) & PF=$!
trap 'kill $PF' EXIT
CLUSTER=$(kubectl get namespace kube-system -o jsonpath='{.metadata.uid}')
kubectl config view --minify --raw | sed -E 's|^( *server: ).*|\1https://kubernetes.default.svc|' > kubeconfig.yaml

names() { # ConfigMaps of the test namespace that Meshery shows
  curl -s --max-time 20 -G -H "$COOKIE" "$API/api/system/meshsync/resources" --data-urlencode "clusterIds=[\"$CLUSTER\"]" \
    -d kind=ConfigMap -d namespace=$NS -d page=0 -d pagesize=500 | jq -r '.resources[]?.metadata.name' 2> /dev/null | sort
}
count() { names | grep -c "^$1" ; }
real() { $T get configmap -o name | sed 's|.*/||' | grep -c "^$1"; }
# What the UI calls when somebody opens Meshery. After a restart the server connects to the cluster only then.
sync() { curl -s --max-time 60 -o /dev/null -w '%{http_code}' -H "$COOKIE" "$API/api/system/sync"; }
wait_for() { # prefix, wanted number, seconds
  local s=$SECONDS; while [ "$(count "$1")" != "$2" ]; do [ $((SECONDS - s)) -lt "$3" ] || return 1; sleep 2; done; echo $((SECONDS - s)); }

$T create configmap first --from-literal=k=v
for i in $(seq 1 12); do
  curl -s --max-time 40 -o /dev/null -w "upload $i: %{http_code}\n" -H "$COOKIE" -F "k8sfile=@kubeconfig.yaml;type=application/octet-stream" "$API/api/system/kubernetes"
  wait_for first 1 25 > /dev/null && break
done
[ "$(count first)" = 1 ] || die "Meshery does not show the cluster's ConfigMaps"
say "mode $MODE: Meshery shows the cluster. Images:"
$M get pod -o jsonpath='{range .items[*]}{range .status.containerStatuses[*]}{.image}{" "}{.imageID}{"\n"}{end}{end}'

pods() { case $1 in
  "$S") $M get pod -l app.kubernetes.io/name=meshery -o name | grep .;;
  *) $M get pod -o name | grep "^pod/${1#*/}-";; esac; }
scale() { # kind/name replicas
  $M scale "$1" --replicas="$2" > /dev/null
  if [ "$2" = 0 ]; then # until its pod is really gone, not only told to stop
    for i in $(seq 1 90); do pods "$1" > /dev/null || return 0; sleep 1; done; die "$1 does not stop"
  else $M rollout status "$1" --timeout=240s > /dev/null || die "$1 does not start"; fi
}
S=deployment/meshery; Y=deployment/meshery-meshsync; B=statefulset/meshery-nats
CASES=""
run() { # case, then what is down
  local c=$1 t; shift; CASES="$CASES $c"
  for i in $(seq 1 $N); do $T create configmap "$c-del-$i" --from-literal=k=v; done > /dev/null; $T create configmap "$c-keep" --from-literal=k=v > /dev/null
  wait_for "$c-" $((N + 1)) 240 > /dev/null || die "$c: the new ConfigMaps do not show up ($(count "$c-") of $((N + 1)))"
  # The operator would start MeshSync and the broker again.
  if [ "$MODE" = operator ] && [ $# -gt 0 ]; then $M scale deployment/meshery-operator --replicas=0 > /dev/null; sleep 3; fi
  for d in "$@"; do scale "$d" 0; done; [ $# = 0 ] || sleep 5
  $T delete configmap $(seq -f "$c-del-%g" 1 $N) > /dev/null; $T create configmap "$c-new" --from-literal=k=v > /dev/null; sleep 3
  for d in "$@"; do say "$c: $d has $($M get "$d" -o jsonpath='{.spec.replicas}') replicas and $(pods "$d" | wc -l) pods during the deletes"; done
  for d in $(echo "$@" | tac -s' '); do scale "$d" 1; done
  if [ $# -gt 0 ]; then
    if [ "$c" = server ]; then sleep 60; say "$c: 60 s after the restart, nobody opened Meshery yet: new one shown $(count "$c-new") of 1"; fi
    for i in $(seq 1 10); do s=$(sync); [ "$s" = 200 ] && break; sleep 3; done; say "$c: opened Meshery (GET /api/system/sync: $s)"
  fi
  t=$(wait_for "$c-new" 1 300) || say "$c: INVALID, not connected again: the ConfigMap made during the outage did not show up in 5 minutes"
  sleep 60
  say "RESULT $c: deleted ones still shown $(count "$c-del-") of $N (in the cluster: $(real "$c-del-")), kept one shown $(count "$c-keep") of 1, new one shown $(count "$c-new") of 1 after ${t:-?} s"
}
run control
case $CASE in
  server) run server $S;; meshsync) run meshsync $Y;; both) run both $S $Y;; broker) run broker $B;; *) die "unknown case $CASE";;
esac

summary() { for c in $CASES; do echo -n " $c=$(count "$c-del-")"; done; echo " kept=$(names | grep -c -- '-keep$')"; }
say "SUMMARY before the resync:$(summary)"
kubectl create -f - > /dev/null <<'Y'
apiVersion: apiextensions.k8s.io/v1
kind: CustomResourceDefinition
metadata: {name: things.outage.example.com}
spec:
  group: outage.example.com
  scope: Namespaced
  names: {plural: things, singular: thing, kind: Thing, listKind: ThingList}
  versions: [{name: v1, served: true, storage: true, schema: {openAPIV3Schema: {type: object}}}]
Y
sleep 5; echo '{"apiVersion":"outage.example.com/v1","kind":"Thing","metadata":{"name":"thing-1"}}' | $T create -f - > /dev/null
# MeshSync can only see the new kind after a resync, so this shows that one took place.
thing() { curl -s --max-time 20 -G -H "$COOKIE" "$API/api/system/meshsync/resources" --data-urlencode "clusterIds=[\"$CLUSTER\"]" -d kind=Thing -d pagesize=5 | jq -r '.resources[]?.metadata.name'; }
for i in $(seq 1 120); do [ "$(thing)" = thing-1 ] && break; sleep 2; done; sleep 30
say "resync: the object of the new kind is shown: '$(thing)'"
say "SUMMARY after a MeshSync resync:$(summary)"
ID=$(curl -s -H "$COOKIE" "$API/api/system/kubernetes/contexts?page=0&pagesize=10" | jq -r '.contexts[0].connectionId')
curl -s -w ' (flush: %{http_code})\n' -X POST -H "$COOKIE" -H 'Content-Type: application/json' -d '{"action":"flushMeshsync"}' "$API/api/integrations/connections/$ID/actions" | cut -c1-300
wait_for control-keep 1 200 > /dev/null; sleep 45
say "SUMMARY after Flush MeshSync:$(summary)"
