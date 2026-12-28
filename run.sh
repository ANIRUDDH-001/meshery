#!/bin/bash
# Before (base) and after (pr) meshsync 839, one after the other, against one throwaway k3s API server with 8 kinds of N objects.
# Every run gets a fresh NATS server and an observer that counts which objects arrive. Usage: run.sh <objects per kind> <runs> <GOMAXPROCS...>
D=$PWD/w; C=a-ms839k3s; K="docker exec -i $C kubectl"; N=$1; R=$2; shift 2; mkdir -p $D/out2s $D/load; 
clean() { docker rm -f $C a-ms839nats >/dev/null 2>&1; docker network rm a-ms839net >/dev/null 2>&1; }
service docker start >/dev/null 2>&1; sleep 2; trap clean EXIT; clean; docker network create a-ms839net >/dev/null
docker run -d --privileged --network a-ms839net --memory 4g --name $C rancher/k3s:v1.34.1-k3s1 server --disable traefik,metrics-server,local-storage,servicelb,coredns >/dev/null || exit 1
for i in $(seq 1 90); do $K get cm kube-root-ca.crt >/dev/null 2>&1 && break; sleep 1; done
for b in meshsync-base meshsync-pr meshsync-pr2s observer; do docker cp -q $D/$b $C:/bin/$b; done
$K apply -f - < $D/meshsync-crd.yaml >/dev/null; $K create ns meshery >/dev/null; $K create ns load >/dev/null
$K wait --for=condition=Established crd/meshsyncs.meshery.io >/dev/null
echo '{"apiVersion":"meshery.io/v1alpha2","kind":"MeshSync","metadata":{"name":"meshery-meshsync","namespace":"meshery"},"spec":{}}' | $K apply -f - >/dev/null
python3 $D/gen.py $N $D/load; docker cp -q $D/load $C:/tmp/load; T=$(date +%s)
for f in $D/load/*.json; do docker exec $C kubectl create -f /tmp/load/$(basename $f) >/dev/null 2>$D/out2s/create-$(basename $f .json).err & done; wait
W=0; for k in cm secret pvc svc rs rc cronjob ingress; do n=$($K get $k -n load --no-headers 2>/dev/null | grep -c '^load-'); W=$((W+n)); echo -n "$k=$n "; done; echo "| $W objects in the cluster after $(( $(date +%s)-T )) s; $(nproc) CPUs"
for p in "$@"; do for r in $(seq 1 $R); do for b in ${VARIANTS:-base pr pr2s}; do
  docker rm -f a-ms839nats >/dev/null 2>&1; docker run -d --network a-ms839net --name a-ms839nats nats:2.12-alpine >/dev/null; sleep 1
  docker exec -d $C sh -c "/bin/observer nats://a-ms839nats:4222 $W > /tmp/obs 2>&1; echo done >> /tmp/obs"; sleep 1
  docker exec -d -e GOMAXPROCS=$p -e KUBECONFIG=/etc/rancher/k3s/k3s.yaml -e BROKER_URL=a-ms839nats:4222 $C sh -c "mkdir -p /tmp/w; cd /tmp/w; exec /bin/meshsync-$b > /tmp/log 2>&1"
  for i in $(seq 1 100); do docker exec $C grep -qx done /tmp/obs && break; sleep 1; done
  docker exec $C cat /tmp/obs | grep -v '^done' > $D/out2s/$b-$p-$r.txt; docker exec $C cat /tmp/log > $D/out2s/$b-$p-$r.log; docker exec $C sh -c "kill \$(pidof meshsync-$b)"
  echo "GOMAXPROCS=$p run $r $b: $(cat $D/out2s/$b-$p-$r.txt) | warnings $(grep -a -c 'queue full' $D/out2s/$b-$p-$r.log), last total drops $(grep -a -o 'total drops: [0-9]*' $D/out2s/$b-$p-$r.log | tail -1)"; sleep 1
done; done; done; echo finished
