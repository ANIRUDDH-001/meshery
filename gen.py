import json,sys
n=int(sys.argv[1]); out=sys.argv[2]
pod={"metadata":{"labels":{"app":"load"}},"spec":{"containers":[{"name":"c","image":"nginx","env":[{"name":f"E{i}","value":"x"*20} for i in range(8)]}]}}
K={"ConfigMap":("v1",lambda:{"data":{f"key-{i}":"x"*60 for i in range(12)}}),"Secret":("v1",lambda:{"stringData":{"a":"x"*400}}),
"PersistentVolumeClaim":("v1",lambda:{"spec":{"storageClassName":"none","accessModes":["ReadWriteOnce"],"resources":{"requests":{"storage":"1Gi"}}}}),
"Service":("v1",lambda:{"spec":{"clusterIP":"None","ports":[{"port":80}]}}),
"ReplicaSet":("apps/v1",lambda:{"spec":{"replicas":0,"selector":{"matchLabels":{"app":"load"}},"template":pod}}),
"ReplicationController":("v1",lambda:{"spec":{"replicas":0,"selector":{"app":"load"},"template":pod}}),
"CronJob":("batch/v1",lambda:{"spec":{"suspend":True,"schedule":"0 0 1 1 *","jobTemplate":{"spec":{"template":{"spec":{**pod["spec"],"restartPolicy":"Never"}}}}}}),
"Ingress":("networking.k8s.io/v1",lambda:{"spec":{"defaultBackend":{"service":{"name":"x","port":{"number":80}}}}})}
for k,(v,b) in K.items():
    json.dump({"apiVersion":"v1","kind":"List","items":[{"apiVersion":v,"kind":k,"metadata":{"name":f"load-{i:04d}","namespace":"load"},**b()} for i in range(n)]},open(f"{out}/{k}.json","w"))
