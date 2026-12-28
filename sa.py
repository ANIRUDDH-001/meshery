"""Pod plus the ServiceAccount / PriorityClass / RuntimeClass it names, in one design without dependsOn. Deploys fresh names N times, asks the cluster what is there."""
import sys
src = open("/root/a-dry/run.py").read().split("\ntry:\n")[0]; exec(src)
R = 15
def pod(i, name, ns, extra): return comp(i, name, "Pod", "v1", "kubernetes", {"metadata": {"namespace": ns}, "spec": {"containers": [{"name": "c", "image": "registry.k8s.io/pause:3.10"}], **extra}})
def cases(n):
    yield "ServiceAccount", "team-a", [pod(11, n, "team-a", {"serviceAccountName": n}), comp(12, n, "ServiceAccount", "v1", "kubernetes", {"metadata": {"namespace": "team-a"}})]
    yield "PriorityClass", "team-a", [pod(11, n, "team-a", {"priorityClassName": n}), comp(12, n, "PriorityClass", "scheduling.k8s.io/v1", "kubernetes", {"value": 1000})]
    yield "RuntimeClass", "team-a", [pod(11, n, "team-a", {"runtimeClassName": n}), comp(12, n, "RuntimeClass", "node.k8s.io/v1", "kubernetes", {"handler": "runc"})]
    yield "Pod only, new namespace", "ns-" + n, [pod(11, n, "ns-" + n, {})]
try:
    if N in sh([B + "kind", "get", "clusters"])[1].split(): say("ABORT: cluster exists already"); raise SystemExit(1)
    must(sh([B + "kind", "create", "cluster", "--name", N, "--image", "kindest/node:v1.37.0", "--kubeconfig", KC, "--wait", "2m"]))
    must(k("create", "namespace", "team-a")); must(k("create", "clusterrole", "read-kube-system", "--verb=get", "--resource=namespaces", "--resource-name=kube-system"))
    user("admin", ("*", "cluster-admin"))
    for WHICH in ("base", "sa"):
        say("server binary:", WHICH, sh(["sha256sum", f"/root/a-dry/meshery-{WHICH}"])[1][:16]); c = connect("admin")
        got = {}
        for i in range(R):
            for j, (what, ns, cs) in enumerate(cases(f"{WHICH}{i}")):
                name = f"{WHICH}{i}{'abcd'[j]}"; what, ns, cs = list(cases(name))[j]
                r, why = send(c, design(cs), False, f"{j}-{i}")
                there = k("-n", ns, "get", "pod", name)[0] == 0
                g = got.setdefault(what, [0, 0, None]); g[0] += there; g[1] += r == "pass"; g[2] = g[2] or (why[0][:300] if not there and why else None)
        for what, g in got.items(): say(f"RESULT {WHICH} | {what} | Pod in the cluster {g[0]}/{R} | deploy answered success {g[1]}/{R} | {g[2] or ''}")
finally:
    lg = sh(["docker", "logs", N + "-srv"])
    with open(f"{OUT}/{WHICH}-server.log", "w") as h: h.write((lg[1] + lg[2])[-150000:])
    sh(["docker", "rm", "-f", N + "-srv"]); sh([B + "kind", "delete", "cluster", "--name", N]); say("cleaned up")
