"""Every catalog design: does each object that Meshery creates equal the one kubectl creates from the same fields?
Runs on a throwaway kind cluster on a GitHub runner. Nodes are cordoned, nothing runs. Usage: cat.py OUTDIR SHARD SHARDS"""
import collections, glob, json, sys, traceback, yaml

src = open("run.py").read().split("\ntry:\n")[0].replace("/root/e2eproof/bin/", "").replace("edge-6b334b05", "edge-latest")
src = src.replace('             "-v", f"/root/a-dry/meshery-{WHICH}:/app/server/cmd/meshery:ro", IMG]', "             IMG]")
assert "a-dry/meshery-{WHICH}:" not in src
src = src.replace('"--memory", "2g"', '"--memory", "' + sys.argv[3] + '"')
exec(src)
WHICH = "cat"
SHARD, SHARDS, ONLY, MEM = 0, 1, sys.argv[2].split(","), sys.argv[3]


class L(yaml.CSafeLoader):
    pass


L.yaml_implicit_resolvers = {c: [(t, r) for t, r in v if t != "tag:yaml.org,2002:timestamp"] for c, v in L.yaml_implicit_resolvers.items()}
DROP = {"ValidatingWebhookConfiguration", "MutatingWebhookConfiguration", "APIService", "CustomResourceDefinition", "ValidatingAdmissionPolicy", "ValidatingAdmissionPolicyBinding"}
VOLATILE = {"uid", "resourceVersion", "creationTimestamp", "generation", "managedFields", "annotations", "labels", "deletionTimestamp", "selfLink"}


def clean(o):
    o = {a: b for a, b in o.items() if a != "status"}
    o["metadata"] = {a: b for a, b in o.get("metadata", {}).items() if a not in VOLATILE}
    s = o.get("spec")
    if isinstance(s, dict):
        for f in ("clusterIP", "clusterIPs", "healthCheckNodePort"):
            s.pop(f, None)
        for p in s.get("ports") or []:
            if isinstance(p, dict):
                p.pop("nodePort", None)
    return o


def diff(a, b, p=""):
    """a = kubectl, b = Meshery"""
    here = f"{p}: kubectl {json.dumps(a)[:90]} / Meshery {json.dumps(b)[:90]}"
    if type(a) is not type(b):
        return [here]
    if isinstance(a, dict):
        return [d for key in sorted(set(a) | set(b)) for d in diff(a.get(key, "<absent>"), b.get(key, "<absent>"), f"{p}.{key}")]
    if isinstance(a, list):
        if len(a) != len(b):
            return [f"{p}: length kubectl {len(a)} / Meshery {len(b)}"]
        return [d for i, (x, y) in enumerate(zip(a, b)) for d in diff(x, y, f"{p}[{i}]")]
    return [] if a == b else [here]


rows = []


def one(f):
    d = yaml.load(open(f, encoding="utf-8"), L)
    tag = f.split("/")[-3][:8]
    if not isinstance(d, dict) or not d.get("components"):
        return say("SKIP", tag, "no components")
    d["components"] = [c for c in d["components"] if (c.get("component") or {}).get("kind") not in DROP]
    want = []
    for c in d["components"]:
        kind, ver = (c.get("component") or {}).get("kind"), (c.get("component") or {}).get("version")
        if (c.get("metadata") or {}).get("isAnnotation") or not kind or not ver:
            continue
        cfg = json.loads(json.dumps(c.get("configuration") or {}))
        m = {"apiVersion": ver, "kind": kind, **{a: b for a, b in cfg.items() if a not in ("apiVersion", "kind", "status")}}
        m["metadata"] = {**(m.get("metadata") or {}), "name": c.get("displayName")}
        want.append(m)
    spaces = {m["metadata"].get("namespace") for m in want} | {m["metadata"]["name"] for m in want if m["kind"] == "Namespace"}
    for ns in spaces - {None, ""}:
        k("create", "namespace", str(ns))
    exp = [(m, k("create", "--dry-run=server", "--validate=ignore", "-o", "json", "-f", "-", inp=json.dumps(m))) for m in want]
    import threading
    if tag == "35ecff6c":
        def quit():
            sh(["docker", "kill", "-s", "QUIT", N + "-srv"]); time.sleep(8)
            lg = sh(["docker", "logs", N + "-srv"]); open(f"{OUT}/stack.log", "w").write((lg[1] + lg[2])[-3000000:])
        threading.Timer(int(sys.argv[4]), quit).start()
    t0 = time.time()
    res, why = send(CID, json.dumps(d), False, tag); say("TIME", tag, round(time.time() - t0, 1))
    for m, r in exp:
        kind, name, ns = m["kind"], str(m["metadata"]["name"]), str(m["metadata"].get("namespace") or "default")
        if kind == "Namespace":
            continue
        g = k("-n", ns, "get", kind.lower(), name, "-o", "json")
        kok, mok = r[0] == 0, g[0] == 0
        if kok and mok:
            ds = diff(clean(json.loads(r[1])), clean(json.loads(g[1])))
            cls = "SAME" if not ds else "DIFF"
        else:
            ds = [r[2][-260:].replace("\n", " ")] if not kok else []
            cls = "BOTH-REFUSE" if not kok and not mok else "ONLY-KUBECTL" if kok else "ONLY-MESHERY"
        rows.append({"design": tag, "file": f, "kind": kind, "ver": m["apiVersion"], "name": name, "class": cls, "info": ds[:12], "meshery": res, "why": why})
        if cls in ("DIFF", "ONLY-KUBECTL"):
            say("ROW", cls, tag, m["apiVersion"], kind, name, "|", " ; ".join(ds[:4])[:420], "|", (why or [""])[0][:260] if cls != "DIFF" else "")
        if mok:
            k("-n", ns, "delete", kind.lower(), name, "--ignore-not-found", "--grace-period=0", "--force", "--timeout=20s")


try:
    must(sh(["kind", "create", "cluster", "--name", N, "--image", "kindest/node:v1.37.0", "--kubeconfig", KC, "--wait", "2m"]))
    must(k("create", "namespace", "team-a"))
    must(k("create", "clusterrole", "read-kube-system", "--verb=get", "--resource=namespaces", "--resource-name=kube-system"))
    user("admin", ("*", "cluster-admin"))
    CID = connect("admin")
    must(k("cordon", N + "-control-plane"))
    say("image", sh(["docker", "image", "inspect", IMG, "--format", "{{.RepoDigests}} {{.Created}}"])[1])
    for i, f in enumerate(sorted(glob.glob("src/docs/data/catalog/*/*/design.yml"))):
        if f.split("/")[-3][:8] not in ONLY:
            continue
        try:
            one(f)
            say("STATE", f.split("/")[-3][:8], sh(["docker", "inspect", N + "-srv", "--format", "{{json .State}}"])[1], sh(["docker", "stats", "--no-stream", "--format", "{{.MemUsage}}", N + "-srv"])[1])
        except Exception:
            say("ERROR", f, traceback.format_exc()[-300:])
finally:
    json.dump(rows, open(f"{OUT}/rows-{SHARD}.json", "w"), default=str)
    lg = sh(["docker", "logs", N + "-srv"])
    open(f"{OUT}/server-{SHARD}.log", "w").write((lg[1] + lg[2])[-200000:])
    say("TOTAL", dict(collections.Counter(r["class"] for r in rows)))
