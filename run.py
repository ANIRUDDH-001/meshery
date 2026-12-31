"""Does the dry run of a design that brings its own CRDs agree with the deploy? kind cluster, Meshery outside it, both server builds one after the other.
Usage: python3 run.py OUTDIR   Server binaries: /root/a-dry/meshery-{base,pr}, mounted into the published edge image."""
import json, os, subprocess, sys, time
OUT, WHICH = sys.argv[1], "all"; os.makedirs(OUT, exist_ok=True)
IMG = "meshery/meshery:edge-6b334b05"; B = "/root/e2eproof/bin/"; N = "a-drycrd"; KC = f"/tmp/{N}.kubeconfig"; API = "http://127.0.0.1:19084"
log = open(f"{OUT}/{WHICH}.txt", "w")
def say(*a):
    t = " ".join(map(str, a)); print(time.strftime("%T"), t, flush=True); log.write(t + "\n"); log.flush()
def sh(c, inp=None, timeout=300):
    r = subprocess.run(c, input=inp, capture_output=True, text=True, timeout=timeout); return r.returncode, r.stdout.strip(), r.stderr.strip()
def k(*a, inp=None): return sh([B + "kubectl", "--kubeconfig", KC, *a], inp)
def must(r):
    if r[0]: say("ABORT", r[1][-400:], r[2][-400:]); raise SystemExit(1)
    return r[1]
def curl(*a): return sh(["curl", "-sS", "--max-time", "120", "-H", "Cookie: meshery-provider=Local;", *a])[1]
def js(b):
    try: return json.loads(b)
    except ValueError: return None
def probes():
    """dry-run namespace creates the API server has counted so far"""
    return sum(int(float(l.split()[-1])) for l in must(k("get", "--raw", "/metrics")).splitlines()
               if l.startswith("apiserver_request_total{") and 'dry_run="All"' in l and 'resource="namespaces"' in l and 'verb="POST"' in l)

def comp(i, name, kind, version, model, conf):
    return {"id": f"6f1f3f0e-6c43-4d0e-9a57-0d6a1c1b{i:04d}", "schemaVersion": "components.meshery.io/v1beta2", "version": "v1.0.0", "displayName": name,
            "component": {"kind": kind, "version": version}, "modelReference": {"name": model}, "configuration": conf}
def crd(i, kind, plural, scope):
    schema = {"type": "object", "properties": {"spec": {"type": "object", "properties": {"selfSigned": {"type": "object", "properties": {"crlDistributionPoints": {"type": "array", "items": {"type": "string"}}}}}}}}
    return comp(i, plural + ".cert-manager.io", "CustomResourceDefinition", "apiextensions.k8s.io/v1", "kubernetes", {"spec": {"group": "cert-manager.io", "scope": scope,
        "names": {"kind": kind, "listKind": kind + "List", "plural": plural, "singular": kind.lower()}, "versions": [{"name": "v1", "served": True, "storage": True, "schema": {"openAPIV3Schema": schema}}]}})
CRDS = [crd(1, "Issuer", "issuers", "Namespaced"), crd(2, "ClusterIssuer", "clusterissuers", "Cluster")]
def crs(points=None):
    s = {"spec": {"selfSigned": {"crlDistributionPoints": points or ["http://example.com"]}}}
    return [comp(3, "my-issuer", "Issuer", "cert-manager.io/v1", "cert-manager", {"metadata": {"namespace": "default"}, **s}), comp(4, "my-cluster-issuer", "ClusterIssuer", "cert-manager.io/v1", "cert-manager", s)]
def design(cs): return json.dumps({"name": "d", "schemaVersion": "designs.meshery.io/v1beta3", "version": "0.0.1", "components": cs})
def flags(x, out):
    if isinstance(x, dict):
        for key, v in x.items():
            if key.lower() == "success" and isinstance(v, bool): out.append(v)
            else: flags(v, out)
    elif isinstance(x, list): [flags(v, out) for v in x]
    return out
def texts(x, out):
    if isinstance(x, dict): [texts(v, out) for v in x.values()]
    elif isinstance(x, list): [texts(v, out) for v in x]
    elif isinstance(x, str) and len(x) < 900 and any(w in x.lower() for w in ("not found", "forbidden", "invalid", "exist", "exceeded")): out.append(x)
    return out

def user(name, *bindings):
    must(k("-n", "team-a", "create", "serviceaccount", name))
    must(k("create", "clusterrolebinding", name + "-id", "--clusterrole=read-kube-system", f"--serviceaccount=team-a:{name}"))
    for i, (scope, role) in enumerate(bindings):
        where = ["create", "clusterrolebinding"] if scope == "*" else ["-n", scope, "create", "rolebinding"]
        must(k(*where, f"{name}-{i}", f"--clusterrole={role}", f"--serviceaccount=team-a:{name}"))

def connect(name):
    sh(["docker", "rm", "-f", N + "-srv"])
    must(sh(["docker", "run", "-d", "--name", N + "-srv", "--memory", "2g", "--network", "kind", "-p", "19084:9081", "-e", "PORT=9081", "-e", "PROVIDER_BASE_URLS=https://cloud.meshery.io",
             "-v", f"/root/a-dry/meshery-{WHICH}:/app/server/cmd/meshery:ro", IMG]))
    for _ in range(150):
        if all((js(curl(f"{API}/api/registry/models/kubernetes/components/{c}?pagesize=1")) or {}).get("components") for c in ("CustomResourceDefinition",)) and (js(curl(f"{API}/api/registry/models/cert-manager/components/ClusterIssuer?pagesize=1")) or {}).get("components"): break
        time.sleep(2)
    else: say("ABORT registry not ready"); raise SystemExit(1)
    tok = must(k("-n", "team-a", "create", "token", name, "--duration=2h"))
    ca = must(k("config", "view", "--minify", "--raw", "-o", "jsonpath={.clusters[0].cluster.certificate-authority-data}"))
    f = f"/tmp/{N}-{name}.yaml"
    json.dump({"apiVersion": "v1", "kind": "Config", "current-context": name, "clusters": [{"name": name, "cluster": {"server": f"https://{N}-control-plane:6443", "certificate-authority-data": ca}}],
               "users": [{"name": name, "user": {"token": tok}}], "contexts": [{"name": name, "context": {"cluster": name, "user": name, "namespace": "team-a"}}]}, open(f, "w"))
    for _ in range(5):
        curl("-F", f"k8sfile=@{f};type=application/octet-stream", f"{API}/api/system/kubernetes"); time.sleep(4)
        cs = (js(curl(f"{API}/api/system/kubernetes/contexts?page=0&pagesize=10")) or {}).get("contexts") or []
        if cs: return cs[0]["id"]
    say("ABORT not connected"); raise SystemExit(1)

def send(cid, body, dry, label, verb="deploy"):
    f = f"/tmp/{N}-p.json"
    with open(f, "w") as h: json.dump({"patternFile": body}, h)
    b = curl("-X", "POST", "-H", "Content-Type: application/json", "--data-binary", "@" + f, f"{API}/api/pattern/{verb}?skipCRD=true&contexts={cid}" + ("&dryRun=true" if dry else ""))
    with open(f"{OUT}/{WHICH}-{label}.json", "w") as h: h.write(b)
    d = js(b); fl = flags(d, [])
    return ("no answer" if not fl else "pass" if all(fl) else f"FAIL {fl.count(False)}/{len(fl)}"), list(dict.fromkeys(texts(d, [])))[:2]


def there(): return " ".join(k("get", "issuers.cert-manager.io,clusterissuers.cert-manager.io", "-A", "-o", "name")[1].split()) or "none"
def step(cid, label, cs, dry, verb="deploy"):
    r, why = send(cid, design(cs), dry, label.replace(" ", "-"), verb)
    say(f"RESULT {WHICH} | {label} | {'dry run' if dry else verb}: {r} | in the cluster after it: {there()}")
    for w in why: say("     says:", w[:420])

try:
    if N in sh([B + "kind", "get", "clusters"])[1].split(): say("ABORT: cluster exists already"); raise SystemExit(1)
    must(sh([B + "kind", "create", "cluster", "--name", N, "--image", "kindest/node:v1.37.0", "--kubeconfig", KC, "--wait", "2m"]))
    must(k("create", "namespace", "team-a"))
    must(k("create", "clusterrole", "read-kube-system", "--verb=get", "--resource=namespaces", "--resource-name=kube-system"))
    user("admin", ("*", "cluster-admin"))
    for WHICH in ("base", "pr"):
        say("server binary:", WHICH, sh(["sha256sum", f"/root/a-dry/meshery-{WHICH}"])[1][:16], "| Kubernetes", js(k("version", "-o", "json")[1])["serverVersion"]["gitVersion"])
        c = connect("admin")
        step(c, "1 custom resources without their CRDs", crs(), True)
        step(c, "2 CRDs and custom resources", CRDS + crs(), True)
        step(c, "3 CRDs and custom resources", CRDS + crs(), False)
        step(c, "4 the same design again", CRDS + crs(), True)
        step(c, "5 wrong value with the CRDs installed", CRDS + crs([7]), True)
        k("delete", "crd", "issuers.cert-manager.io", "clusterissuers.cert-manager.io", "--wait=true")
        step(c, "7 wrong value without the CRDs installed", CRDS + crs([7]), True)
        step(c, "8 wrong value without the CRDs installed", CRDS + crs([7]), False)
        k("delete", "crd", "issuers.cert-manager.io", "clusterissuers.cert-manager.io", "--wait=true")
finally:
    lg = sh(["docker", "logs", N + "-srv"])
    with open(f"{OUT}/{WHICH}-server.log", "w") as h: h.write((lg[1] + lg[2])[-150000:])
    sh(["docker", "rm", "-f", N + "-srv"]); sh([B + "kind", "delete", "cluster", "--name", N]); say("cleaned up")
