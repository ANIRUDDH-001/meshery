import sys
F = "server/models/pattern/patterns/k8s/k8s.go"
BEFORE = "\terr = kubeClient.ApplyManifest(manifest, meshkube.ApplyOptions{"
MAKE = "\tresource := converter.CreateK8sResourceStructure(&comp)\n\tmanifest, err := yaml.Marshal(resource)"
new = {
    "nothing-arrives": (BEFORE, "\tif !isDel {\n\t\treturn nil\n\t}\n" + BEFORE),
    "undeploy-does-nothing": (BEFORE, "\tif isDel {\n\t\treturn nil\n\t}\n" + BEFORE),
    "value-lost": (MAKE, MAKE.replace("\n", "\n\tdelete(resource, \"data\")\n", 1)),
}
old, text = new[sys.argv[1]]
s = open(F).read()
assert s.count(old) == 1, s.count(old)
open(F, "w").write(s.replace(old, text))
