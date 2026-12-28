import subprocess,sys
v=sys.argv[1]; P='server/models/pattern/planner/planner.go'; K='server/models/pattern/patterns/k8s/k8s.go'; H='server/handlers/design_engine_handler.go'
M={'sa':[('no edge',P,'addDependency(prerequisite.ID.String(), component.ID.String())','_ = prerequisite'),
('every kind waits',P,'if groupKind(c) != "v1/Pod" {','if false {'),
('namespace ignored',P,'if namespace, _ := metadata["namespace"].(string); namespace != "" {','if namespace, _ := metadata["namespace"].(string); namespace == "?" {'),
('no default namespace',P,'\treturn "default"\n','\treturn ""\n'),
('no priority class',P,'spec["priorityClassName"]','spec["x"]'),('no runtime class',P,'spec["runtimeClassName"]','spec["x"]'),
('no deprecated field',P,'spec["serviceAccount"]','spec["x"]')],
'pr':[('undeploy too',K,'if !isDelete && isServedOnlyAfterDeploy(','if isServedOnlyAfterDeploy('),('fix off',K,'if !isDelete && isServedOnlyAfterDeploy(','if false && isServedOnlyAfterDeploy('),
('any declared kind passes',K,'return meta.IsNoMatchError(err)\n}\n\n// dryRunUpdate','_ = err\n\treturn true\n}\n\n// dryRunUpdate'),('any discovery error passes',K,'return meta.IsNoMatchError(err)\n}\n\n// dryRunUpdate','return err != nil\n}\n\n// dryRunUpdate'),
('undeclared kinds pass',K,'opts.RESTMapper == nil || !opts.DeclaredKinds[gvk]','opts.RESTMapper == nil'),
('versions not served count',H,'; served && group','; (served || true) && group'),('other kinds count',H,'cmp == nil || cmp.Component.Kind != "CustomResourceDefinition"','cmp == nil')]}[v]
pk={'sa':['./server/models/pattern/planner'],'pr':['./server/models/pattern/patterns/k8s','./server/handlers']}[v]; bad=0
for n,f,a,b in M:
    s=open(f).read(); assert s.count(a)==1,(n,s.count(a)); open(f,'w').write(s.replace(a,b))
    r=subprocess.run(['go','test',*pk,'-run','CreatePlan' if v=='sa' else 'DryRun|Declared'],capture_output=True,text=True); open(f,'w').write(s)
    o=r.stdout+r.stderr; l=[x.strip() for x in o.split('\n') if '--- FAIL' in x][:3]; ok=r.returncode and l; bad+=not ok
    print('caught' if ok else 'MISSED',n,l or o[-300:],flush=True)
sys.exit(bad>0)
