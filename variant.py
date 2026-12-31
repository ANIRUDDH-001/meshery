import sys
v = sys.argv[1]; P = "src/server/"
def sub(f, a, b):
    s = open(P + f).read(); assert s.count(a) == 1, (f, a); open(P + f, "w").write(s.replace(a, b))
if v == "skip":
    sub("models/pattern/stages/validate.go", "\t\tfor _, component := range data.Pattern.Components {\n",
        "\t\tfor _, component := range data.Pattern.Components {\n\t\t\tif component.Metadata.IsAnnotation {\n\t\t\t\tcontinue\n\t\t\t}\n")
if v == "early":  # the stage of PR 20914
    sub("handlers/design_engine_handler.go", "Add(stages.FillerFor(sip, opts.SkipPrintLogs)).\n", "Add(stages.FillerFor(sip, opts.SkipPrintLogs)).\n\t\t\tAdd(stages.FilterAnnotations()).\n")
    s = open(P + "models/pattern/stages/provision.go").read()
    s += """
func FilterAnnotations() ChainStageFunction {
	return func(data *Data, err error, next ChainStageNextFunction) {
		if err == nil {
			processAnnotations(data.Pattern)
		}
		if next != nil {
			next(data, err)
		}
	}
}
"""
    open(P + "models/pattern/stages/provision.go", "w").write(s)
