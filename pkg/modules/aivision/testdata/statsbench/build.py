"""Run from pkg/modules/aivision. Build a test-only overlay with the original loop."""
import json, pathlib, subprocess, sys, tempfile
root = pathlib.Path.cwd()
def base(file):
    return subprocess.check_output(["git","show",sys.argv[1]+":pkg/modules/aivision/"+file],text=True)
with tempfile.TemporaryDirectory() as tmp:
    out = pathlib.Path(tmp)
    replacements = {}
    def write(name, text):
        (out/name).write_text(text)
        replacements[str(root/name)] = str(out/name)
    name = "read_model_batch.go"
    source = (root/name).read_text()
    old = base(name)
    loop = old[old.index("for _, i := range toPublish"):old.index("updateQuery :=")].replace("s.publishStatistics(", "s.originalStatistics(")
    a = source.index("if err := s.publishStatisticsBatch")
    b = source.index("updateQuery :=",a)
    write(name,source[:a]+"stageStart()\nif original {"+loop+"} else {"+source[a:b]+"}\nstageStop()\n"+source[b:])
    name = "trace_statistics.go"
    old = base(name)
    method = old[old.index("func (s *oceanBaseStore) publishStatistics"):old.index("// insertCallStatisticsRows")].replace("publishStatistics(","originalStatistics(")
    write(name,(root/name).read_text()+method)
    name = "read_model.go"
    source = (root/name).read_text()
    a = source.index("if err := s.publishStatistics(")
    b = source.index("\n\t}",a)+3
    write(name,source[:a]+"stageStart()\nwriteStats:=s.publishStatistics\nif original {writeStats=s.originalStatistics}\n"+source[a:b].replace("s.publishStatistics(","writeStats(")+"\nstageStop()"+source[b:])
    write("stats_compare_test.go",(root/"testdata/statsbench/compare.go").read_text())
    overlay = out/"overlay.json"
    overlay.write_text(json.dumps({"Replace":replacements}))
    subprocess.run(["go","test","-overlay",str(overlay),"-c","-o",sys.argv[2],"."],check=True)
