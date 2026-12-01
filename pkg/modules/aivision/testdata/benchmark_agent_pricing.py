"""Replay the pre-#143 and candidate pricing entry points against one SQL fixture.

Set SIGNOZ_TEST_OCEANBASE_DSN, SIGNOZ_TEST_AIVISION_BACKEND and optionally
SIGNOZ_TEST_NATIVE_PYTHON. Run from the SigNoz checkout with Python 3.9+.
Only temporary files and the integration test's isolated tables are created.
"""
import argparse
import ast
import json
import os
from pathlib import Path
import subprocess
import tempfile


def source(repo, revision, path):
    return subprocess.check_output(["git", "show", f"{revision}:{path}"], cwd=repo, text=True)


def previous_function(repo, revision, path, name):
    module = source(repo, revision, path)
    node = next(n for n in ast.parse(module).body if isinstance(n, ast.FunctionDef) and n.name == name)
    return ast.get_source_segment(module, node)


CONTROL = '''from contextlib import ExitStack
from pathlib import Path
from unittest.mock import patch
from apps.core.services import model_pricing
from apps.core.tests import test_agent_pricing_live
from apps.core.trace_query.semantics import observations, usage


def load_function(module, name):
    filename = Path(__file__).with_name(name + ".py")
    namespace = vars(module).copy()
    exec(compile(filename.read_text(), str(filename), "exec"), namespace)
    return namespace[name]


class HistoricalPricingTests(test_agent_pricing_live.AgentPricingLiveTests):
    def control_calculator(self):
        # Bind to the same configured fixture endpoint and catalog as the candidate.
        if not hasattr(self, "original_inventory"):
            self.original_inventory = load_function(model_pricing, "native_inventory")
            self.original_usage = load_function(usage, "aggregate_usage")
        stack = ExitStack()
        stack.enter_context(patch.object(model_pricing, "native_inventory", self.original_inventory))
        stack.enter_context(patch.object(usage, "aggregate_usage", self.original_usage))
        stack.enter_context(patch.object(observations, "aggregate_usage", self.original_usage))
        return stack
'''


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--signoz-base", default="2c8d08c745492bb49ebe2c7f573e20c3dd6b5d59")
    parser.add_argument("--ai-vision-base", default="d5a0d846b21c73f9c1bea7202453ac4fe4ee6b4e")
    parser.add_argument("--go", default="go")
    args = parser.parse_args()
    backend = Path(os.environ["SIGNOZ_TEST_AIVISION_BACKEND"]).resolve()
    root = Path(subprocess.check_output(["git", "rev-parse", "--show-toplevel"], text=True).strip())
    ai = Path(subprocess.check_output(["git", "rev-parse", "--show-toplevel"], cwd=backend, text=True).strip())
    package = Path("pkg/modules/aivision")
    window = package / "trace_window.go"
    signature = "func (s *oceanBaseStore) traceWindowRepresentation("
    old = source(root, args.signoz_base, window)
    start = old.index(signature)
    previous = old[start:old.index("\nfunc ", start + len(signature))]
    candidate = (root / window).read_text()
    start = candidate.index("\n", candidate.index(signature))
    dispatch = "\n\tif metricsOnly && p.PricingInventory == pricingDisabled { return s.benchmarkBaseWindow(ctx,org,p,rawOnly,payloadLimit,metricsOnly) }"
    paired = candidate[:start] + dispatch + candidate[start:] + "\n" + previous.replace("traceWindowRepresentation(", "benchmarkBaseWindow(", 1) + "\n"

    with tempfile.TemporaryDirectory() as directory:
        temp = Path(directory)
        (temp / window.name).write_text(paired)
        test = package / "pricing_inventory_integration_test.go"
        entry = '"apps.core.tests.test_agent_pricing_live"'
        fixture = (root / test).read_text()
        if fixture.count(entry) != 1:
            raise ValueError("Django integration test entry point changed")
        (temp / test.name).write_text(fixture.replace(entry, '"paired_pricing.HistoricalPricingTests"'))
        replacements = {str(root / path): str(temp / path.name) for path in (test, window)}
        overlay = temp / "overlay.json"
        overlay.write_text(json.dumps({"Replace": replacements}))
        (temp / "paired_pricing.py").write_text(CONTROL)
        for filename, name in (("services/model_pricing.py", "native_inventory"),
                               ("trace_query/semantics/usage.py", "aggregate_usage")):
            path = (backend / "apps/core" / filename).relative_to(ai)
            (temp / (name + ".py")).write_text(previous_function(ai, args.ai_vision_base, path, name))
        env = os.environ.copy()
        if not env.get("SIGNOZ_TEST_OCEANBASE_DSN"):
            parser.error("SIGNOZ_TEST_OCEANBASE_DSN must select an isolated SQL database")
        env["PYTHONPATH"] = os.pathsep.join(filter(None, (directory, env.get("PYTHONPATH"))))
        env.setdefault("AIVISION_PRICING_BENCH_SAMPLES", "120")
        env.setdefault("AIVISION_PRICING_CHECK_LATENCY", "1")
        subprocess.run([args.go, "test", "-overlay", str(overlay), "./pkg/modules/aivision",
                        "-run", "^TestAgentPricingInventoryLongWindows$", "-count=1", "-v"],
                       cwd=root, env=env, check=True)


if __name__ == "__main__":
    main()
