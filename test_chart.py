import itertools
import os
import shutil
import subprocess
import tempfile
import unittest

CHART = os.path.join(os.path.dirname(os.path.abspath(__file__)), "ark-revenium-bridge")
SCRIPT = os.path.join(CHART, "bridge.py")
SCRIPT_KEY = "  bridge.py: |"
SCRIPT_INDENT = " " * 4
REFUSAL = "bridge.py is missing or empty in the chart folder"


def render_config_maps(chart):
    with tempfile.TemporaryDirectory() as home:
        return subprocess.run(
            ["helm", "template", "bridge", chart, "--show-only", "templates/configmap.yaml"],
            env={"PATH": os.environ["PATH"], "HOME": home},
            capture_output=True,
            text=True,
            encoding="utf-8",
        )


def script_in(manifest):
    lines = iter(manifest.split("\n"))
    for line in lines:
        if line.startswith(SCRIPT_KEY):
            break
    block = itertools.takewhile(lambda line: not line or line.startswith(SCRIPT_INDENT), lines)
    return "\n".join(line[len(SCRIPT_INDENT):] for line in block)


@unittest.skipUnless(shutil.which("helm"), "helm is not installed")
class ChartScriptTest(unittest.TestCase):
    def test_the_chart_carries_the_repository_script(self):
        render = render_config_maps(CHART)
        self.assertEqual(render.returncode, 0, render.stderr)

        carried = script_in(render.stdout).rstrip("\n")

        self.assertTrue(carried.strip(), "the chart carries no script")
        with open(SCRIPT, encoding="utf-8") as script:
            expected = script.read().rstrip("\n")
        self.assertTrue(carried == expected, "the chart's script differs from bridge.py")

    def test_a_chart_without_a_script_does_not_render(self):
        cases = {
            "missing": None,
            "empty": "",
            "only white space": " \n\t\n",
        }
        for name, content in cases.items():
            with self.subTest(name), tempfile.TemporaryDirectory() as folder:
                chart = shutil.copytree(CHART, os.path.join(folder, "chart"))
                script = os.path.join(chart, "bridge.py")
                if content is None:
                    if os.path.exists(script):
                        os.remove(script)
                else:
                    with open(script, "w", encoding="utf-8") as replacement:
                        replacement.write(content)

                render = render_config_maps(chart)

                self.assertNotEqual(render.returncode, 0)
                self.assertIn(REFUSAL, render.stderr)


@unittest.skipUnless(shutil.which("helm"), "helm is not installed")
class ChartCollectorTest(unittest.TestCase):
    def test_a_collector_restart_keeps_the_trace_file(self):
        render = render_config_maps(CHART)
        self.assertEqual(render.returncode, 0, render.stderr)

        self.assertIn(
            "      file:\n        path: /var/log/otel/ark-traces.jsonl\n        append: true\n", render.stdout
        )


if __name__ == "__main__":
    unittest.main()
