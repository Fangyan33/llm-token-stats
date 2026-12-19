"""检查最终 Chart 归档的默认镜像，确保多次打包相互独立。"""
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

import yaml

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "scripts"))
import package_distribution as package


class PackageTests(unittest.TestCase):
    def test_chart_images(self):
        source = ROOT / "helm/standalone-envoy/values.yaml"
        original = source.read_bytes()
        for tag in ("v1.2.3", "012345678901"):
            with self.subTest(tag=tag), tempfile.TemporaryDirectory() as directory:
                output = Path(directory)
                images = {key: f"registry.test:5000/{key}:{tag}"
                          for key in ("gateway", "observer", "counter-service", "auth-simulator")}
                charts = package.package_charts(output, images)
                self.assertEqual(set(charts), {"standalone-common", "standalone-envoy"})
                archive = output / charts["standalone-envoy"]["path"]
                raw = subprocess.check_output(["helm", "show", "values", archive])
                values = yaml.safe_load(raw)
                for section, key in [("", "gateway"), ("observer", "observer"),
                                     ("counter_service", "counter-service"), ("auth", "auth-simulator"),
                                     ("epp", "epp")]:
                    image = (values[section] if section else values)["image"]
                    self.assertEqual(image["repository"] + ":" + image["tag"],
                                     images.get(key, package.standalone_epp.IMAGE))
                self.assertIn("# 本地默认", raw.decode())
                self.assertEqual(source.read_bytes(), original)
