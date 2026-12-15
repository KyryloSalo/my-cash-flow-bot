"""Keep the asset-price browser regression and its screenshots in required CI."""
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


class AssetPriceScaleCiTests(unittest.TestCase):
    def test_ci_fetches_exact_baseline_and_runs_asset_acceptance(self):
        workflow = (ROOT / '.github/workflows/deploy.yml').read_text(encoding='utf-8')
        self.assertIn('git fetch --no-tags --depth=1 origin a2e7c8d438a38a707718fceaeea0433538b0b7a3', workflow)
        step = workflow.split('- name: Authenticated every-period asset-price scale acceptance', 1)[1].split('      - name:', 1)[0]
        self.assertIn('set -o pipefail', step)
        self.assertIn('ops/asset_price_scale_acceptance.py', step)
        self.assertIn('tee artifacts/asset-price-scale.log', step)

    def test_ci_uploads_the_runner_actual_synthetic_screenshot_directory(self):
        runner = (ROOT / 'ops/asset_price_scale_acceptance.py').read_text(encoding='utf-8')
        self.assertIn("root/'artifacts/investment-asset-price-scale'", runner)
        workflow = (ROOT / '.github/workflows/deploy.yml').read_text(encoding='utf-8')
        upload = workflow.split('- name: Preserve browser acceptance evidence', 1)[1].split('      - name:', 1)[0]
        for name in ('*.png', 'result.json', 'measurements.json'):
            self.assertIn('artifacts/investment-asset-price-scale/' + name, upload)


if __name__ == '__main__':
    unittest.main()
