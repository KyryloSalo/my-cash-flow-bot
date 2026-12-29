from pathlib import Path
import unittest


class PriceCutoverOrder(unittest.TestCase):
    def test_guard_before_stop_and_after_quiescing_writers(self):
        script = (Path(__file__).resolve().parents[2] / "deploy_v0_on_vps.sh").read_text(encoding="utf8")
        checks = "run --rm --no-deps --pull never -T worker python manage.py check_199_cutover"
        self.assertEqual(script.count(checks), 2)
        steps = [
            script.index("backup_receipt.py"),
            script.index("docker load --input"),
            script.index("verify-images"),
            script.index('[[ -n "$PREVIOUS_RELEASE_ID" ]]'),
            script.index(checks),
            script.index('release_artifact.py" install'),
            script.index("trap rollback_stop ERR"),
            script.index('compose_at "$OLD_PROJECT" stop'),
            script.rindex(checks),
            script.index('mv -Tf "$ROOT/.current-'),
            script.index("rm -sf schema"),
        ]
        self.assertEqual(steps, sorted(steps))
