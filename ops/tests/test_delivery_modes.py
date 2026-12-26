"""Exercise modes in a throwaway repository using the existing CLI fixture."""
import json
import unittest
if __package__:
    from . import test_delivery as fixture
else:
    import test_delivery as fixture


class LocalModes(unittest.TestCase):
    setUp = fixture.DeliveryCliTests.setUp
    cli = fixture.DeliveryCliTests.cli
    state = fixture.DeliveryCliTests.state
    check = fixture.DeliveryCliTests.check

    def start(self, *args):
        return self.cli('start', '--request', 'Edit a filter', '--requirement', 'see new filter',
                        '--acceptance-command', 'python smoke.py', *args)

    def ok(self, *args):
        rc, out, err = self.cli(*args)
        self.assertEqual(rc, 0, err)
        return out

    def verify(self):
        self.assertEqual(self.check('unit', 'unit')[0], 0)
        self.assertEqual(self.check()[0], 0)
        self.ok('accept', '--requirement-id', 'r1', '--check', 'acceptance')

    def test_standard_single_preflight_snapshot_and_reuse(self):
        rc, _, err = self.start('--mode', 'standard')
        self.assertEqual(rc, 0, err)
        self.assertFalse(self.state()['review_required'])
        self.ok('preflight')
        initial = self.state()['preflight']
        self.source.write_text('changed')
        self.ok('snapshot')
        self.assertEqual(initial, self.state()['preflight'])
        self.verify()
        self.ok('snapshot')  # identical input must not delete valid links
        self.assertIn('LOCAL', self.ok('readiness'))
        self.source.write_text('newer')
        self.assertIn('candidate changed', self.cli('readiness')[2])
        self.ok('snapshot')
        self.assertNotEqual(0, self.cli('readiness')[0])

    def test_standard_requires_initial_preflight_and_final_snapshot(self):
        self.assertEqual(self.start('--mode', 'standard')[0], 0)
        self.assertIn('preflight', self.cli('snapshot')[2])
        self.ok('preflight')
        self.verify()
        self.assertIn('snapshot', self.cli('readiness')[2])
        self.ok('snapshot')
        self.assertIn('LOCAL', self.ok('readiness'))

    def test_standard_does_not_waive_bug_red_or_requested_review(self):
        self.assertEqual(self.start('--mode', 'standard', '--kind', 'bugfix', '--review-required')[0], 0)
        self.ok('preflight')
        self.ok('snapshot')
        self.verify()
        self.assertTrue(self.state()['review_required'])
        self.assertIn('reproduction', self.cli('readiness')[2])

    def test_standard_cannot_stage_or_release(self):
        self.assertNotEqual(self.start('--target','production','--mode','standard')[0], 0)
        self.assertFalse((self.root/'.hermes/delivery/s1/task.json').exists())
        self.assertEqual(self.start('--mode','STANDARD')[0], 0)
        result = self.cli('configure-gates','--integration-requirement','r1','--production-requirement','r2',
                          '--approval','fixture','--cohort','sandbox')
        self.assertIn('FULL', result[2])
        self.assertIn('FULL', self.cli('record-release','--active-revision','0'*40,'--cohort','demo','--evidence','fixture.log')[2])

    def test_full_waiver_and_fast_task_rejected(self):
        for mode in ['full','fast']:
            self.assertNotEqual(self.start('--mode',mode,'--no-review-required','--review-waiver','tiny')[0],0)
        self.assertFalse((self.root/'.hermes/delivery/s1/task.json').exists())
        self.assertEqual(self.start('--mode','full')[0],0)
        self.ok('preflight')
        self.source.write_text('other')
        self.ok('snapshot')
        self.verify()
        self.assertIn('preflight',self.cli('readiness')[2])
        self.ok('preflight')
        self.assertIn('independent review',self.cli('readiness')[2])

    def test_escalate_without_losing_contract(self):
        self.assertEqual(self.start('--mode','standard')[0],0)
        self.ok('preflight')
        self.source.write_text('new')
        self.ok('snapshot')
        self.verify()
        before = self.state()
        self.ok('escalate','--reason','DB change')
        for key in ['request','requirements','checks']:
            self.assertEqual(before[key],self.state()[key])
        self.assertTrue(self.state()['review_required'])
        self.assertEqual(self.state()['mode'],'full')
        self.assertIn('preflight',self.cli('readiness')[2])

    def test_invalid_standard_binding_is_not_a_preflight(self):
        self.assertEqual(self.start('--mode','standard')[0],0)
        self.ok('preflight')
        self.ok('snapshot')
        self.verify()
        self.ok('readiness')
        path = self.root/'.hermes/delivery/s1/task.json'
        data = self.state()
        for key in ['preflight','snapshot','mode']:
            broken = {**data,key:'garbage'}
            path.write_text(json.dumps(broken),encoding='utf-8')
            self.assertNotEqual(self.cli('readiness')[0],0)
