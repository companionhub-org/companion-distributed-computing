import unittest

from distributed.compute import valid_result


class IntegralBoundsTest(unittest.TestCase):
    def test_rejects_out_of_range_results_without_float_conversion(self):
        args = {"start": 0, "end": 1, "size": 1}
        for value in (10**400, -(10**400), float("nan"), float("inf"), True):
            with self.subTest(value=value):
                self.assertFalse(valid_result("integral", args, value))
        self.assertTrue(valid_result("integral", args, 4))


class CoordinatorBoundsTest(unittest.TestCase):
    def test_invalid_measurements_and_cutoffs_leave_coordinator_usable(self):
        from distributed.state import State

        state = State(":memory:")
        self.addCleanup(state.db.close)
        for value in (10**400, -(10**400), float("nan"), float("-inf"), True):
            with self.subTest(value=value):
                with self.assertRaises(ValueError):
                    state.complete("node", "task", "token", cpu_seconds=value)
                with self.assertRaises(ValueError):
                    state.prune(value)
        self.assertEqual(state.db.execute("SELECT 1").fetchone()[0], 1)
