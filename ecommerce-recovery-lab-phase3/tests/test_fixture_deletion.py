import unittest
from unittest.mock import patch

from workload.batch import delete_fixtures


class FixtureDeletionTests(unittest.TestCase):
    @patch("workload.batch.batch_reset")
    @patch("workload.batch.commit")
    @patch("workload.batch.begin")
    @patch("workload.batch.execute")
    @patch("workload.batch.connect")
    def test_deletes_only_exact_prefix_fixtures_and_their_coupons(
        self, connect, execute, begin, commit, batch_reset,
    ):
        conn = connect.return_value
        execute.side_effect = [
            ([
                {"fixture_name": "phase3_0001", "coupon_id": 101},
                {"fixture_name": "phase3_0002", "coupon_id": 102},
                {"fixture_name": "phase30_0003", "coupon_id": 103},
                {"fixture_name": "crash_recovery_v1", "coupon_id": 1},
            ], 4, None),
            ([], 2, None),
            ([], 2, None),
        ]

        result = delete_fixtures("mysql", "phase3")

        self.assertEqual(result["fixtures_deleted"], 2)
        self.assertEqual(result["coupons_deleted"], 2)
        self.assertTrue(result["product_inventory_rows_kept"])
        batch_reset.assert_called_once_with(
            "mysql",
            [{"fixture_name": "phase3_0001"}, {"fixture_name": "phase3_0002"}],
        )
        self.assertEqual(execute.call_args_list[1].args[2], ("phase3_0001", "phase3_0002"))
        self.assertEqual(execute.call_args_list[2].args[2], (101, 102))
        begin.assert_called_once_with(conn, "mysql")
        commit.assert_called_once_with(conn)


if __name__ == "__main__":
    unittest.main()
