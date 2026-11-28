import unittest
from unittest.mock import patch

from workload.transactions import _lock_order_for_update


class OrderLockingTests(unittest.TestCase):
    def test_order_lock_does_not_lock_shared_status_row(self):
        order = {
            "id": 42,
            "total": 25,
            "coupon_id": 7,
            "order_status_id": 1,
            "user_id": 3,
        }
        with patch(
            "workload.transactions.fetch_one",
            side_effect=[order, {"status_name": "pending"}],
        ) as fetch_one:
            result = _lock_order_for_update(object(), "CRLAB:TEST:W01:000001")

        self.assertEqual(result["status_name"], "pending")
        self.assertEqual(fetch_one.call_count, 2)
        order_sql = fetch_one.call_args_list[0][0][1]
        status_sql = fetch_one.call_args_list[1][0][1]
        self.assertIn("FROM orders", order_sql)
        self.assertIn("FOR UPDATE", order_sql)
        self.assertNotIn("JOIN order_statuses", order_sql)
        self.assertNotIn("FOR UPDATE", status_sql)


if __name__ == "__main__":
    unittest.main()
