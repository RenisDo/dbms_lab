import unittest
from unittest.mock import call, patch

from main import build_parser
from workload.batch import provision_fixtures


class FixtureProvisioningTests(unittest.TestCase):
    def test_cli_defaults_coupon_minimum_to_zero_and_product_minimum_to_ten(self):
        args = build_parser().parse_args([
            "fixtures", "provision", "--engine", "mysql", "--count", "1",
        ])

        self.assertEqual(args.coupon_minimum, 0)
        self.assertEqual(args.product_minimum, 10)

    @patch("workload.batch.ensure_fixture_unique_indexes")
    @patch("workload.batch.commit")
    @patch("workload.batch.begin")
    @patch("workload.batch.execute")
    @patch("workload.batch.fetch_one")
    @patch("workload.batch.connect")
    def test_product_price_filter_is_independent_of_coupon_minimum(
        self, connect, fetch_one, execute, begin, commit, ensure_indexes,
    ):
        conn = connect.return_value
        candidate = {
            "product_inventory_id": 25,
            "product_id": 7,
            "warehouse_id": 2,
            "product_price": 12,
        }
        execute.side_effect = [
            ([candidate], 1, None),
            ([], 0, None),
            ([], 1, None),
            ([], 0, None),
            ([], 1, None),
        ]
        fetch_one.side_effect = [
            {
                "user_id": 3,
                "billing_address_id": 4,
                "shipping_address_id": 5,
                "shipping_method_id": 6,
            },
            {"n": 2},
            None,
            {"id": 81},
            {
                "product_id": 7,
                "quantity_on_hand": 100,
                "quantity_reserved": 0,
            },
        ]

        provision_fixtures(
            "mysql",
            count=1,
            fixture_prefix="safe_price",
            coupon_minimum=0,
            product_minimum=10,
        )

        self.assertEqual(execute.call_args_list[0].args[2], (10,))
        self.assertEqual(
            fetch_one.call_args_list[2],
            call(conn, "SELECT id FROM discount_coupons WHERE code = %s", ("RL0000001",)),
        )
        self.assertIn("FROM product_inventories", fetch_one.call_args_list[-1].args[1])
        self.assertEqual(fetch_one.call_args_list[-1].args[2], (25,))
        coupon_insert = execute.call_args_list[2]
        self.assertEqual(coupon_insert.args[2], ("RL0000001", 0, 100))
        commit.assert_called_once_with(conn)
        conn.close.assert_called_once_with()


if __name__ == "__main__":
    unittest.main()
