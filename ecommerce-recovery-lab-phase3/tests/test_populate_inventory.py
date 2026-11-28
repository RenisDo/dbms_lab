import unittest
from unittest.mock import patch

from populate_inventory import populate_inventory


class PopulateInventoryTests(unittest.TestCase):
    @patch("populate_inventory.commit")
    @patch("populate_inventory.execute")
    @patch("populate_inventory.begin")
    @patch("populate_inventory.connect")
    def test_inserts_requested_unused_pairs(self, connect, begin, execute, commit):
        conn = connect.return_value
        candidates = [
            {"product_id": 10, "warehouse_id": 1},
            {"product_id": 11, "warehouse_id": 1},
        ]
        execute.return_value = (candidates, len(candidates), None)

        result = populate_inventory("postgres", count=2)

        self.assertEqual(result, {"engine": "postgres", "inserted": 2})
        begin.assert_called_once_with(conn, "postgres")
        commit.assert_called_once_with(conn)
        conn.close.assert_called_once_with()
        _, insert_sql, params = execute.call_args_list[1].args
        self.assertIn("INSERT INTO product_inventories", insert_sql)
        self.assertEqual(params, (10, 1, 11, 1))

    @patch("populate_inventory.rollback")
    @patch("populate_inventory.execute")
    @patch("populate_inventory.begin")
    @patch("populate_inventory.connect")
    def test_rolls_back_if_not_enough_pairs(self, connect, begin, execute, rollback):
        conn = connect.return_value
        execute.return_value = ([{"product_id": 10, "warehouse_id": 1}], 1, None)

        with self.assertRaisesRegex(RuntimeError, "only 1"):
            populate_inventory("mysql", count=2)

        rollback.assert_called_once_with(conn)
        self.assertEqual(execute.call_count, 1)
        conn.close.assert_called_once_with()


if __name__ == "__main__":
    unittest.main()
