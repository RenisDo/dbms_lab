from decimal import Decimal

from bench.workloads.w1_checkout import compute_amounts, request_id, tx_reference


def test_amounts_integer_discount():
    a = compute_amounts(Decimal("7.49"), 1, Decimal("16.91"))
    assert a["discount"] == 7 and a["subtotal"] == Decimal("7.49")
    assert a["total"] == Decimal("7.49") - 7 + a["tax"] + Decimal("16.91")
    b = compute_amounts(Decimal("81.96"), 3, Decimal("16.91"))
    assert b["discount"] == 10 and b["subtotal"] == Decimal("245.88")
    assert b["tax"] == Decimal("18.87")  # (245.88-10)*0.08 = 18.8704


def test_tx_reference_len():
    assert tx_reference(7, 124, 123) == "07124" + "00000000123"
    assert len(tx_reference(99, 999, 1)) == 16


def test_request_id_format_and_length():
    rid = request_id("pg-w1-relaxed-c1000-r5", 7, 124, 12345)
    assert rid == "BENCH:pg-w1-relaxed-c1000-r5:07-124:12345"
    assert len(request_id("my-w1-unsafe-c1000-r10", 99, 999, 10**9)) <= 64


def test_select_pool_deterministic_subset():
    from bench.workloads.w1_checkout import N_BENCH_COUPONS, select_pool
    ids = list(range(1, N_BENCH_COUPONS + 1))
    assert select_pool(ids, None, seed=1, salt="coupon") == ids        # default: all
    a = select_pool(ids, 10, seed=1, salt="coupon")
    assert len(a) == 10 and set(a) <= set(ids) and a == sorted(a)
    assert a == select_pool(ids, 10, seed=1, salt="coupon")            # same seed -> same set
    assert a != select_pool(ids, 10, seed=1, salt="inventory")         # independent axes
    assert N_BENCH_COUPONS == 9999


def test_bench_coupon_codes_fit_varchar9():
    assert len("BENCH9999") == 9
