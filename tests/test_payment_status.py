from datetime import timedelta

import pytest

from gateway_health import GatewayCircuit
from test_premium_emoji import store

from payment_status import classify_status


@pytest.mark.parametrize("provider,http,reply,data,expected", [
    ("gopay", 200, {"success": False, "message": "Transaction expired"}, {"transaction_status": "expire"}, "expired"),
    ("gopay", 200, {"success": False, "message": "Transaction expired"}, {}, None),
    ("gopay", 200, {"success": False, "message": "Transaction expired"}, {"status": "settlement"}, None),
    ("gopay", 200, {"success": False, "code": "TRANSACTION_NOT_FOUND"}, {}, "not_found"),
    ("gopay", 404, {"success": False, "message": "Not Found"}, {}, None),
    ("gopay", 200, {"success": False, "message": "Upstream down"}, {}, None),
    ("gopay", 429, {"success": False, "message": "Transaction expired"}, {"status": "expired"}, None),
    ("gopay", 200, {"success": True}, {"transaction_status": "pending"}, "waiting"),
    ("gopay", 200, {"success": True}, {"transaction_status": "settlement"}, "completed"),
    ("gopay", 200, {"success": True}, {"transaction_status": "cancel"}, "cancelled"),
    ("shopeepay", 200, {"success": True}, {"paid": True, "order_status": 1}, "completed"),
    ("shopeepay", 200, {"success": True}, {"paid": True, "order_status": 2}, None),
    ("shopeepay", 200, {"success": True}, {"paid": False, "order_status": 2}, "waiting"),
])
def test_classification(provider, http, reply, data, expected):
    assert classify_status(http, reply, data, provider)[0] == expected

def test_health_distinguishes_never_checked_stale_failure_and_recovery():
    now = store.now_wib()
    circuit = GatewayCircuit(1, 10, recovery_successes=2)
    circuit.finish(circuit.begin(0), False, 0)
    assert store._gateway_health_status(None, circuit) == "Belum Diperiksa"
    assert store._gateway_health_status((False, now), circuit).startswith("Gangguan")
    assert store._gateway_health_status((True, now - timedelta(minutes=16)), circuit).startswith("Data Kedaluwarsa")
    circuit.finish(circuit.begin(10), True, 10)
    assert store._gateway_health_status((True, now), circuit).startswith("Pemulihan")
    circuit.finish(circuit.begin(20), True, 20)
    assert store._gateway_health_status((True, now), circuit).startswith("Normal")
