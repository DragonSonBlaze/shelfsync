import base64
import hashlib
import hmac
import json
import uuid


async def _place_order(client, order_id: str = "o-1", quantity: int = 2) -> None:
    await client.post("/admin/reset", json={"stock": {"SKU-1": 10}})
    response = await client.post(
        "/orders", json={"id": order_id, "line_items": [{"sku": "SKU-1", "quantity": quantity}]}
    )
    assert response.status_code == 201


async def test_create_webhook_has_headers_and_a_verifiable_signature(make_app, client_for):
    app = make_app(SIM_WEBHOOK_SECRET="whsec_test")
    async with client_for(app) as client:
        await _place_order(client)
        await app.state.sim.deliveries.wait_idle()

    [(url, headers, body)] = app.state.sender.calls
    assert url == "http://api:8000/webhooks/a"
    assert headers["Content-Type"] == "application/json"
    assert headers["X-Channel-Topic"] == "orders/create"
    assert str(uuid.UUID(headers["X-Channel-Delivery-Id"])) == headers["X-Channel-Delivery-Id"]
    expected = base64.b64encode(hmac.new(b"whsec_test", body, hashlib.sha256).digest()).decode()
    assert headers["X-Channel-Hmac-Sha256"] == expected

    payload = json.loads(body)
    assert payload["id"] == "o-1"
    assert payload["line_items"] == [{"sku": "SKU-1", "quantity": 2}]
    assert "created_at" in payload


async def test_cancel_webhook_uses_the_cancelled_topic_and_body(make_app, client_for):
    app = make_app()
    async with client_for(app) as client:
        await _place_order(client)
        await client.post("/orders/o-1/cancel")
        await app.state.sim.deliveries.wait_idle()

    topics = [headers["X-Channel-Topic"] for _, headers, _ in app.state.sender.calls]
    assert topics == ["orders/create", "orders/cancelled"]
    cancelled_body = json.loads(app.state.sender.calls[1][2])
    assert set(cancelled_body) == {"id", "cancelled_at"}
    assert cancelled_body["id"] == "o-1"


async def test_drop_prob_one_sends_nothing_and_logs_the_drop(make_app, client_for):
    app = make_app(SIM_DROP_PROB="1")
    async with client_for(app) as client:
        await _place_order(client)
        await app.state.sim.deliveries.wait_idle()

    assert app.state.sender.calls == []
    types = [event["type"] for event in app.state.sim.log.since(0)]
    assert "webhook_dropped" in types


async def test_dup_prob_one_sends_twice_with_the_same_delivery_id(make_app, client_for):
    app = make_app(SIM_DUP_PROB="1")
    async with client_for(app) as client:
        await _place_order(client)
        await app.state.sim.deliveries.wait_idle()

    calls = app.state.sender.calls
    assert len(calls) == 2
    assert calls[0][1]["X-Channel-Delivery-Id"] == calls[1][1]["X-Channel-Delivery-Id"]


async def test_dup_new_id_prob_one_sends_again_with_a_new_delivery_id(make_app, client_for):
    app = make_app(SIM_DUP_NEW_ID_PROB="1")
    async with client_for(app) as client:
        await _place_order(client)
        await app.state.sim.deliveries.wait_idle()

    calls = app.state.sender.calls
    assert len(calls) == 2
    assert calls[0][1]["X-Channel-Delivery-Id"] != calls[1][1]["X-Channel-Delivery-Id"]


async def test_receiver_500_then_200_is_retried_with_the_same_delivery_id(make_app, client_for):
    app = make_app(outcomes=[500, 200])
    async with client_for(app) as client:
        await _place_order(client)
        await app.state.sim.deliveries.wait_idle()

    calls = app.state.sender.calls
    assert len(calls) == 2
    assert calls[0][1]["X-Channel-Delivery-Id"] == calls[1][1]["X-Channel-Delivery-Id"]
    attempts = [
        (event["status"], event["attempt"])
        for event in app.state.sim.log.since(0)
        if event["type"] == "webhook_sent"
    ]
    assert attempts == [(500, 1), (200, 2)]


async def test_connection_error_is_retried_then_given_up(make_app, client_for):
    app = make_app(SIM_WEBHOOK_MAX_ATTEMPTS="2", outcomes=[OSError("refused"), OSError("refused")])
    async with client_for(app) as client:
        await _place_order(client)
        await app.state.sim.deliveries.wait_idle()

    assert len(app.state.sender.calls) == 2
    types = [event["type"] for event in app.state.sim.log.since(0)]
    assert types.count("webhook_sent") == 2
    assert types[-1] == "webhook_failed"


async def test_delays_can_be_zeroed_at_runtime_through_admin_config(make_app, client_for):
    app = make_app(SIM_DELAY_MIN="30", SIM_DELAY_MAX="30", SIM_RETRY_BASE="30")
    async with client_for(app) as client:
        await client.post(
            "/admin/config", json={"delay_min": 0, "delay_max": 0, "retry_base": 0}
        )
        await _place_order(client)
        await app.state.sim.deliveries.wait_idle()

    assert len(app.state.sender.calls) == 1
