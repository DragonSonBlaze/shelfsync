import asyncio


async def _count(client, sku: str) -> int:
    return (await client.get(f"/inventory/{sku}")).json()["quantity"]


async def test_new_key_applies_the_delta(make_app, client_for):
    app = make_app()
    async with client_for(app) as client:
        await client.post("/admin/reset", json={"stock": {"SKU-1": 5}})
        response = await client.post(
            "/inventory/adjust", json={"sku": "SKU-1", "delta": 2}, headers={"Idempotency-Key": "k-1"}
        )
        assert response.status_code == 200
        assert response.json() == {"sku": "SKU-1", "quantity": 7}
        assert "idempotent-replayed" not in response.headers


async def test_same_key_and_body_replays_without_a_second_change(make_app, client_for):
    app = make_app()
    async with client_for(app) as client:
        await client.post("/admin/reset", json={"stock": {"SKU-1": 5}})
        body = {"sku": "SKU-1", "delta": 2}
        first = await client.post("/inventory/adjust", json=body, headers={"Idempotency-Key": "k-1"})
        second = await client.post("/inventory/adjust", json=body, headers={"Idempotency-Key": "k-1"})
        assert second.status_code == 200
        assert second.json() == first.json()
        assert second.headers["Idempotent-Replayed"] == "true"
        assert await _count(client, "SKU-1") == 7


async def test_same_key_with_a_different_body_is_422(make_app, client_for):
    app = make_app()
    async with client_for(app) as client:
        await client.post("/admin/reset", json={"stock": {"SKU-1": 5}})
        await client.post(
            "/inventory/adjust", json={"sku": "SKU-1", "delta": 2}, headers={"Idempotency-Key": "k-1"}
        )
        response = await client.post(
            "/inventory/adjust", json={"sku": "SKU-1", "delta": 9}, headers={"Idempotency-Key": "k-1"}
        )
        assert response.status_code == 422
        assert response.json() == {"error": "IDEMPOTENCY_KEY_PARAMETER_MISMATCH"}
        assert await _count(client, "SKU-1") == 7


async def test_same_key_during_latency_is_409(make_app, client_for):
    app = make_app(SIM_ADJUST_LATENCY="0.2")
    async with client_for(app) as client:
        await client.post("/admin/reset", json={"stock": {"SKU-1": 5}})
        body = {"sku": "SKU-1", "delta": 2}
        headers = {"Idempotency-Key": "k-1"}
        first = asyncio.create_task(client.post("/inventory/adjust", json=body, headers=headers))
        await asyncio.sleep(0.05)
        second = await client.post("/inventory/adjust", json=body, headers=headers)
        assert second.status_code == 409
        assert second.json() == {"error": "IDEMPOTENCY_CONCURRENT_REQUEST"}
        assert (await first).status_code == 200
        assert await _count(client, "SKU-1") == 7


async def test_injected_503_leaves_the_count_and_a_retry_applies_once(make_app, client_for):
    app = make_app()
    async with client_for(app) as client:
        await client.post("/admin/reset", json={"stock": {"SKU-1": 5}})
        await client.post("/admin/config", json={"error_prob": 1.0})
        body = {"sku": "SKU-1", "delta": 3}
        failed = await client.post("/inventory/adjust", json=body, headers={"Idempotency-Key": "k-1"})
        assert failed.status_code == 503
        assert await _count(client, "SKU-1") == 5

        await client.post("/admin/config", json={"error_prob": 0.0})
        retried = await client.post("/inventory/adjust", json=body, headers={"Idempotency-Key": "k-1"})
        assert retried.status_code == 200
        assert retried.json() == {"sku": "SKU-1", "quantity": 8}
        assert "idempotent-replayed" not in retried.headers
        assert await _count(client, "SKU-1") == 8


async def test_apply_then_500_applies_once_and_the_retry_replays_the_200(make_app, client_for):
    app = make_app()
    async with client_for(app) as client:
        await client.post("/admin/reset", json={"stock": {"SKU-1": 5}})
        await client.post("/admin/config", json={"apply_then_500_prob": 1.0})
        body = {"sku": "SKU-1", "delta": 3}
        lost = await client.post("/inventory/adjust", json=body, headers={"Idempotency-Key": "k-1"})
        assert lost.status_code == 500
        assert await _count(client, "SKU-1") == 8

        await client.post("/admin/config", json={"apply_then_500_prob": 0.0})
        replayed = await client.post("/inventory/adjust", json=body, headers={"Idempotency-Key": "k-1"})
        assert replayed.status_code == 200
        assert replayed.json() == {"sku": "SKU-1", "quantity": 8}
        assert replayed.headers["Idempotent-Replayed"] == "true"
        assert await _count(client, "SKU-1") == 8


async def test_apply_then_500_is_logged_once_as_applied_and_the_retry_as_replayed(make_app, client_for):
    app = make_app()
    async with client_for(app) as client:
        await client.post("/admin/reset", json={"stock": {"SKU-1": 5}})
        await client.post("/admin/config", json={"apply_then_500_prob": 1.0})
        body = {"sku": "SKU-1", "delta": 3}
        await client.post("/inventory/adjust", json=body, headers={"Idempotency-Key": "k-1"})
        await client.post("/admin/config", json={"apply_then_500_prob": 0.0})
        await client.post("/inventory/adjust", json=body, headers={"Idempotency-Key": "k-1"})

        events = app.state.sim.log.since(0)
        applied = [e for e in events if e["type"] == "adjust_applied" and e["key"] == "k-1"]
        replayed = [e for e in events if e["type"] == "adjust_replayed" and e["key"] == "k-1"]
        assert len(applied) == 1
        assert applied[0]["fault"] == "apply_then_500"
        assert applied[0]["status"] == 500
        assert applied[0]["displayed_after"] == {"SKU-1": 8}
        assert len(replayed) == 1
        assert not [e for e in events if e["type"] == "adjust_error"]


async def test_missing_idempotency_key_is_400(make_app, client_for):
    app = make_app()
    async with client_for(app) as client:
        await client.post("/admin/reset", json={"stock": {"SKU-1": 5}})
        response = await client.post("/inventory/adjust", json={"sku": "SKU-1", "delta": 1})
        assert response.status_code == 400


async def test_unknown_sku_is_404_and_its_replay_is_too(make_app, client_for):
    app = make_app()
    async with client_for(app) as client:
        await client.post("/admin/reset", json={"stock": {"SKU-1": 5}})
        body = {"sku": "NOPE", "delta": 1}
        first = await client.post("/inventory/adjust", json=body, headers={"Idempotency-Key": "k-1"})
        assert first.status_code == 404
        second = await client.post("/inventory/adjust", json=body, headers={"Idempotency-Key": "k-1"})
        assert second.status_code == 404
        assert second.headers["Idempotent-Replayed"] == "true"


async def test_displayed_count_may_go_negative(make_app, client_for):
    app = make_app()
    async with client_for(app) as client:
        await client.post("/admin/reset", json={"stock": {"SKU-1": 5}})
        response = await client.post(
            "/inventory/adjust", json={"sku": "SKU-1", "delta": -8}, headers={"Idempotency-Key": "k-1"}
        )
        assert response.json() == {"sku": "SKU-1", "quantity": -3}


async def test_41st_adjust_is_rate_limited_and_succeeds_after_waiting(make_app, client_for, fake_clock):
    app = make_app(clock=fake_clock)
    async with client_for(app) as client:
        await client.post("/admin/reset", json={"stock": {"SKU-1": 0}})
        for number in range(40):
            response = await client.post(
                "/inventory/adjust",
                json={"sku": "SKU-1", "delta": 1},
                headers={"Idempotency-Key": f"k-{number}"},
            )
            assert response.status_code == 200

        limited = await client.post(
            "/inventory/adjust", json={"sku": "SKU-1", "delta": 1}, headers={"Idempotency-Key": "k-40"}
        )
        assert limited.status_code == 429
        assert int(limited.headers["Retry-After"]) >= 1
        assert await _count(client, "SKU-1") == 40

        fake_clock.now += 1.0
        allowed = await client.post(
            "/inventory/adjust", json={"sku": "SKU-1", "delta": 1}, headers={"Idempotency-Key": "k-40"}
        )
        assert allowed.status_code == 200
        assert await _count(client, "SKU-1") == 41
