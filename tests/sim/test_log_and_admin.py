import json


async def test_admin_log_returns_events_in_seq_order_and_since_filters(make_app, client_for):
    app = make_app()
    async with client_for(app) as client:
        await client.post("/admin/reset", json={"stock": {"SKU-1": 5}})
        await client.post("/orders", json={"id": "o-1", "line_items": [{"sku": "SKU-1", "quantity": 1}]})
        await client.post("/inventory/adjust", json={"sku": "SKU-1", "delta": 1}, headers={"Idempotency-Key": "k"})

        events = (await client.get("/admin/log")).json()["events"]
        seqs = [event["seq"] for event in events]
        assert seqs == sorted(seqs)
        assert [event["type"] for event in events] == ["reset", "order_accepted", "adjust_applied"]

        after_first = (await client.get("/admin/log", params={"since": seqs[0]})).json()["events"]
        assert [event["seq"] for event in after_first] == seqs[1:]


async def test_adjust_event_records_displayed_after(make_app, client_for):
    app = make_app()
    async with client_for(app) as client:
        await client.post("/admin/reset", json={"stock": {"SKU-1": 5}})
        await client.post("/inventory/adjust", json={"sku": "SKU-1", "delta": 2}, headers={"Idempotency-Key": "k"})
        applied = [e for e in (await client.get("/admin/log")).json()["events"] if e["type"] == "adjust_applied"]
        assert applied[0]["displayed_after"] == {"SKU-1": 7}


async def test_events_are_appended_to_the_jsonl_file(make_app, client_for, tmp_path):
    app = make_app()
    async with client_for(app) as client:
        await client.post("/admin/reset", json={"stock": {"SKU-1": 5}})
        await client.post("/orders", json={"line_items": [{"sku": "SKU-1", "quantity": 9}]})

    lines = (tmp_path / "sim.jsonl").read_text(encoding="utf-8").splitlines()
    entries = [json.loads(line) for line in lines]
    assert [entry["type"] for entry in entries] == ["reset", "order_refused"]
    assert all("ts" in entry and "seq" in entry for entry in entries)


async def test_reset_clears_orders_idempotency_and_the_bucket(make_app, client_for, fake_clock):
    app = make_app(clock=fake_clock)
    async with client_for(app) as client:
        await client.post("/admin/reset", json={"stock": {"SKU-1": 5}})
        await client.post("/orders", json={"id": "o-1", "line_items": [{"sku": "SKU-1", "quantity": 1}]})
        for number in range(40):
            await client.post(
                "/inventory/adjust", json={"sku": "SKU-1", "delta": 0}, headers={"Idempotency-Key": f"k-{number}"}
            )

        await client.post("/admin/reset", json={"stock": {"SKU-2": 3}})

        assert (await client.post("/orders/o-1/cancel")).status_code == 404
        assert (await client.get("/inventory")).json() == {"SKU-2": 3}
        again = await client.post(
            "/inventory/adjust", json={"sku": "SKU-2", "delta": 1}, headers={"Idempotency-Key": "k-0"}
        )
        assert again.status_code == 200
        assert again.json() == {"sku": "SKU-2", "quantity": 4}


async def test_config_update_returns_the_effective_config(make_app, client_for):
    app = make_app()
    async with client_for(app) as client:
        response = await client.post("/admin/config", json={"drop_prob": 0.5, "error_prob": 0.25})
        assert response.status_code == 200
        assert response.json()["drop_prob"] == 0.5
        assert response.json()["error_prob"] == 0.25
        assert response.json()["channel_id"] == "a"


async def test_config_rejects_unknown_keys_and_wrong_types(make_app, client_for):
    app = make_app()
    async with client_for(app) as client:
        unknown = await client.post("/admin/config", json={"no_such_key": 1})
        assert unknown.status_code == 422
        wrong_type = await client.post("/admin/config", json={"drop_prob": "lots"})
        assert wrong_type.status_code == 422
        assert app.state.sim.config.drop_prob == 0.0


async def test_config_rejects_a_bucket_that_can_never_admit(make_app, client_for):
    app = make_app()
    async with client_for(app) as client:
        response = await client.post("/admin/config", json={"leak_per_sec": 0})
        assert response.status_code == 422
        assert app.state.sim.config.leak_per_sec == 2.0
