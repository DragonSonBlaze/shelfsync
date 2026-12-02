from datetime import datetime, timedelta, timezone


async def test_order_lowers_the_count(make_app, client_for):
    app = make_app()
    async with client_for(app) as client:
        await client.post("/admin/reset", json={"stock": {"SKU-1": 10}})
        response = await client.post(
            "/orders", json={"id": "o-1", "line_items": [{"sku": "SKU-1", "quantity": 3}]}
        )
        assert response.status_code == 201
        assert response.json() == {"id": "o-1", "accepted": True}
        item = await client.get("/inventory/SKU-1")
        assert item.json() == {"sku": "SKU-1", "quantity": 7}


async def test_short_stock_is_refused_and_changes_nothing(make_app, client_for):
    app = make_app()
    async with client_for(app) as client:
        await client.post("/admin/reset", json={"stock": {"SKU-1": 2}})
        response = await client.post(
            "/orders", json={"line_items": [{"sku": "SKU-1", "quantity": 3}]}
        )
        assert response.status_code == 409
        assert response.json() == {"accepted": False, "reason": "insufficient", "sku": "SKU-1"}
        assert (await client.get("/inventory/SKU-1")).json()["quantity"] == 2


async def test_repeated_sku_lines_are_checked_cumulatively(make_app, client_for):
    app = make_app()
    async with client_for(app) as client:
        await client.post("/admin/reset", json={"stock": {"SKU-1": 3}})
        response = await client.post(
            "/orders",
            json={"line_items": [{"sku": "SKU-1", "quantity": 2}, {"sku": "SKU-1", "quantity": 2}]},
        )
        assert response.status_code == 409
        assert (await client.get("/inventory/SKU-1")).json()["quantity"] == 3


async def test_order_for_unknown_sku_is_404(make_app, client_for):
    app = make_app()
    async with client_for(app) as client:
        await client.post("/admin/reset", json={"stock": {"SKU-1": 3}})
        response = await client.post("/orders", json={"line_items": [{"sku": "NOPE", "quantity": 1}]})
        assert response.status_code == 404
        assert (await client.get("/inventory")).json() == {"SKU-1": 3}


async def test_default_order_id_follows_channel_and_counter(make_app, client_for):
    app = make_app(SIM_CHANNEL_ID="b", SIM_WEBHOOK_URL="http://api:8000/webhooks/b")
    async with client_for(app) as client:
        await client.post("/admin/reset", json={"stock": {"SKU-1": 5}})
        response = await client.post("/orders", json={"line_items": [{"sku": "SKU-1", "quantity": 1}]})
        assert response.json()["id"] == "b-000001"


async def test_cancel_restores_the_count_and_a_second_cancel_conflicts(make_app, client_for):
    app = make_app()
    async with client_for(app) as client:
        await client.post("/admin/reset", json={"stock": {"SKU-1": 10}})
        await client.post("/orders", json={"id": "o-1", "line_items": [{"sku": "SKU-1", "quantity": 4}]})
        cancelled = await client.post("/orders/o-1/cancel")
        assert cancelled.status_code == 200
        assert (await client.get("/inventory/SKU-1")).json()["quantity"] == 10
        again = await client.post("/orders/o-1/cancel")
        assert again.status_code == 409


async def test_cancel_unknown_order_is_404(make_app, client_for):
    app = make_app()
    async with client_for(app) as client:
        response = await client.post("/orders/missing/cancel")
        assert response.status_code == 404


async def test_orders_list_filters_by_since_and_shows_cancellations(make_app, client_for):
    app = make_app()
    async with client_for(app) as client:
        await client.post("/admin/reset", json={"stock": {"SKU-1": 10}})
        await client.post("/orders", json={"id": "o-1", "line_items": [{"sku": "SKU-1", "quantity": 1}]})
        await client.post("/orders/o-1/cancel")
        await client.post("/orders", json={"id": "o-2", "line_items": [{"sku": "SKU-1", "quantity": 1}]})

        everything = (await client.get("/orders")).json()["orders"]
        by_id = {order["id"]: order for order in everything}
        assert set(by_id) == {"o-1", "o-2"}
        assert by_id["o-1"]["cancelled_at"] is not None
        assert by_id["o-2"]["cancelled_at"] is None

        earlier = datetime.now(timezone.utc) - timedelta(hours=1)
        assert len((await client.get("/orders", params={"since": earlier.isoformat()})).json()["orders"]) == 2
        later = datetime.now(timezone.utc) + timedelta(hours=1)
        assert (await client.get("/orders", params={"since": later.isoformat()})).json()["orders"] == []


async def test_set_with_matching_or_null_change_from_sets_the_count(make_app, client_for):
    app = make_app()
    async with client_for(app) as client:
        await client.post("/admin/reset", json={"stock": {"SKU-1": 5}})
        matching = await client.post(
            "/inventory/set", json={"sku": "SKU-1", "quantity": 9, "change_from": 5}
        )
        assert matching.status_code == 200
        assert matching.json() == {"sku": "SKU-1", "quantity": 9}
        unconditional = await client.post(
            "/inventory/set", json={"sku": "SKU-1", "quantity": 1, "change_from": None}
        )
        assert unconditional.status_code == 200
        assert (await client.get("/inventory/SKU-1")).json()["quantity"] == 1


async def test_set_with_mismatched_change_from_is_409_with_current(make_app, client_for):
    app = make_app()
    async with client_for(app) as client:
        await client.post("/admin/reset", json={"stock": {"SKU-1": 5}})
        response = await client.post(
            "/inventory/set", json={"sku": "SKU-1", "quantity": 9, "change_from": 4}
        )
        assert response.status_code == 409
        assert response.json() == {"error": "CHANGE_FROM_MISMATCH", "current": 5}
        assert (await client.get("/inventory/SKU-1")).json()["quantity"] == 5


async def test_set_for_unknown_sku_is_404(make_app, client_for):
    app = make_app()
    async with client_for(app) as client:
        response = await client.post("/inventory/set", json={"sku": "NOPE", "quantity": 1})
        assert response.status_code == 404


async def test_inventory_lists_every_count(make_app, client_for):
    app = make_app()
    async with client_for(app) as client:
        await client.post("/admin/reset", json={"stock": {"SKU-1": 3, "SKU-2": 0}})
        assert (await client.get("/inventory")).json() == {"SKU-1": 3, "SKU-2": 0}
        assert (await client.get("/inventory/SKU-9")).status_code == 404
