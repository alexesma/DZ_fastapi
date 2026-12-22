from datetime import timedelta

import pytest

from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.one_c import OneCExchangeEvent
from dz_fastapi.services.one_c_enterprise_data_export import event_document_ref
from dz_fastapi.services.one_c_exchange_health import exchange_health
from dz_fastapi.services.relay_health import get_email_relay_health_state


@pytest.mark.asyncio
async def test_bridge_only_accepts_current_delivered_exact_guid(
    async_client, test_session, monkeypatch
):
    monkeypatch.setenv("ONE_C_ODATA_BRIDGE_TOKEN", "test-token-" * 4)
    headers = {"X-One-C-Bridge-Token": "test-token-" * 4}
    path = "/1c/odata-bridge"
    sent = now_moscow() - timedelta(minutes=5)
    event = OneCExchangeEvent(
        entity_type="supplier_receipt", entity_id=98765, event_type="posted",
        idempotency_key="odata:test", payload={"document_id": 98765},
        ed_message_no=81, ed_sent_at=sent, ed_transport_confirmed_at=sent,
    )
    test_session.add(event)
    await test_session.commit()
    assert (await async_client.get(f"{path}/pending")).status_code == 401
    response = await async_client.get(f"{path}/pending", headers=headers)
    assert response.status_code == 200
    [job] = response.json()["items"]
    assert job["collection"] == "Document_ПриходнаяНакладная"
    assert job["refs"] == [event_document_ref("supplier_receipt", 98765)]
    observation = {
        "event_id": event.id, "message_no": job["message_no"], "sent_at": job["sent_at"],
        "previous_received_at": job["previous_received_at"], "ref": job["refs"][0],
        "number": "DZ000098765", "date": sent.isoformat(), "posted": True, "deleted": False,
    }
    wrong_ref = dict(observation, ref="aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")
    response = await async_client.post(
        f"{path}/observations", headers=headers, json={"items": [wrong_ref, observation]}
    )
    assert response.json() == {"applied": 1, "skipped": 1}
    await test_session.refresh(event)
    assert event.ed_unf_posted is True
    assert event.ed_unf_received_at is not None
    assert event.ed_unf_ref == observation["ref"]
    response = await async_client.post(
        f"{path}/observations", headers=headers, json={"items": [observation]}
    )
    assert response.json() == {"applied": 0, "skipped": 1}
    response = await async_client.get(f"{path}/pending", headers=headers)
    assert response.json()["items"] == []
    health = await exchange_health(test_session, {})
    assert health["odata_bridge"]["online"] is True
    assert health["odata_bridge"]["last_seen_at"]
    email_health = await get_email_relay_health_state(test_session)
    assert email_health["last_seen_at"] is None
