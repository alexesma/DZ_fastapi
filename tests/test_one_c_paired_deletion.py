import pytest

from dz_fastapi.models.one_c import OneCExchangeEvent
from dz_fastapi.services.one_c_enterprise_data_apply import _is_paired_deletion

REF = "780be55d-a651-5cc6-891c-5b32a05b749a"


def _notice(kind):
    return {"object_type": "УдалениеОбъекта",
            "xml": f"<ed:{kind}Ссылка>{REF}</ed:{kind}Ссылка>"}


@pytest.mark.asyncio
async def test_deleting_the_other_kind_of_our_document_is_not_foreign(test_session):
    test_session.add(OneCExchangeEvent(
        entity_type="supplier_receipt", entity_id=1, event_type="posted",
        idempotency_key="paired", payload={"document_id": 1}, ed_unf_ref=REF,
    ))
    await test_session.flush()

    assert await _is_paired_deletion(test_session, _notice("ВозвратТоваровОтПокупателя"), {})
    # удаление самого поступления по-прежнему показываем
    assert not await _is_paired_deletion(test_session, _notice("ПоступлениеТоваровУслуг"), {})


@pytest.mark.asyncio
async def test_return_notice_for_our_shipment_is_not_foreign(test_session):
    test_session.add(OneCExchangeEvent(
        entity_type="shipment", entity_id=2, event_type="posted",
        idempotency_key="paired-shipment", payload={"document_id": 2}, ed_unf_ref=REF,
    ))
    await test_session.flush()

    assert await _is_paired_deletion(test_session, _notice("ВозвратТоваровОтПокупателя"), {})
    assert not await _is_paired_deletion(test_session, _notice("РеализацияТоваровУслуг"), {})
