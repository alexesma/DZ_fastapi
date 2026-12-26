import importlib.util
from datetime import date
from pathlib import Path

import pytest

from dz_fastapi.core.time import now_moscow
from dz_fastapi.models.one_c import OneCEnterpriseConfig, OneCExchangeEvent
from dz_fastapi.services.one_c_receipt_state import shipment_one_c_states
from dz_fastapi.services.one_c_vat_invoices import apply_vat_invoice_result, vat_invoice_jobs

SPEC = importlib.util.spec_from_file_location(
    "unf_bridge",
    Path(__file__).parents[1] / "scripts/one_c_odata_bridge_linux/bridge.py",
)
bridge = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(bridge)

BASIS = "11111111-1111-1111-1111-111111111111"
PARTY = "22222222-2222-2222-2222-222222222222"
REF = "33333333-3333-3333-3333-333333333333"


def _event(event_type, key, posted=True):
    return OneCExchangeEvent(
        entity_type="shipment", entity_id=77, event_type=event_type, payload={},
        idempotency_key=key, ed_unf_ref=BASIS, ed_unf_posted=posted,
        ed_unf_number="DZ000000077", ed_unf_date=now_moscow(), ed_message_no=0,
    )


@pytest.mark.asyncio
async def test_jobs_follow_the_document(test_session):
    test_session.add_all([OneCEnterpriseConfig(id=1), _event("posted", "a")])
    await test_session.commit()
    assert await vat_invoice_jobs(test_session) == []

    config = await test_session.get(OneCEnterpriseConfig, 1)
    config.vat_invoices_since = date(2026, 1, 1)
    await test_session.commit()
    [job] = await vat_invoice_jobs(test_session)
    assert (job["source_id"], job["remove"]) == (77, False)

    await apply_vat_invoice_result(test_session, {
        "kind": "shipment", "source_id": 77, "event_id": job["event_id"],
        "status": "done", "number": "DZ000000077",
    })
    await test_session.commit()
    assert await vat_invoice_jobs(test_session) == []
    states = await shipment_one_c_states(test_session, [77])
    assert states[77]["vat_invoice"]["number"] == "DZ000000077"

    test_session.add(_event("cancelled", "b", posted=False))
    await test_session.commit()
    [job] = await vat_invoice_jobs(test_session)
    assert job["remove"] is True


class _Agent(bridge.Bridge):
    def __init__(self, basis, ours=None):
        self.basis, self.ours, self.sent = basis, ours, []

    def document(self, collection, ref):
        return self.basis if collection == "Document_РасходнаяНакладная" else self.ours

    def everything(self, collection, params=None):
        return []

    def send(self, path, body=None, method="POST"):
        self.sent.append((path, body, method))
        if path == "Document_СчетФактура":
            self.ours = {**body, "Posted": True, "DeletionMark": False}


def _basis(**changes):
    return {
        "Ref_Key": BASIS, "Number": "DZ000000077", "Date": "2026-12-26T10:00:00",
        "Posted": True, "DeletionMark": False, "НалогообложениеНДС": "ОблагаетсяНДС",
        "Контрагент_Key": PARTY, "СуммаДокумента": 122, "Запасы": [{"СуммаНДС": 22}],
        **changes,
    }


def _job(remove=False):
    return {"basis_collection": "Document_РасходнаяНакладная", "basis_ref": BASIS,
            "ref": REF, "remove": remove}


def test_agent_numbers_the_invoice_like_the_sale():
    agent = _Agent(_basis())
    result = agent.vat_invoice(_job(), {})
    assert result["status"] == "done" and result["number"] == "DZ000000077"
    assert agent.sent[0][1]["СуммаНДСДокумента"] == 22


def test_agent_skips_without_vat_and_removes_cancelled():
    agent = _Agent(_basis(НалогообложениеНДС="НеОблагаетсяНДС"))
    assert agent.vat_invoice(_job(), {})["status"] == "skipped"
    assert not agent.sent

    agent = _Agent(_basis(), {"Posted": True, "DeletionMark": False, "Number": "1"})
    assert agent.vat_invoice(_job(remove=True), {})["status"] == "removed"
    assert [method for _, _, method in agent.sent] == ["POST", "PATCH"]
