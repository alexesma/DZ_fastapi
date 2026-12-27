from datetime import date

import pytest

from dz_fastapi.services.one_c_opening_debts import (
    apply_debt_result,
    debt_jobs,
    save_debts,
    send_debts,
)
from tests.test_one_c_vat_invoices import PARTY, bridge


def _row(kind, amount, name="ООО Ромашка"):
    return {"inn": "7700000000", "kind": kind, "amount": amount, "name": name}


@pytest.mark.asyncio
async def test_debts_are_sent_once_and_can_be_replaced(test_session):
    with pytest.raises(ValueError):
        await save_debts(test_session, date(2026, 1, 1), [_row("customer_debt", 1)] * 2)
    await save_debts(test_session, date(2026, 1, 1), [_row("customer_debt", 100, "")])
    with pytest.raises(ValueError):
        await send_debts(test_session)
    await save_debts(test_session, date(2026, 1, 1), [_row("customer_debt", 100)])
    assert await debt_jobs(test_session) == []
    await send_debts(test_session)
    [job] = await debt_jobs(test_session)
    with pytest.raises(ValueError):
        await save_debts(test_session, date(2026, 1, 1), [])

    await apply_debt_result(test_session, {"id": job["id"], "number": "НФНФ-1"})
    assert await debt_jobs(test_session) == []
    saved = await save_debts(test_session, date(2026, 1, 1), [_row("customer_debt", 200)])
    assert saved["status"] == "draft" and saved["number"] == "НФНФ-1"


class _Agent(bridge.Bridge):
    def __init__(self):
        self.sent, self.documents = [], {}

    def everything(self, collection, params=None):
        if collection == "Catalog_Организации":
            return [
                {"Ref_Key": "org", "DeletionMark": False,
                 "ЮридическоеФизическоеЛицо": "ЮридическоеЛицо"},
                {"Ref_Key": "ip", "DeletionMark": False,
                 "ЮридическоеФизическоеЛицо": "ФизическоеЛицо"},
            ]
        if collection == "Catalog_Контрагенты":
            return [{"Ref_Key": PARTY, "DeletionMark": False, "ИНН": "7700000000"}]
        return [{"Ref_Key": "contract", "DeletionMark": False, "Owner": PARTY,
                 "ВидДоговора": "СПокупателем", "Организация_Key": "org"}]

    def document(self, collection, ref):
        return self.documents.get(ref)

    def send(self, path, body=None, method="POST"):
        self.sent.append(path)
        if path.startswith("Document_") and body:
            self.documents[body["Ref_Key"]] = {**body, "Posted": True, "Number": "НФНФ-1"}


def test_agent_builds_one_document():
    agent = _Agent()
    result = agent.opening_debt({
        "ref": PARTY, "date": "2026-01-01T00:00:00",
        "rows": [_row("customer_advance", 50)],
    })
    assert result == {"number": "НФНФ-1"}
    [line] = agent.documents[PARTY]["РасчетыСПокупателями"]
    assert (line["Договор_Key"], line["ПризнакАванса"], line["Сумма"]) == ("contract", True, 50)


def test_sole_proprietor_borrows_a_sample_without_vat():
    class Agent(bridge.Bridge):
        def __init__(self):
            pass

        def odata(self, collection, params=None):
            if collection == "Catalog_СтавкиНДС":
                return [{"Ref_Key": "no-vat", "Ставка": 0, "НеОблагается": True,
                         "DeletionMark": False, "Расчетная": False}]
            return [{"Ref_Key": "old", "Date": "2026-01-01", "Posted": True,
                     "Организация_Key": "org", "ВидОперации": "ПродажаПокупателю"}]

        def document(self, collection, ref):
            return {"НалогообложениеНДС": "ОблагаетсяНДС",
                    "Запасы": [{"ЕдиницаИзмерения": "u", "ЕдиницаИзмерения_Type": "t"}]}

    body = Agent().build_body({
        "organization": "ip", "date": "2026-12-27T12:00:00", "comment": "", "warehouse": "w",
        "lines": [{"product": "p", "quantity": 1, "price": 1, "amount": 1, "vat_rate": None}],
    }, "ref")
    assert body["Организация_Key"] == "ip"
    assert body["НалогообложениеНДС"] == "НеОблагаетсяНДС"
