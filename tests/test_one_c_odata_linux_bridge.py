from unittest.mock import Mock
from urllib.error import HTTPError, URLError
from uuid import uuid4

import pytest

from scripts.one_c_odata_bridge_linux.bridge import UNF, AuthenticationError, Bridge


@pytest.fixture
def bridge(tmp_path):
    return Bridge({"bridge_token": "a" * 32, "odata_password": "test"}, tmp_path, lambda: True)


def test_odata_is_never_called_without_vpn_route(bridge):
    bridge.vpn_ready = lambda: False
    bridge.opener = Mock()
    with pytest.raises(ConnectionError):
        bridge.odata("Document_РасходнаяНакладная")
    bridge.opener.open.assert_not_called()


def test_authentication_failure_stops_requests(bridge):
    bridge.opener = Mock()
    bridge.opener.open.side_effect = HTTPError(UNF, 402, "Locked", None, None)
    with pytest.raises(AuthenticationError):
        bridge.odata("Document_РасходнаяНакладная")
    assert bridge.opener.open.call_count == 1


def test_document_key_lookup_and_unknown_500_not_missing(bridge):
    ref1, ref2, ref3 = (str(uuid4()) for _ in range(3))
    rows = {ref1: {"Ref_Key": ref1, "Number": "НФ-001", "Date": "2026-01-01",
                   "Posted": True, "DeletionMark": False}}
    calls = []

    def request(base, path, headers, params=None, body=None):
        assert base == UNF
        for ref in (ref1, ref2, ref3):
            if ref in path:
                calls.append(ref)
                if ref in rows:
                    return rows[ref]
                raise HTTPError(UNF, 404 if ref == ref2 else 500, "Error", None, None)
        raise AssertionError(path)

    bridge.request = request
    bridge.api = Mock(return_value={"applied": 1})
    jobs = [{"event_id": index, "message_no": 1, "sent_at": "2026-01-01",
             "previous_received_at": None, "collection": "Document_РасходнаяНакладная",
             "refs": [ref]} for index, ref in enumerate((ref1, ref2, ref3), 1)]
    assert bridge.reconcile(jobs, set())["applied"] == 1
    body = bridge.api.call_args.kwargs["body"]
    assert [row["event_id"] for row in body["items"]] == [1]
    assert [row["event_id"] for row in body["missing"]] == [2]
    assert body["items"][0]["number"] == "НФ-001"
    assert calls == [ref1, ref2, ref3]


def test_history_cursor_does_not_skip_unprocessed_jobs(bridge):
    jobs = [{"event_id": 21}, {"event_id": 22}, {"event_id": 23}]
    bridge.api = Mock(side_effect=[{"items": []}, {"items": jobs, "next_after_id": 0}])
    bridge.reconcile = Mock(side_effect=[{"applied": 0, "processed": 0},
                                         {"applied": 1, "processed": 1}])
    bridge.reconcile_pages(float("inf"))
    assert (bridge.state_dir / "cursor.txt").read_text() == "21"


def test_repeated_write_job_posts_existing_document_without_duplicate(bridge):
    ref = str(uuid4())
    row = {"Ref_Key": ref, "Number": "НФНФ-000004", "Date": "2026-12-23T12:00:00",
           "Posted": False}
    bridge.document = Mock(side_effect=lambda *_: dict(row))
    bridge.send = Mock(side_effect=lambda *_: row.update(Posted=True))
    bridge.build_body = Mock()
    result = bridge.create_document({"ref": ref})
    assert result["number"] == "НФНФ-000004" and result["posted"] is True
    bridge.build_body.assert_not_called()
    assert bridge.send.call_count == 1
    assert "/Post" in bridge.send.call_args.args[0]


def test_new_document_body_uses_job_refs_and_computes_vat(bridge):
    ref, org = str(uuid4()), str(uuid4())
    line = {"ЕдиницаИзмерения": "unit", "ЕдиницаИзмерения_Type": "type"}
    bridge.sample = Mock(return_value=({"ВалютаДокумента_Key": "cur"}, line))
    bridge.odata = Mock(return_value=[{
        "Ref_Key": "vat22", "DeletionMark": False, "Расчетная": False,
        "НеОблагается": False, "Ставка": 22,
    }])
    body = bridge.build_body({
        "organization": org, "counterparty": "party", "contract": "contract",
        "warehouse": "wh", "date": "2026-12-23T12:00:00", "comment": "DragonZap: 1",
        "lines": [{"product": "p", "quantity": 2, "price": 61, "amount": 122, "vat_rate": 22}],
    }, ref)
    assert body["Ref_Key"] == ref and "Number" not in body
    assert body["СуммаДокумента"] == 122
    assert body["Запасы"][0]["СуммаНДС"] == 22
    assert body["Запасы"][0]["СтавкаНДС_Key"] == "vat22"


class FakeUnf:
    """One UNF document that reacts to Unpost, PATCH and Post like the real one."""

    def __init__(self, bridge, lines, posted=True):
        self.ref = str(uuid4())
        self.row = {"Ref_Key": self.ref, "Number": "DZ000000526", "Date": "2026-12-23T12:00:00",
                    "Posted": posted, "DeletionMark": False, "СуммаВключаетНДС": True,
                    "СуммаДокумента": 122, "Запасы": lines}
        self.calls, self.fail = [], None
        bridge.document = lambda *_: dict(self.row)
        bridge.send = self.send
        bridge.odata = Mock(return_value=[{
            "Ref_Key": "vat22", "DeletionMark": False, "Расчетная": False,
            "НеОблагается": False, "Ставка": 22,
        }])

    def send(self, path, body=None, method="POST"):
        action = "PATCH" if method == "PATCH" else path.split("/")[-1].split("?")[0]
        self.calls.append(action)
        if action == self.fail:
            error = HTTPError(UNF, 500, "Error", None, None)
            raise error
        if action == "PATCH":
            self.row.update(body)
        else:
            self.row["Posted"] = action == "Post"

    def job(self, kind="update", quantity=1):
        return {"event_id": 1, "kind": kind, "ref": self.ref,
                "collection": "Document_ЗаказПокупателя", "lines": [
                    {"product": "new", "quantity": 4, "price": 10, "amount": 40, "vat_rate": 22},
                    {"product": "kept", "quantity": quantity, "price": 61,
                     "amount": 61 * quantity, "vat_rate": 22},
                ]}


def order_lines():
    common = {"ЕдиницаИзмерения": "unit", "СтавкаНДС_Key": "vat22", "Цена": 61,
              "Сумма": 61, "СуммаНДС": 11, "Всего": 61, "Резерв": 1, "КлючСвязи": "1"}
    return [{**common, "LineNumber": "1", "Номенклатура_Key": "removed", "Количество": 1},
            {**common, "LineNumber": "2", "Номенклатура_Key": "kept", "Количество": 1,
             "КлючСвязи": "2"}]


def test_update_replaces_lines_and_posts_again(bridge):
    unf = FakeUnf(bridge, order_lines())
    result = bridge.revise_document(unf.job(quantity=2))
    assert unf.calls == ["Unpost", "PATCH", "Post"]
    assert result["done"] is True and result["posted"] is True
    new, kept = unf.row["Запасы"]
    assert (new["Номенклатура_Key"], new["Количество"], new["Всего"]) == ("new", 4, 40)
    assert new["Резерв"] == 0 and new["КлючСвязи"] == "3"
    assert (kept["КлючСвязи"], kept["Количество"], kept["Сумма"]) == ("2", 2, 122)
    assert unf.row["СуммаДокумента"] == 162
    # A repeated job finds the document already changed.
    assert bridge.revise_document(unf.job(quantity=2))["done"] is True
    assert unf.calls == ["Unpost", "PATCH", "Post"]


def test_cancel_only_unposts(bridge):
    unf = FakeUnf(bridge, order_lines())
    result = bridge.revise_document(unf.job("cancel"))
    assert unf.calls == ["Unpost"]
    assert result["done"] is True and result["posted"] is False
    assert len(unf.row["Запасы"]) == 2


def test_rejected_change_restores_posted_document(bridge):
    unf = FakeUnf(bridge, order_lines())
    unf.fail = "PATCH"
    with pytest.raises(HTTPError):
        bridge.revise_document(unf.job())
    assert unf.calls == ["Unpost", "PATCH", "Post"]
    assert unf.row["Posted"] is True


def test_changed_document_that_cannot_be_posted_is_not_done(bridge):
    unf = FakeUnf(bridge, order_lines())
    unf.fail = "Post"
    result = bridge.revise_document(unf.job())
    assert result["done"] is False and "не проведён" in result["error"]


def test_document_that_cannot_be_unposted_is_posted_again_in_place(bridge):
    unf = FakeUnf(bridge, order_lines())
    unf.fail = "Unpost"
    result = bridge.revise_document(unf.job(quantity=2))
    assert unf.calls == ["Unpost", "PATCH", "Post"]
    assert result["done"] is True and result["error"] is None


def test_in_place_change_that_cannot_be_posted_is_rolled_back(bridge):
    unf = FakeUnf(bridge, order_lines())
    before, failed = list(unf.row["Запасы"]), []
    plain_send = unf.send

    def send(path, body=None, method="POST"):
        action = "PATCH" if method == "PATCH" else path.split("/")[-1].split("?")[0]
        if action == "Unpost" or (action == "Post" and not failed):
            if action == "Post":
                failed.append(action)
            unf.calls.append(action)
            raise HTTPError(UNF, 500, "Error", None, None)
        plain_send(path, body, method)

    bridge.send = send
    result = bridge.revise_document(unf.job(quantity=2))
    assert unf.calls == ["Unpost", "PATCH", "Post", "PATCH", "Post"]
    assert result["done"] is False and "прежняя версия" in result["error"]
    assert unf.row["Posted"] is True and unf.row["Запасы"] == before


def test_invoice_lines_are_written_off_the_warehouse_that_has_the_goods(bridge):
    main, orders = str(uuid4()), str(uuid4())
    row = {"СтруктурнаяЕдиница_Key": main, "ПоложениеСклада": "ВШапке", "Запасы": [
        {"Номенклатура_Key": "a", "Количество": 1, "СтруктурнаяЕдиница_Key": main},
        {"Номенклатура_Key": "b", "Количество": 2, "СтруктурнаяЕдиница_Key": main},
    ]}
    bridge.odata = Mock(return_value=[
        {"Номенклатура_Key": "a", "СтруктурнаяЕдиница_Key": main, "КоличествоBalance": 5},
        {"Номенклатура_Key": "b", "СтруктурнаяЕдиница_Key": orders, "КоличествоBalance": 2},
    ])
    bridge.send = Mock()

    bridge.place_on_warehouses("Document_РасходнаяНакладная", "ref", row)

    patch = bridge.send.call_args.args[1]
    assert patch["ПоложениеСклада"] == "ВТабличнойЧасти"
    assert [line["СтруктурнаяЕдиница_Key"] for line in patch["Запасы"]] == [main, orders]


def test_missing_product_card_is_created_once(bridge):
    ref = str(uuid4())
    card = {"kind": "product", "ref": ref, "code": "DZ-5", "article": "A1", "name": "VAG A1"}
    bridge.document = Mock(return_value=None)
    bridge.request = Mock(return_value={"value": [
        {"DeletionMark": True}, {"ТипНоменклатуры": "Запас", "МетодОценки": "ПоСредней"},
    ]})
    bridge.send = Mock()

    bridge.ensure_card(card)

    body = bridge.send.call_args.args[1]
    assert body["Ref_Key"] == ref and body["Code"] == "DZ-5"
    assert body["МетодОценки"] == "ПоСредней"

    bridge.document.return_value = {"Ref_Key": ref}
    bridge.send.reset_mock()
    bridge.ensure_card(card)
    bridge.send.assert_not_called()


@pytest.mark.parametrize("kind, operation, number", [
    ("supplier_return", "ВозвратПоставщику", "DZ000000004"),
    ("customer_order", "ЗаказНаПродажу", "DZ000000045"),
    ("writeoff", None, "DZ000000002"),
    ("shipment", "ПродажаПокупателю", None),
])
def test_body_follows_the_document_kind(bridge, kind, operation, number):
    org = str(uuid4())
    line = {"ЕдиницаИзмерения": "u", "ЕдиницаИзмерения_Type": "t", "КлючСвязи": "1"}
    bridge.sample = Mock(return_value=({"Ответственный_Key": "r", "Номер": "x"}, line))
    bridge.odata = Mock(return_value=[])
    bridge.vat_rate_ref = Mock(return_value="vat")
    job = {"kind": kind, "number": number, "date": "2026-12-23T12:00:00", "comment": "c",
           "organization": org, "warehouse": "w", "counterparty": None, "contract": None,
           "lines": [{"product": "p", "quantity": 2, "price": 61, "amount": 122,
                      "vat_rate": 22}]}

    body = bridge.build_body(job, "ref")

    assert body.get("ВидОперации") == operation and body.get("Number") == number
    assert body["Ответственный_Key"] == "r" and "Номер" not in body
    row = body["Запасы"][0]
    assert ("Цена" in row) is (kind != "writeoff")
    assert row.get("Номенклатура" if kind == "customer_order" else "Номенклатура_Key") == "p"


def test_sample_is_chosen_by_operation(bridge):
    org = str(uuid4())
    rows = [{"Ref_Key": ref, "Date": date, "Posted": True, "Организация_Key": org,
             "ВидОперации": op} for ref, date, op in (
        ("sale", "2026-12-01", "ПродажаПокупателю"),
        ("return", "2026-10-04", "ВозвратПоставщику"))]
    bridge.odata = Mock(return_value=rows)
    bridge.document = Mock(return_value={"Запасы": [{}]})

    bridge.sample("supplier_return", org)

    assert bridge.document.call_args.args[1] == "return"


def test_queued_documents_go_ahead_of_background_work(bridge):
    bridge.write_documents = Mock(side_effect=URLError("down"))
    bridge.revise_documents = Mock()

    bridge.deliver()
    bridge.deliver()

    bridge.write_documents.assert_called_once()


def test_finance_page_sums_debts_sales_and_payments(bridge):
    ref = str(uuid4())

    def odata(collection, params=None):
        if "РасчетыСПокупателями" in collection:
            return [{"Контрагент_Key": ref, "ТипРасчетов": "Долг", "СуммаBalance": 100},
                    {"Контрагент_Key": ref, "ТипРасчетов": "Аванс", "СуммаBalance": -30}]
        if "Продажи" in collection:
            return [{"Контрагент_Key": ref, "СуммаTurnover": 200, "СебестоимостьTurnover": 150}]
        if collection == "Document_ПоступлениеНаСчет":
            return [{"Контрагент_Key": ref, "СуммаДокумента": 40}]
        return []

    bridge.odata = odata
    bridge.document = lambda *_: {"Description": "Клиент"}
    bridge.api = Mock(return_value={})
    bridge.finance_page({"month_start": "2026-12-01T00:00:00"})

    assert bridge.api.call_args.kwargs["body"]["rows"] == [{
        "ref": ref, "name": "Клиент", "customer_debt": 100, "customer_advance": 30,
        "sales": 200, "cost": 150, "paid_in": 40,
    }]


def test_invoice_repeats_the_buyer_order(bridge):
    order = {"Ref_Key": "order", "Контрагент_Key": "partner", "СуммаДокумента": 80,
             "Запасы": [{"Номенклатура": "card", "Количество": 1, "Цена": 80}]}
    body = bridge.invoice_body(order, {"comment": "Заказ 1"})
    assert body["ДокументОснование"] == "order" and body["Контрагент_Key"] == "partner"
    assert body["Запасы"] == [
        {"Номенклатура_Key": "card", "Количество": 1, "Цена": 80, "LineNumber": "1"}
    ]
