from dz_fastapi.services.one_c_shipment_chain import compare_shipment_with_upd
from dz_fastapi.services.upd_xml import UpdXmlDocument, UpdXmlItem


def _upd(*items, total=None):
    return UpdXmlDocument(
        items=[
            UpdXmlItem(
                line_number=index,
                name="x",
                oem_number="A",
                quantity=qty,
                price=None,
                total_with_vat=amount,
            )
            for index, (qty, amount) in enumerate(items, start=1)
        ],
        total_with_vat=total,
    )


def test_matching_lines_and_total_have_no_problems():
    lines = [{"quantity": 2, "price": "100"}, {"quantity": 1, "price": "50.5"}]
    assert compare_shipment_with_upd(lines, _upd((2, 200.0), (1, 50.5), total=250.5)) == []


def test_quantity_amount_and_total_mismatches_name_the_line():
    lines = [{"quantity": 2, "price": "100"}, {"quantity": 1, "price": "50"}]
    problems = compare_shipment_with_upd(lines, _upd((3, 200.0), (1, 60.0), total=999.0))
    fields = {(p["field"], p["line"]) for p in problems}
    assert ("quantity", 1) in fields
    assert ("amount", 2) in fields
    assert ("total", None) in fields


def test_different_line_count_is_reported_and_skips_total():
    problems = compare_shipment_with_upd(
        [{"quantity": 1, "price": "10"}], _upd((1, 10.0), (1, 10.0), total=20.0)
    )
    assert [p["field"] for p in problems] == ["lines"]


async def _shipment(session):
    from dz_fastapi.models.inventory import ShipmentDocument

    shipment = ShipmentDocument(doc_number="SHP-T-1")
    session.add(shipment)
    await session.flush()
    return shipment


def _posted_event(shipment_id: int, key: str):
    from dz_fastapi.models.one_c import OneCExchangeEvent, OneCExchangeEventStatus

    return OneCExchangeEvent(
        entity_type="shipment",
        entity_id=shipment_id,
        event_type="posted",
        payload={},
        idempotency_key=key,
        status=OneCExchangeEventStatus.PENDING,
    )


async def test_chain_without_events_warns_but_stays_consistent(test_session):
    from dz_fastapi.services.one_c_shipment_chain import shipment_chain

    shipment = await _shipment(test_session)
    chain = await shipment_chain(test_session, shipment.id)
    assert chain["consistent"] is True
    assert chain["unf"] is None and chain["upd"] is None
    assert [p["field"] for p in chain["problems"]] == ["unf"]


async def test_two_posted_events_make_chain_inconsistent_and_listed_as_duplicate(test_session):
    from dz_fastapi.services.one_c_shipment_chain import duplicate_chains, shipment_chain

    shipment = await _shipment(test_session)
    test_session.add_all(
        [_posted_event(shipment.id, "chain:a"), _posted_event(shipment.id, "chain:b")]
    )
    await test_session.flush()
    chain = await shipment_chain(test_session, shipment.id)
    assert chain["consistent"] is False
    assert "unf_duplicate" in {p["field"] for p in chain["problems"]}
    assert (await duplicate_chains(test_session))["unf_duplicates"] == [
        {"shipment_id": shipment.id, "events": 2}
    ]
