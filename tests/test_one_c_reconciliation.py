from datetime import date

import pytest

from dz_fastapi.services.one_c_reconciliation import (
    act_jobs,
    apply_act_result,
    render_act,
    request_act,
)


@pytest.mark.asyncio
async def test_act_is_collected_from_unf_and_rendered(test_session):
    with pytest.raises(ValueError, match="позже"):
        await request_act(
            test_session, party_ref="ref", party_name="ООО Ромашка",
            date_from=date(2026, 2, 1), date_to=date(2026, 1, 1),
        )
    act = await request_act(
        test_session, party_ref="ref", party_name="ООО Ромашка",
        date_from=date(2026, 1, 1), date_to=date(2026, 12, 26),
    )
    assert (await act_jobs(test_session))[0]["id"] == act.id
    with pytest.raises(ValueError, match="не готов"):
        await render_act(test_session, act.id)

    await apply_act_result(test_session, {"id": act.id, "opening": 100, "rows": [
        {"date": "2026-03-02T10:00:00", "number": "Р-2", "type": "Document_РасходнаяНакладная",
         "debit": 50, "credit": 0},
        {"date": "2026-03-05T10:00:00", "number": "П-1", "type": "Document_ПоступлениеНаСчет",
         "debit": 0, "credit": 30},
    ]})

    assert await act_jobs(test_session) == []
    html = await render_act(test_session, act.id)
    assert "ООО Ромашка" in html and "Оплата на счёт" in html
    assert "120,00" in html or "120.00" in html
