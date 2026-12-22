"""Лист сборки Ozon и артикулы с DZ."""

from dz_fastapi.models.autopart import AutoPart
from dz_fastapi.models.brand import Brand
from dz_fastapi.services.ozon_auto_stock import cross_group
from dz_fastapi.services.ozon_batch import pick_place


def test_one_cell_when_it_has_enough():
    cells = [("A-1", 1), ("B-2", 5)]
    assert pick_place(cells, 3) == "B-2"
    assert pick_place(cells, 8) == "A-1 (1), B-2 (5)"
    assert pick_place([], 1) == ""


async def test_dragonzap_article_includes_its_dz_twin(test_session):
    own, other = Brand(name="DRAGONZAP"), Brand(name="HAVAL TEST")
    test_session.add_all([own, other])
    await test_session.flush()
    parts = [
        AutoPart(brand_id=brand.id, oem_number=oem, name=oem)
        for brand, oem in (
            (own, "1003011E00"), (own, "DZ1003011E00"),
            (other, "1003011E00"), (other, "DZ1003011E00"),
        )
    ]
    test_session.add_all(parts)
    await test_session.commit()
    ids = [part.id for part in parts]

    assert await cross_group(test_session, ids[0]) == [ids[0], ids[1]]
    assert await cross_group(test_session, ids[1]) == [ids[1], ids[0]]
    assert await cross_group(test_session, ids[2]) == [ids[2]]
