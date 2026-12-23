import pytest

from dz_fastapi.models.autopart import change_string


@pytest.mark.parametrize(("source", "expected"), [
    ("Стойка Стабилизатора Переднего clkh30", "Стойка стабилизатора переднего CLKH30"),
    ("АВТОЗАПЧАСТЬ ДЛЯ Haval f7", "Автозапчасть для HAVAL F7"),
    ("Кронштейн Шланга Гур HOVER H6", "Кронштейн шланга ГУР HOVER H6"),
    ("Пыльник ШРУСа Нива", "Пыльник ШРУСа Нива"),
    ("Колодка Передняяdongfeng AX7", "Колодка передняяDONGFENG AX7"),
    ("Болт крышки регуляторa фаз", "Болт крышки регуляторa фаз"),
    ("(оригинал) ВАЛ КПП", "(Оригинал) вал КПП"),
    ("Патрубок картерных Газ ГАЗ 3110", "Патрубок картерных газ ГАЗ 3110"),
])
def test_change_string(source, expected):
    assert change_string(source) == expected
    assert change_string(expected) == expected
