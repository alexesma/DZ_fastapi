"""open_csv выбирает кодировку не по первой подошедшей, а по осмысленности текста.

Раньше первая кодировка, при которой файл резался на >1 колонку,
побеждала автоматически — а разделитель колонок это ASCII-символ, он
одинаково режет файл при любой однобайтной кодировке. Из-за этого
кириллический cp1251-файл мог быть прочитан как latin1 и превратиться
в "Äàò÷çàäíõîäà" вместо "Датчик заднего хода" (реальный случай,
всплывший в 598 карточках каталога).
"""

from dz_fastapi.services.process import open_csv


def test_cp1251_file_is_not_misread_as_latin1():
    text = "Бренд;Артикул;Наименование;Цена\nHONDA;12345;Датчик заднего хода;1000\n"
    df = open_csv(text.encode("cp1251"))

    assert df.iloc[1, 2] == "Датчик заднего хода"


def test_utf8_file_still_works():
    text = "Бренд;Артикул;Наименование;Цена\nHONDA;12345;Датчик заднего хода;1000\n"
    df = open_csv(text.encode("utf-8"))

    assert df.iloc[1, 2] == "Датчик заднего хода"


def test_unclosed_quote_does_not_reject_whole_file():
    """Как в прайсе Eurodetal: незакрытая кавычка в последнем поле."""
    lines = ["ПИН;Бренд;Наименование;Наличие;Цена;Кратность;Ссылка"]
    lines += [f"A{i};FOMAR;Накладки;2;100,5;1;" for i in range(200)]
    lines[100] = 'Q1;FOMAR;Накладки (19068);2;4370,84;1;"https://example.kz/a'

    df = open_csv("\r\n".join(lines).encode("cp1251"))

    assert df.shape == (201, 7)
    assert df.iloc[100, 0] == "Q1"
    assert df.iloc[100, 4] == "4370,84"
    assert df.iloc[101, 0] == "A100"


def test_single_undefined_cp1251_byte_keeps_cp1251():
    text = "Артикул;Наименование;Цена\r\n" + "A1;Датчик заднего хода;10\r\n" * 100
    data = text.encode("cp1251") + b"A2;\x98;10\r\n"

    df = open_csv(data)

    assert df.iloc[1, 1] == "Датчик заднего хода"
