from decimal import Decimal, InvalidOperation
from io import BytesIO
from xml.etree.ElementTree import ParseError
from zipfile import BadZipFile, ZipFile

from openpyxl import Workbook, load_workbook
from openpyxl.utils.exceptions import InvalidFileException

from dz_fastapi.services.ozon_prices import rubles

HEADERS = ("Бренд", "Артикул", "Наименование", "Кол-во", "Цена Оптовая", "Цена Озон")
MAX_FILE_BYTES = 5 * 1024 * 1024
MAX_ROWS = 20_000


def build_price_workbook(rows):
    workbook = Workbook()
    sheet = workbook.active
    sheet.title = "Товары Ozon"
    sheet.append(HEADERS)
    sheet.freeze_panes = "C2"
    for column, width in zip("ABCDEF", (22, 32, 58, 12, 16, 16), strict=True):
        sheet.column_dimensions[column].width = width
    for number, row in enumerate(rows, start=2):
        sheet.append(tuple(row))
        for column in range(1, 4):
            cell = sheet.cell(number, column)
            if cell.value is not None:
                # Names and articles from the catalogue are literal text.
                cell.data_type = "s"
                if column == 2:
                    cell.number_format = "@"
        for column in (5, 6):
            sheet.cell(number, column).number_format = "0.00"
    sheet.auto_filter.ref = sheet.dimensions
    buffer = BytesIO()
    workbook.save(buffer)
    return buffer.getvalue()


def read_price_workbook(content):
    try:
        with ZipFile(BytesIO(content)) as archive:
            if sum(entry.file_size for entry in archive.infolist()) > 60 * 1024 * 1024:
                raise ValueError("Развёрнутый файл Excel слишком большой")
        workbook = load_workbook(BytesIO(content), read_only=True, keep_links=False)
        try:
            return _read_prices(workbook.active)
        finally:
            workbook.close()
    except (BadZipFile, InvalidFileException, KeyError, OSError, ParseError) as exc:
        raise ValueError("Не удалось прочитать файл .xlsx") from exc


def _read_prices(sheet):
    # Read actual rows even if Excel's saved used range is stale.
    sheet.reset_dimensions()
    rows = sheet.iter_rows(max_col=len(HEADERS))
    if tuple(cell.value for cell in next(rows, ())) != HEADERS:
        raise ValueError("Используйте заголовки Excel, скачанного из Ozon Seller")
    prices = {}
    seen = set()
    for number, row in enumerate(rows, start=2):
        if number > MAX_ROWS + 1:
            raise ValueError(f"Файл содержит больше {MAX_ROWS} строк")
        article, price = row[1], row[5]
        if price.value is None or price.value == "":
            continue
        if (article.data_type != "s" or not article.value.strip()
                or len(article.value.strip()) > 255):
            raise ValueError(f"Строка {number}. Укажите артикул Ozon текстом")
        offer = article.value.strip()
        if offer in seen:
            raise ValueError(f"Строка {number}. Повторяется артикул {offer}")
        if price.data_type not in {"n", "s"}:
            raise ValueError(f"Строка {number}. Введите цену числом без формулы")
        try:
            value = Decimal("".join(str(price.value).split()).replace(",", "."))
        except InvalidOperation:
            value = None
        rounded = rubles(value)
        if rounded is None or rounded != value:
            raise ValueError(f"Строка {number}. Цена должна быть больше 0 и с точностью до копеек")
        prices[offer] = rounded
        seen.add(offer)
    return prices
