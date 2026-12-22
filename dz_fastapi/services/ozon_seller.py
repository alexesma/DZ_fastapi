import base64
import binascii
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal, InvalidOperation
from enum import StrEnum
from typing import Any
from zoneinfo import ZoneInfo

import httpx

OZON_URL = "https://api-seller.ozon.ru"
MOSCOW = ZoneInfo("Europe/Moscow")
PAGE_SIZE = 200
LIST_PAGE_SIZE = 100  # /v4/posting/fbs/list и /v3/posting/fbo/list принимают limit только 1..100
MAX_PAGES = 100


class Dataset(StrEnum):
    FBS = "fbs"
    FBO = "fbo"
    RETURNS = "returns"
    PRODUCTS = "products"
    WAREHOUSES = "warehouses"
    FINANCE = "finance"
    CASH_FLOW = "cash-flow"
    CARRIAGES = "carriages"
    STOCK = "stock"


class OzonError(Exception):
    pass


def objects(data: Any, key: str | None = None) -> list[dict]:
    if key is not None and isinstance(data, dict):
        data = data.get(key)
    if not isinstance(data, list) or not all(isinstance(item, dict) for item in data):
        raise OzonError("Ozon вернул ответ неожиданного формата.")
    return data


def fields(item: dict, *keys: str) -> dict:
    return {key: item[key] for key in keys if key in item}


def utc_boundary(day: date, end: bool = False) -> str:
    boundary = datetime.combine(day, time.max if end else time.min, MOSCOW)
    if end:
        boundary = min(boundary, datetime.now(MOSCOW))
    return boundary.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def reason(response: httpx.Response) -> str:
    path = response.request.url.path
    try:
        message = response.json().get("message")
    except (ValueError, AttributeError):
        return f" — {path}"
    if not isinstance(message, str) or not message.strip():
        return f" — {path}"
    return f" ({message.strip()[:300]}) — {path}"


class OzonSeller:
    def __init__(self, http: httpx.AsyncClient):
        self.http = http

    async def request(
        self, path: str, payload: dict | None, method: str = "POST"
    ) -> httpx.Response:
        try:
            if method == "GET":
                response = await self.http.get(path)
            else:
                response = await self.http.post(path, json=payload)
            response.raise_for_status()
            return response
        except httpx.HTTPStatusError as exc:
            status = exc.response.status_code
            if status in {401, 403}:
                raise OzonError("Ozon отклонил доступ. Проверьте ключ и его права.") from None
            if status == 429:
                raise OzonError("Ozon ограничил частоту запросов. Повторите позже.") from None
            raise OzonError(f"Ozon вернул HTTP {status}{reason(exc.response)}.") from None
        except (httpx.RequestError, ValueError):
            raise OzonError("Ответ Ozon не получен или повреждён.") from None

    async def post(self, path: str, payload: dict | None, method: str = "POST") -> dict:
        response = await self.request(path, payload, method)
        if not response.content.strip():
            return {}
        try:
            data = response.json(parse_float=str)
        except ValueError:
            snippet = response.text[:120].replace("\n", " ")
            raise OzonError(
                f"Ozon вернул ответ неожиданного формата — {path}: {snippet}"
            ) from None
        if not isinstance(data, dict):
            raise OzonError(f"Ozon вернул ответ неожиданного формата — {path}.")
        return data

    async def check_access(self) -> dict:
        return fields(await self.post("/v1/roles", {}), "expires_at")

    async def postings(self, dataset: Dataset, since: str, to: str) -> list[dict]:
        body = {"dir": "DESC", "filter": {"since": since, "to": to}, "limit": LIST_PAGE_SIZE}
        if dataset == Dataset.FBS:
            rows = await self.paginate("/v4/posting/fbs/list", body, "postings", "cursor")
            await self.attach_images(rows)
            return rows

        rows = []
        for page in range(MAX_PAGES):
            response = await self.post(
                "/v3/posting/fbo/list", {**body, "offset": page * LIST_PAGE_SIZE}
            )
            batch = objects(response, "result")
            rows.extend(batch)
            if len(batch) < LIST_PAGE_SIZE:
                await self.attach_images(rows)
                return rows
        raise OzonError("Слишком много отправлений. Выберите более короткий период.")

    async def attach_images(self, postings: list[dict]) -> None:
        """Фото товаров для списка заказов. Это справка: сбой не должен ломать загрузку."""
        offers = sorted(
            {
                product["offer_id"]
                for posting in postings
                for product in posting.get("products") or []
                if isinstance(product, dict) and isinstance(product.get("offer_id"), str)
            }
        )
        images: dict[str, list[str]] = {}
        try:
            for start in range(0, len(offers), 500):
                response = await self.post(
                    "/v3/product/info/list", {"offer_id": offers[start:start + 500]}
                )
                for item in response.get("items") or []:
                    urls = [
                        url
                        for key in ("primary_image", "images")
                        for url in (
                            item.get(key) if isinstance(item.get(key), list) else [item.get(key)]
                        )
                        if isinstance(url, str) and url.startswith("http")
                    ]
                    if urls and isinstance(item.get("offer_id"), str):
                        images[item["offer_id"]] = list(dict.fromkeys(urls))[:10]
        except OzonError:
            return
        for posting in postings:
            for product in posting.get("products") or []:
                if isinstance(product, dict) and product.get("offer_id") in images:
                    product["images"] = images[product["offer_id"]]

    async def paginate(
        self,
        path: str,
        body: dict,
        key: str,
        cursor_key: str,
    ) -> list[dict]:
        rows = []
        seen = set()
        for _ in range(MAX_PAGES):
            response = await self.post(path, body)
            batch = objects(response, key)
            rows.extend(batch)
            cursor = response.get(cursor_key)
            has_next = response.get("has_next")
            if has_next is False or (has_next is None and (not batch or not cursor)):
                return rows
            if key == "returns" and not cursor and batch:
                cursor = batch[-1].get("id")
            if not isinstance(cursor, (str, int)) or not cursor or cursor in seen or not batch:
                raise OzonError("Ozon вернул некорректный курсор. Загрузка прервана.")
            seen.add(cursor)
            body = {**body, cursor_key: cursor}
        raise OzonError("Слишком много страниц Ozon. Загрузка прервана.")

    async def load(self, dataset: Dataset, start: date, end: date) -> list[dict]:
        if dataset in {Dataset.FBS, Dataset.FBO}:
            return await self.postings(dataset, utc_boundary(start), utc_boundary(end, end=True))
        if dataset == Dataset.RETURNS:
            return await self.paginate(
                "/v1/returns/list",
                {
                    "limit": PAGE_SIZE,
                    "filter": {
                        "visual_status_change_moment": {
                            "time_from": utc_boundary(start),
                            "time_to": utc_boundary(end, end=True),
                        }
                    },
                },
                "returns",
                "last_id",
            )
        if dataset == Dataset.PRODUCTS:
            return await self.paginate(
                "/v4/product/info/stocks",
                {"limit": PAGE_SIZE, "filter": {"visibility": "ALL"}, "cursor": ""},
                "items",
                "cursor",
            )
        if dataset == Dataset.WAREHOUSES:
            return await self.paginate(
                "/v2/warehouse/list",
                {"limit": 100, "cursor": ""},
                "warehouses",
                "cursor",
            )
        if dataset == Dataset.FINANCE:
            response = await self.post("/v1/finance/accrual/types", {})
            names = {
                str(item["id"]): item.get("description") or item.get("name")
                for item in objects(response, "accrual_types")
                if item.get("id") is not None
            }
            rows = []
            for offset in range((end - start).days + 1):
                day = str(start + timedelta(days=offset))
                accruals = await self.paginate(
                    "/v1/finance/accrual/by-day",
                    {"date": day, "last_id": ""},
                    "accruals",
                    "last_id",
                )
                rows.append({"date": day, "accruals": finance_entries(accruals, names)})
            return rows
        if dataset == Dataset.CASH_FLOW:
            return await self.cash_flow(start, end)
        raise ValueError(f"Unexpected dataset: {dataset}")

    async def cash_flow(self, start: date, end: date) -> list[dict]:
        rows = []
        dates = {"from": utc_boundary(start), "to": utc_boundary(end, end=True)}
        for page in range(1, MAX_PAGES + 1):
            response = await self.post(
                "/v1/finance/cash-flow-statement/list",
                {
                    "date": dates,
                    "page": page,
                    "page_size": 1,
                    "with_details": True,
                },
            )
            result = response.get("result")
            batch = objects(result, "cash_flows")
            page_count = result.get("page_count")
            if not isinstance(page_count, int) or page_count < 0:
                raise OzonError("Ozon вернул некорректное число страниц финансового отчёта.")
            details = [
                item
                for item in (
                    result.get("details")
                    if isinstance(result.get("details"), list)
                    else [result.get("details")]
                )
                if isinstance(item, dict)
            ]
            for row in batch:
                period = row.get("period") if isinstance(row.get("period"), dict) else {}
                record = fields(
                    row,
                    "currency_code",
                    "orders_amount",
                    "returns_amount",
                    "commission_amount",
                    "item_delivery_and_return_amount",
                    "services_amount",
                )
                period_id = period.get("id")
                if (
                    isinstance(period_id, bool)
                    or not isinstance(period_id, (int, str))
                    or not period_id
                ):
                    period_id = f"{period.get('begin')}_{period.get('end')}"
                record.update(
                    id=period_id, date_from=period.get("begin"), date_to=period.get("end")
                )
                detail = next(
                    (
                        item
                        for item in details
                        if isinstance(item.get("period"), dict)
                        and item["period"].get("begin") == period.get("begin")
                        and item["period"].get("end") == period.get("end")
                    ),
                    None,
                )
                if detail is not None:
                    record.update(fields(detail, "begin_balance_amount", "end_balance_amount"))
                    record["payments"] = [
                        fields(payment, "payment", "currency_code")
                        for payment in objects(detail.get("payments") or [])
                    ]
                rows.append(record)
            if page >= page_count:
                return rows
            if not batch:
                raise OzonError("Ozon вернул пустую страницу финансового отчёта.")
        raise OzonError("Слишком много финансовых отчётов. Сократите период загрузки.")

    async def category_tree(self) -> list[dict]:
        response = await self.post("/v1/description-category/tree", {"language": "DEFAULT"})
        return objects(response, "result")

    async def category_attributes(self, category_id: int, type_id: int) -> list[dict]:
        response = await self.post(
            "/v1/description-category/attribute",
            {"description_category_id": category_id, "type_id": type_id, "language": "DEFAULT"},
        )
        return objects(response, "result")

    async def attribute_values(
        self, category_id: int, type_id: int, attribute_id: int, query: str = ""
    ) -> list[dict]:
        body = {
            "attribute_id": attribute_id,
            "description_category_id": category_id,
            "type_id": type_id,
            "language": "DEFAULT",
            "limit": 50,
        }
        if query:
            response = await self.post(
                "/v1/description-category/attribute/values/search", {**body, "value": query}
            )
        else:
            response = await self.post(
                "/v1/description-category/attribute/values", {**body, "last_value_id": 0}
            )
        return objects(response, "result")

    async def import_products(self, items: list[dict]) -> int:
        response = await self.post("/v3/product/import", {"items": items})
        task_id = (response.get("result") or {}).get("task_id")
        if not isinstance(task_id, int):
            raise OzonError("Ozon не вернул номер задачи создания товара.")
        return task_id

    async def import_status(self, task_id: int) -> list[dict]:
        response = await self.post("/v1/product/import/info", {"task_id": task_id})
        return objects(response.get("result") or {}, "items")

    async def product_prices(self, offer_ids: list[str]) -> list[dict]:
        response = await self.post(
            "/v5/product/info/prices",
            {"filter": {"offer_id": offer_ids, "visibility": "ALL"}, "limit": len(offer_ids)},
        )
        return objects(response, "items")

    async def set_prices(self, items: list[dict]) -> list[dict]:
        response = await self.post("/v1/product/import/prices", {"prices": items})
        return objects(response, "result")

    async def cancel_reasons(self) -> list[dict]:
        response = await self.post("/v2/posting/fbs/cancel-reason/list", {})
        return objects(response, "result")

    async def cancel_posting(self, number: str, reason_id: int, message: str) -> None:
        response = await self.post(
            "/v2/posting/fbs/cancel",
            {
                "posting_number": number,
                "cancel_reason_id": reason_id,
                "cancel_reason_message": message,
            },
        )
        if response.get("result") is not True:
            raise OzonError("Ozon не подтвердил отмену отправления.")

    async def realization(self, month: int, year: int) -> dict:
        response = await self.post("/v2/finance/realization", {"month": month, "year": year})
        result = response.get("result")
        if not isinstance(result, dict):
            raise OzonError("Ozon вернул ответ неожиданного формата.")
        return {"header": result.get("header") or {}, "rows": objects(result, "rows")}

    async def analytics_stocks(self, skus: list[int]) -> list[dict]:
        response = await self.post("/v1/analytics/stocks", {"skus": [str(sku) for sku in skus]})
        return objects(response, "items")

    async def archive_products(self, product_ids: list[int], archive: bool) -> None:
        path = "/v1/product/archive" if archive else "/v1/product/unarchive"
        response = await self.post(path, {"product_id": product_ids})
        if response.get("result") is not True:
            raise OzonError("Ozon не подтвердил изменение архива товара.")

    async def set_pictures(self, product_id: int, images: list[str]) -> list[dict]:
        response = await self.post(
            "/v1/product/pictures/import",
            {"product_id": product_id, "images": images, "images360": [], "color_image": ""},
        )
        result = response.get("result")
        return objects(result, "pictures") if isinstance(result, dict) else []

    async def content_rating(self, skus: list[int]) -> list[dict]:
        response = await self.post("/v1/product/rating-by-sku", {"skus": skus})
        return objects(response, "products")

    async def update_content(self, offer_id: str, name: str | None, description: str | None) -> int:
        """Меняет только название (атрибут 4180) и аннотацию (4191), остальное не трогает."""
        attributes = []
        for attribute_id, value in ((4180, name), (4191, description)):
            if value:
                attributes.append(
                    {"id": attribute_id, "complex_id": 0, "values": [{"value": value}]}
                )
        if not attributes:
            raise OzonError("Нечего менять: укажите название или описание.")
        response = await self.post(
            "/v1/product/attributes/update",
            {"items": [{"offer_id": offer_id, "attributes": attributes}]},
        )
        task_id = response.get("task_id")
        if not isinstance(task_id, int):
            raise OzonError("Ozon не вернул номер задачи обновления товара.")
        return task_id

    async def generate_barcodes(self, product_ids: list[int]) -> list[dict]:
        response = await self.post("/v1/barcode/generate", {"product_ids": product_ids})
        return objects(response, "errors")

    async def seller_rating(self) -> list[dict]:
        response = await self.post("/v1/rating/summary", {})
        return objects(response, "groups")

    async def delivery_methods(self, warehouse_id: str | None = None) -> list[dict]:
        filter_by = {"warehouse_ids": [warehouse_id]} if warehouse_id else {}
        return await self.paginate(
            "/v2/delivery-method/list",
            {"filter": filter_by, "limit": 50, "cursor": ""},
            "delivery_methods",
            "cursor",
        )

    async def labels(self, numbers: list[str]) -> bytes:
        try:
            response = await self.request(
                "/v2/posting/fbs/package-label", {"posting_number": numbers}
            )
        except OzonError as exc:
            if "INVALID_ARGUMENT" in str(exc):
                raise OzonError(
                    "Ozon не выдаёт этикетку: отправление не собрано или уже передано в доставку."
                ) from None
            raise
        if not response.content.startswith(b"%PDF-"):
            raise OzonError("Ozon ещё не подготовил PDF-этикетки. Повторите позже.")
        return response.content

    async def create_report(self, kind: str, start: date | None, end: date | None) -> str:
        if kind == "products":
            path = "/v1/report/products/create"
            body = {"language": "DEFAULT", "visibility": "ALL"}
        elif kind == "marked" and start:
            path = "/v1/report/marked-products-sales/create"
            body = {"date": start.strftime("%Y-%m")}
        elif kind == "postings" and start and end:
            path = "/v1/report/postings/create"
            body = {
                "language": "DEFAULT",
                "filter": {
                    "processed_at_from": utc_boundary(start),
                    "processed_at_to": utc_boundary(end, True),
                },
            }
        else:
            raise OzonError("Неизвестный тип отчёта или не указан период.")
        response = await self.post(path, body)
        code = (response.get("result") or {}).get("code")
        if not code:
            raise OzonError("Ozon не вернул код отчёта.")
        return str(code)

    async def report_info(self, code: str) -> dict:
        response = await self.post("/v1/report/info", {"code": code})
        return response.get("result") or {}

    async def report_list(self) -> list[dict]:
        response = await self.post("/v1/report/list", {"page": 1, "page_size": 30})
        return objects(response.get("result") or {}, "reports")

    async def rfbs_returns(self, last_id: int | None, limit: int) -> list[dict]:
        body: dict = {"filter": {}, "limit": limit}
        if last_id is not None:
            body["last_id"] = last_id
        response = await self.post("/v2/returns/rfbs/list", body)
        rows = response.get("returns")
        if isinstance(rows, dict):
            rows = rows.get("returns")
        return objects([] if rows is None else rows)

    async def rfbs_return(self, return_id: int) -> dict:
        response = await self.post("/v2/returns/rfbs/get", {"return_id": return_id})
        result = response.get("returns")
        if not isinstance(result, dict):
            raise OzonError("Ozon не вернул данные заявки на возврат.")
        actions = [
            entry.get("action", entry) for entry in objects(result.get("available_actions") or [])
        ]
        return {
            "actions": [
                fields(action, "id", "name")
                for action in actions
                if isinstance(action, dict)
                and isinstance(action.get("id"), int)
                and action.get("name")
            ],
            "reasons": [
                fields(reason, "id", "name", "hint", "is_comment_required")
                for reason in objects(result.get("rejection_reason") or [])
            ],
        }

    async def rfbs_action(self, return_id: int, body: dict) -> None:
        await self.post("/v1/returns/rfbs/action/set", {"return_id": return_id, **body})

    async def premium(self, path: str, payload: dict) -> dict:
        """Запрос к разделу, доступному только на платном тарифе Ozon (Premium Plus)."""
        try:
            return await self.post(path, payload)
        except OzonError as exc:
            text = str(exc).lower()
            if any(mark in text for mark in ("отклонил доступ", "premium", "подписк", "тариф")):
                raise OzonError(
                    "Раздел доступен только на платном тарифе Ozon (Premium Plus) "
                    "или у ключа нет нужных прав. Проверьте подписку в кабинете Ozon."
                ) from None
            raise

    async def chats(self) -> list[dict]:
        response = await self.premium(
            "/v3/chat/list",
            {"filter": {"chat_status": "All", "unread_only": False}, "limit": 30, "cursor": ""},
        )
        return objects(response, "chats")

    async def chat_history(self, chat_id: str) -> list[dict]:
        response = await self.premium(
            "/v3/chat/history", {"chat_id": chat_id, "direction": "Backward", "limit": 50}
        )
        return objects(response, "messages")

    async def send_chat_message(self, chat_id: str, text: str) -> None:
        await self.premium("/v1/chat/send/message", {"chat_id": chat_id, "text": text})

    async def reviews(self) -> list[dict]:
        response = await self.premium(
            "/v1/review/list", {"limit": 50, "sort_dir": "DESC", "status": "ALL", "last_id": ""}
        )
        return objects(response, "reviews")

    async def answer_review(self, review_id: str, text: str) -> None:
        await self.premium(
            "/v1/review/comment/create",
            {"review_id": review_id, "text": text, "mark_review_as_processed": True},
        )

    async def questions(self) -> list[dict]:
        response = await self.premium(
            "/v1/question/list", {"filter": {"status": "ALL"}, "last_id": ""}
        )
        return objects(response, "questions")

    async def answer_question(self, question_id: str, sku: int, text: str) -> None:
        await self.premium(
            "/v1/question/answer/create",
            {"question_id": question_id, "sku": sku, "text": text},
        )

    async def passes(self) -> list[dict]:
        response = await self.premium("/v1/pass/list", {"cursor": "", "limit": 50})
        return objects(response, "arrival_passes")

    async def arbitration(self, numbers: list[str]) -> None:
        await self.premium("/v2/posting/fbs/arbitration", {"posting_number": numbers})

    async def raw(self, path: str, body: dict) -> dict:
        """Ответ Ozon как есть (без обёртки result), для разделов с нестабильной схемой."""
        response = await self.post(path, body)
        result = response.get("result")
        return result if isinstance(result, (dict, list)) else response

    async def discount_requests(self) -> list[dict]:
        response = await self.post(
            "/v1/actions/discounts-task/list", {"status": "NEW", "page": 1, "limit": 50}
        )
        return objects(response, "result")

    async def discount_decision(self, approve: bool, task: dict) -> None:
        path = "/v1/actions/discounts-task/" + ("approve" if approve else "decline")
        await self.post(path, {"tasks": [task]})

    async def cancellations(self) -> list[dict]:
        response = await self.post(
            "/v2/conditional-cancellation/list", {"filters": {}, "limit": 50, "last_id": 0}
        )
        return objects(response, "result")

    async def cancellation_decision(
        self, approve: bool, cancellation_id: int, comment: str
    ) -> None:
        path = "/v2/conditional-cancellation/" + ("approve" if approve else "reject")
        await self.post(path, {"cancellation_id": cancellation_id, "comment": comment})

    async def supply_orders(self) -> list[dict]:
        states = [
            "DATA_FILLING", "READY_TO_SUPPLY", "ACCEPTED_AT_SUPPLY_WAREHOUSE", "IN_TRANSIT",
            "ACCEPTANCE_AT_STORAGE_WAREHOUSE", "REPORTS_CONFIRMATION_AWAITING", "REPORT_REJECTED",
            "COMPLETED", "REJECTED_AT_SUPPLY_WAREHOUSE", "CANCELLED", "OVERDUE",
        ]
        listing = await self.post(
            "/v3/supply-order/list",
            {
                "filter": {"states": states},
                "last_id": "",
                "limit": 50,
                "sort_by": "ORDER_CREATION",
                "sort_dir": "DESC",
            },
        )
        ids = [item for item in listing.get("order_ids") or [] if isinstance(item, (int, str))]
        if not ids:
            return []
        details = await self.post("/v3/supply-order/get", {"order_ids": ids[:50]})
        return objects(details, "orders")

    async def actions(self) -> list[dict]:
        response = await self.post("/v1/actions", None, method="GET")
        return objects(response, "result")

    async def action_products(self, action_id: int, candidates: bool) -> list[dict]:
        path = "/v1/actions/candidates" if candidates else "/v1/actions/products"
        response = await self.post(path, {"action_id": action_id, "limit": 100, "offset": 0})
        result = response.get("result")
        return objects(result, "products") if isinstance(result, dict) else []

    async def activate_action_product(
        self, action_id: int, product_id: int, price: str, stock: int
    ) -> dict:
        response = await self.post(
            "/v1/actions/products/activate",
            {
                "action_id": action_id,
                "products": [{"product_id": product_id, "action_price": price, "stock": stock}],
            },
        )
        return response.get("result") or {}

    async def deactivate_action_product(self, action_id: int, product_id: int) -> dict:
        response = await self.post(
            "/v1/actions/products/deactivate",
            {"action_id": action_id, "product_ids": [product_id]},
        )
        return response.get("result") or {}

    async def product_card(self, offer_id: str) -> dict:
        """Карточка товара Ozon: название, фото, габариты. Габариты — по возможности."""
        response = await self.post("/v3/product/info/list", {"offer_id": [offer_id]})
        items = objects(response, "items")
        if not items:
            raise OzonError("Ozon не нашёл товар с таким артикулом.")
        card = dict(items[0])
        try:
            attributes = await self.post(
                "/v4/product/info/attributes",
                {"filter": {"offer_id": [offer_id], "visibility": "ALL"}, "limit": 1},
            )
            rows = objects(attributes, "result")
            if rows:
                card.update(
                    fields(rows[0], "height", "depth", "width", "dimension_unit", "weight",
                           "weight_unit")
                )
        except OzonError:
            pass
        return card

    async def posting_detail(self, number: str) -> dict:
        response = await self.post(
            "/v3/posting/fbs/get",
            {
                "posting_number": number,
                "with": {"product_exemplars": True, "related_postings": True},
            },
        )
        posting = response.get("result")
        if not isinstance(posting, dict) or posting.get("posting_number") != number:
            raise OzonError("Ozon не подтвердил номер запрошенного отправления.")
        return posting

    async def exemplars(self, number: str, *, check: bool = False) -> dict:
        path = (
            "/v5/fbs/posting/product/exemplar/status"
            if check
            else "/v6/fbs/posting/product/exemplar/create-or-get"
        )
        response = await self.post(path, {"posting_number": number})
        if response.get("posting_number") != number:
            raise OzonError("Ozon не подтвердил номер отправления для маркировки.")
        return response

    async def set_marks(self, number: str, products: list[dict]) -> None:
        result = await self.post(
            "/v6/fbs/posting/product/exemplar/set",
            {
                "posting_number": number,
                "products": products,
            },
        )
        if result.get("code") not in (0, None):
            raise OzonError("Ozon сообщил об ошибке при передаче маркировки.")

    async def assemble(self, number: str, packages: list[dict]) -> list[str]:
        response = await self.post(
            "/v4/posting/fbs/ship",
            {
                "posting_number": number,
                "packages": packages,
            },
        )

        result = response.get("result")
        if (
            not isinstance(result, list)
            or not all(isinstance(item, str) and 0 < len(item) <= 255 for item in result)
            or len(set(result)) != len(result)
        ):
            raise OzonError("Ozon ещё не подтвердил номера отправлений.")
        return result

    async def label(self, number: str) -> bytes:
        return await self.labels([number])

    async def create_carriage(self, method_id: int) -> int:
        response = await self.post("/v1/carriage/create", {"delivery_method_id": method_id})
        carriage_id = response.get("carriage_id")
        if type(carriage_id) is not int or carriage_id < 1:
            raise OzonError("Ozon не вернул идентификатор созданной перевозки.")
        return carriage_id

    async def check_carriage(self, carriage_id: int, method_id: int) -> dict:
        info = await self.post("/v1/carriage/get", {"carriage_id": carriage_id})
        if str(info.get("carriage_id")) != str(carriage_id) or str(
            info.get("delivery_method_id")
        ) != str(method_id):
            raise OzonError("Ozon вернул перевозку с другим идентификатором или методом доставки.")
        return info

    async def carriage_postings(self, carriage_id: int) -> list[str]:
        rows = objects(
            await self.post(
                "/v2/posting/fbs/act/get-postings",
                {
                    "id": carriage_id,
                },
            ),
            "result",
        )
        if any(
            not isinstance(row.get("posting_number"), str) or not row["posting_number"]
            for row in rows
        ):
            raise OzonError("Ozon вернул неполные данные о составе перевозки.")
        return [row["posting_number"] for row in rows]

    async def set_carriage_postings(self, carriage_id: int, postings: list[str]) -> None:
        rows = objects(
            await self.post(
                "/v1/carriage/set-postings",
                {
                    "carriage_id": carriage_id,
                    "posting_numbers": postings,
                },
            ),
            "result",
        )
        if sorted(row.get("posting_number", "") for row in rows) != sorted(postings) or any(
            row.get("result") is not True or row.get("error") for row in rows
        ):
            raise OzonError("Ozon не подтвердил точный состав перевозки.")

    async def approve_carriage(self, carriage_id: int) -> None:
        response = await self.post("/v1/carriage/approve", {"carriage_id": carriage_id})
        if response.get("code") not in (0, None) or response.get("error"):
            raise OzonError("Ozon отклонил подтверждение перевозки.")

    async def carriage_document(self, carriage_id: int) -> bytes:
        response = await self.request("/v2/posting/fbs/act/get-pdf", {"id": carriage_id})
        data = response.content
        if data.startswith(b"%PDF-"):
            return data
        try:
            content = response.json().get("file_content", "")
            if content.startswith("%PDF-"):
                data = content.encode("latin-1")
            else:
                data = base64.b64decode(content, validate=True)
        except (ValueError, AttributeError, TypeError, binascii.Error):
            data = b""
        if not data.startswith(b"%PDF-"):
            raise OzonError("Документы перевозки ещё не доступны в Ozon.")
        return data

    async def set_stock(self, offer_id: str, warehouse_id: int, stock: int) -> None:
        result = await self.post(
            "/v2/products/stocks",
            {
                "stocks": [
                    {
                        "offer_id": offer_id,
                        "warehouse_id": warehouse_id,
                        "stock": stock,
                    }
                ]
            },
        )
        rows = objects(result, "result")
        if len(rows) != 1 or rows[0].get("updated") is not True or rows[0].get("errors"):
            raise OzonError("Ozon не подтвердил обновление остатка.")


def _amount(value) -> Decimal:
    if isinstance(value, dict):
        value = value.get("amount")
    try:
        return Decimal(str(value or 0))
    except InvalidOperation:
        return Decimal(0)


def finance_entries(accruals: list[dict], names: dict) -> list[dict]:
    entries = []

    def add(amount, label, posting_number=None, sku=None):
        if amount is not None:
            entries.append(
                dict(
                    amount=amount,
                    label=label,
                    posting_number=posting_number,
                    sku=sku,
                )
            )

    def add_fee(fee, posting_number=None, sku=None):
        type_id = fee.get("type_id")
        label = names.get(str(type_id)) or f"Начисление Ozon ({type_id or 'без кода'})"
        add(fee.get("accrued"), label, posting_number, sku)

    for accrual in accruals:
        posting = accrual.get("posting") or {}
        # unit_number: у отправления — его номер, у платы за товар — номер заказа
        number = (accrual.get("unit_number") or posting.get("posting_number")
                  or posting.get("number"))
        first = len(entries)
        products = posting.get("products") or []
        for product in products:
            sku = product.get("sku")
            commission = product.get("commission") or {}
            # sale_amount — то, что Ozon начисляет; seller_price — цена до его скидки
            add(commission.get("sale_amount") or commission.get("seller_price"),
                "Стоимость товара", number, sku)
            add(commission.get("commission") or commission.get("sale_commission"),
                "Комиссия за продажу", number, sku)
            if _amount(commission.get("bonus")):
                add(commission.get("bonus"), "Баллы за скидки Ozon", number, sku)
            for service in (product.get("delivery") or {}).get("services") or []:
                add_fee(service, number, sku)
        for group in (accrual.get("item_fees") or {}).get("fees") or []:
            for fee in group.get("fees") or []:
                add_fee(fee, number, group.get("sku"))
        if accrual.get("non_item_fee"):
            add_fee(accrual["non_item_fee"], number)
        # Итог Ozon главнее: всё, что не разобрали по статьям, показываем отдельно.
        total = accrual.get("total_amount")
        rest = _amount(total) - sum(_amount(row["amount"]) for row in entries[first:])
        if total is not None and abs(rest) >= Decimal("0.01"):
            add({"amount": str(rest), "currency": "RUB"}, "Прочие начисления", number,
                products[0].get("sku") if len(products) == 1 else None)
    return entries


def compact_record(dataset: Dataset, item: dict) -> tuple[str, str, dict]:
    if dataset in {Dataset.FBS, Dataset.FBO}:
        key = item.get("posting_number")
        payload = fields(
            item,
            "order_number",
            "status",
            "substatus",
            "created_at",
            "in_process_at",
            "shipment_date",
            "delivering_date",
        )
        cancellation = item.get("cancellation")
        if payload.get("status") == "cancelled" and isinstance(cancellation, dict):
            details = {
                name: value.strip()
                for name, value in fields(
                    cancellation, "cancellation_initiator", "cancel_reason"
                ).items()
                if isinstance(value, str) and value.strip()
            }
            if details:
                payload["cancellation"] = details
        if item.get("parent_posting_number"):
            payload["parent_posting_number"] = item["parent_posting_number"]
        delivery = item.get("delivery_method") or {}
        if delivery.get("warehouse_id") is not None:
            payload["warehouse_id"] = str(delivery["warehouse_id"])
        if delivery.get("id") is not None:
            payload["delivery_method_id"] = str(delivery["id"])
        payload["products"] = [
            fields(
                product, "sku", "offer_id", "name", "quantity", "price", "currency_code", "images"
            )
            for product in objects(item.get("products", []))
        ]
    elif dataset == Dataset.RETURNS:
        key = item.get("id")
        visual = item.get("visual") or {}
        status = visual.get("status") or {}
        payload = fields(item, "posting_number", "order_number", "schema", "return_reason_name")
        payload["status"] = status.get("display_name") or status.get("sys_name")
        payload["status_changed_at"] = visual.get("change_moment")
        payload["product"] = fields(
            item.get("product") or {},
            "sku",
            "offer_id",
            "name",
            "quantity",
        )
    elif dataset == Dataset.PRODUCTS:
        key = item.get("offer_id")
        payload = fields(item, "product_id", "offer_id", "name")
        payload["stocks"] = [
            fields(stock, "type", "source", "present", "reserved", "sku")
            for stock in objects(item.get("stocks", []))
        ]
    elif dataset == Dataset.WAREHOUSES:
        key = item.get("warehouse_id")
        payload = fields(
            item, "name", "status", "is_rfbs", "is_archived", "warehouse_type",
            "created_at", "updated_at", "cut_in_time", "working_days", "postings_limit",
            "has_postings_limit", "is_auto_assembly", "is_waybill_enabled", "is_express",
        )
        for field in ("address_info", "first_mile", "timetable"):
            if isinstance(item.get(field), dict):
                payload[field] = item[field]
    elif dataset == Dataset.CASH_FLOW:
        key = item.get("id")
        payload = item
    else:
        key = item["date"]
        payload = item
    if isinstance(key, bool) or not isinstance(key, (int, str)) or not key or len(str(key)) > 255:
        raise OzonError("Ozon вернул запись без корректного идентификатора.")
    return str(key), str(payload.get("status") or "")[:128], payload
