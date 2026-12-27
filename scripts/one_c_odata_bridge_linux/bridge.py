"""Read UNF OData over the isolated VPN and relay verified observations."""

import base64
import json
import logging
import time
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlencode
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener
from uuid import NAMESPACE_URL, UUID, uuid4, uuid5

API = "https://dragonzap.online/api/1c/odata-bridge/"
UNF = "http://172.22.37.40/1R104480/1R104480_UNF30_qwfnkms98e/odata/standard.odata/"
CATALOGS = {
    "organization": ("Catalog_Организации", "Ref_Key,DeletionMark,Code,Description,ИНН,КПП"),
    "counterparty": ("Catalog_Контрагенты", "Ref_Key,DeletionMark,Code,Description,ИНН,КПП"),
    "contract": (
        "Catalog_ДоговорыКонтрагентов",
        "Ref_Key,DeletionMark,Code,Description,Owner,Owner_Type,Организация_Key,"
        "ВидДоговора,НомерДоговора,ДатаДоговора",
    ),
    "product": ("Catalog_Номенклатура", "Ref_Key,DeletionMark,IsFolder,Code,Description,Артикул"),
    "warehouse": ("Catalog_СтруктурныеЕдиницы", "Ref_Key,DeletionMark,Code,Description"),
}
COLLECTIONS = {
    "Document_РасходнаяНакладная", "Document_ПриходнаяНакладная",
    "Document_ОприходованиеЗапасов", "Document_СписаниеЗапасов",
    "Document_ЗаказПокупателя", "Document_ЗаказПоставщику",
}
# Correction document -> the collection of the document it corrects.
CORRECTIONS = {
    "Document_КорректировкаРеализации": "Document_РасходнаяНакладная",
    "Document_КорректировкаПоступления": "Document_ПриходнаяНакладная",
}
LOG = logging.getLogger("one-c-bridge")
AUTH_FAILURES = {401, 402, 403}
# Seconds between checks for queued documents while background work goes on.
DELIVERY_INTERVAL = 5
# Document kind -> UNF collection and operation.
DOCUMENTS = {
    "shipment": ("Document_РасходнаяНакладная", "ПродажаПокупателю"),
    "supplier_return": ("Document_РасходнаяНакладная", "ВозвратПоставщику"),
    "receipt": ("Document_ПриходнаяНакладная", "ПоступлениеОтПоставщика"),
    "customer_return": ("Document_ПриходнаяНакладная", "ВозвратОтПокупателя"),
    "customer_order": ("Document_ЗаказПокупателя", "ЗаказНаПродажу"),
    "supplier_order": ("Document_ЗаказПоставщику", "ЗаказНаЗакупку"),
    "surplus": ("Document_ОприходованиеЗапасов", None),
    "writeoff": ("Document_СписаниеЗапасов", None),
}
# Organisation-wide settings taken from the latest document of the same kind.
DEFAULTS = (
    "ВалютаДокумента_Key", "ВидЦен_Key", "Подразделение_Key", "ХозяйственнаяОперация_Key",
    "Ответственный_Key", "НалогообложениеНДС", "Кратность", "Курс", "НДСВключатьВСтоимость",
    "ПоложениеСклада", "ПоложениеЗаказаПокупателя", "ПоложениеЗаказаПоставщику",
    "СпособЗачетаПредоплаты", "Корреспонденция_Key", "ВидЗаказа", "ВидЗаказа_Type",
    "СостояниеЗаказа_Key", "ТипДенежныхСредств", "Касса_Key", "ПоложениеДатыПоступления",
    "ПоложениеДатыОтгрузки", "СтруктурнаяЕдиницаРезерв_Key",
    "СтруктурнаяЕдиницаПродажи_Key",
)


VAT_INVOICES = {
    "Document_РасходнаяНакладная": ("Document_СчетФактура", "Продажа"),
    "Document_ПриходнаяНакладная": ("Document_СчетФактураПолученный", "Поступление"),
}


EMPTY_REF = "00000000-0000-0000-0000-000000000000"
DEBT_ACCOUNTS = {
    "customer": "СчетУчетаРасчетовСПокупателем_Key",
    "supplier": "СчетУчетаРасчетовСПоставщиком_Key",
}


def vat_total(document):
    return round(sum(line.get("СуммаНДС") or 0 for line in document.get("Запасы") or []), 2)


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


class AuthenticationError(RuntimeError):
    """Stop a cycle immediately to avoid locking an integration account."""


def odata_error(exc):
    try:
        return json.load(exc)["odata.error"]["message"]["value"][:1500]
    except (ValueError, KeyError, TypeError, OSError):
        return f"HTTP {exc.code}"


class Bridge:
    def __init__(self, credentials, state_dir, vpn_ready):
        self.state_dir = Path(state_dir)
        self.state_dir.mkdir(parents=True, exist_ok=True)
        self.vpn_ready = vpn_ready
        self.api_headers = {"X-One-C-Bridge-Token": credentials["bridge_token"]}
        auth = base64.b64encode(("dz_integration:" + credentials["odata_password"]).encode())
        self.odata_headers = {"Authorization": "Basic " + auth.decode("ascii")}
        self.opener = build_opener(NoRedirect(), ProxyHandler({}))
        self.delivered_at = float("-inf")

    def request(self, base, path, headers, params=None, body=None):
        if base == UNF and not self.vpn_ready():
            raise ConnectionError("Rarus VPN route is unavailable")
        url = base + path
        if params:
            url += "?" + urlencode(params)
        payload = None if body is None else json.dumps(body, ensure_ascii=False).encode()
        req = Request(url, data=payload, headers={
            **headers, "Content-Type": "application/json", "Accept": "application/json",
        })
        try:
            # DragonZap отвечает на сверку после общей блокировки обмена
            with self.opener.open(req, timeout=25 if base == UNF else 90) as response:
                return json.load(response)
        except HTTPError as exc:
            if exc.code in AUTH_FAILURES:
                service = "UNF OData" if base == UNF else "DragonZap"
                message = f"{service} rejected authorization ({exc.code})"
                raise AuthenticationError(message) from None
            LOG.warning("%s request %s failed: HTTP %s", "UNF" if base == UNF else "DragonZap",
                        path.split("(", 1)[0], exc.code)
            raise
        except (URLError, TimeoutError, ConnectionError) as exc:
            LOG.warning("%s request %s failed: %s", "UNF" if base == UNF else "DragonZap",
                        path.split("(", 1)[0], type(exc).__name__)
            raise

    def api(self, path, params=None, body=None):
        return self.request(API, path, self.api_headers, params, body)

    def odata(self, collection, params=None):
        result = self.request(UNF, quote(collection, safe="/(),'"), self.odata_headers,
                              {**(params or {}), "$format": "json"})
        if not isinstance(result.get("value"), list) or result.get("odata.nextLink") \
                or result.get("@odata.nextLink"):
            raise ValueError("Unexpected/paginated OData result")
        return result["value"]

    def document(self, collection, ref):
        # UNF 8.5 rejects multi-GUID Ref_Key filters (sourceAlias.Ref); use its
        # supported entity-key URL. An actual 404 is distinct from a failed read.
        ref = str(UUID(ref))
        path = quote(f"{collection}(guid'{ref}')", safe="/(),'")
        try:
            row = self.request(UNF, path, self.odata_headers, {"$format": "json"})
        except HTTPError as exc:
            if exc.code == 404:
                return None
            raise
        if str(UUID(row["Ref_Key"])) != ref:
            raise ValueError("Unexpected document GUID")
        return row

    def write_documents(self):
        """Create queued documents in UNF and report the numbers they got."""
        for job in self.api("write-jobs")["items"]:
            try:
                result = self.create_document(job)
            except HTTPError as exc:
                result = {"error": "1С отклонила запись: " + odata_error(exc)}
            except ValueError as exc:
                result = {"error": str(exc)}
            self.api("write-result", body={"event_id": job["event_id"], **result})
            LOG.info("Write job %s (%s): number=%s posted=%s", job["event_id"],
                     job.get("kind", "shipment"), result.get("number"),
                     result.get("posted", False))

    def invoices(self):
        """Create or update the invoices managers asked for."""
        for job in self.api("invoice-jobs")["items"]:
            try:
                result = self.invoice(job)
            except HTTPError as exc:
                result = {"error": "1С отклонила счёт: " + odata_error(exc)}
            except ValueError as exc:
                result = {"error": str(exc)}
            self.api("invoice-result", body={"order_id": job["order_id"], **result})
            LOG.info("Invoice for order %s: number=%s", job["order_id"], result.get("number"))

    def invoice(self, job):
        order = self.document("Document_ЗаказПокупателя", job["order_ref"])
        if order is None or order["DeletionMark"]:
            raise ValueError("Заказ не найден в 1С")
        collection, ref = "Document_СчетНаОплату", str(UUID(job["ref"]))
        body = self.invoice_body(order, job)
        row = self.document(collection, ref)
        if row is None:
            self.send(collection, {**body, "Ref_Key": ref,
                                   # the container clock is UTC, UNF keeps Moscow time
                                   "Date": time.strftime("%Y-%m-%dT%H:%M:%S",
                                                         time.gmtime(time.time() + 10800))})
        else:
            self.send(f"{collection}(guid'{ref}')", body, method="PATCH")
        self.send(f"{collection}(guid'{ref}')/Post?PostingModeOperational=false")
        row = self.document(collection, ref)
        return {"number": row["Number"], "date": row["Date"], "amount": row["СуммаДокумента"]}

    @staticmethod
    def invoice_body(order, job):
        """An invoice repeats the goods of the buyer order it is based on."""
        lines = []
        for number, line in enumerate(order.get("Запасы") or [], start=1):
            copied = {key: line[key] for key in (
                "Характеристика_Key", "Количество", "ЕдиницаИзмерения",
                "ЕдиницаИзмерения_Type", "Цена", "Сумма", "СтавкаНДС_Key", "СуммаНДС",
                "Всего", "ПроцентСкидкиНаценки", "СуммаСкидкиНаценки",
            ) if key in line}
            copied["Номенклатура_Key"] = line.get("Номенклатура_Key") or line["Номенклатура"]
            lines.append({**copied, "LineNumber": str(number)})
        if not lines:
            raise ValueError("В заказе 1С нет строк для счёта")
        header = {key: order[key] for key in (
            "Организация_Key", "Контрагент_Key", "Договор_Key", "ВалютаДокумента_Key",
            "Кратность", "Курс", "НалогообложениеНДС", "СуммаВключаетНДС",
            "СуммаДокумента", "ВидЦен_Key", "ТипДенежныхСредств",
        ) if key in order}
        return {**header, "Комментарий": job["comment"], "Запасы": lines,
                "ДокументОснование": order["Ref_Key"],
                "ДокументОснование_Type": "StandardODATA.Document_ЗаказПокупателя"}

    def vat_invoices(self):
        """Issue or register an invoice for every posted sale and purchase."""
        try:
            jobs = self.api("vat-invoice-jobs")["items"]
        except HTTPError as exc:
            if exc.code != 404:  # the application is not updated yet
                raise
            return
        entered = {}  # invoices already in UNF, read once per cycle
        for job in jobs:
            try:
                result = self.vat_invoice(job, entered)
            except HTTPError as exc:
                result = {"status": "error",
                          "error": "1С отклонила счёт-фактуру: " + odata_error(exc)}
            except ValueError as exc:
                result = {"status": "error", "error": str(exc)}
            self.api("vat-invoice-result", body={
                "kind": job["kind"], "source_id": job["source_id"],
                "event_id": job["event_id"], **result})
            LOG.info("VAT invoice %s %s: %s %s", job["kind"], job["source_id"],
                     result["status"], result.get("number") or "")

    def entered_invoices(self, collection, entered):
        """UNF filters invoices unreliably and never by basis, so read them all."""
        if collection not in entered:
            entered[collection] = {
                row["ДокументОснование"]: row for row in self.everything(collection, {
                    "$select": "Number,Date,DeletionMark,ДокументОснование"})
                if not row["DeletionMark"]}
        return entered[collection]

    def vat_invoice(self, job, entered):
        basis_collection = job["basis_collection"]
        if basis_collection not in VAT_INVOICES:
            raise ValueError("Unexpected invoice basis")
        collection, operation = VAT_INVOICES[basis_collection]
        ref = str(UUID(job["ref"]))
        entity = f"{collection}(guid'{ref}')"
        ours = self.document(collection, ref)
        basis = None if job["remove"] else self.document(basis_collection, job["basis_ref"])
        reason = None
        if basis is None or basis["DeletionMark"] or not basis["Posted"]:
            reason = "Документ отменён"
        elif basis.get("НалогообложениеНДС") != "ОблагаетсяНДС" or not vat_total(basis):
            reason = "Без НДС"
        elif collection.endswith("Полученный") and not basis.get("НомерВходящегоДокумента"):
            reason = "Нет номера документа поставщика"
        if reason:
            if ours is None or ours["DeletionMark"]:
                return {"status": "skipped", "error": reason}
            if ours["Posted"]:
                self.send(f"{entity}/Unpost")
            self.send(entity, {"DeletionMark": True}, method="PATCH")
            return {"status": "removed", "number": ours["Number"], "error": reason}
        if ours is None:
            # the accountant may have entered one by hand: never make a second one
            row = self.entered_invoices(collection, entered).get(basis["Ref_Key"])
            if row:
                return {"status": "done", "number": row["Number"], "date": row["Date"]}
        body = self.vat_invoice_body(basis, basis_collection, operation)
        if ours is None:
            # a sales invoice carries the number of the sale, as printed in the UPD
            if operation == "Продажа":
                body["Number"] = basis["Number"]
            self.send(collection, {**body, "Ref_Key": ref})
        else:
            if ours["Posted"]:
                self.send(f"{entity}/Unpost")
            self.send(entity, {**body, "DeletionMark": False}, method="PATCH")
        self.send(f"{entity}/Post?PostingModeOperational=false")
        row = self.document(collection, ref)
        if not row["Posted"]:
            raise ValueError("1С не провела счёт-фактуру")
        return {"status": "done", "number": row["Number"], "date": row["Date"]}

    @staticmethod
    def vat_invoice_body(basis, basis_collection, operation):
        link = {"ДокументОснование": basis["Ref_Key"],
                "ДокументОснование_Type": "StandardODATA." + basis_collection}
        body = {
            **{key: basis[key] for key in (
                "Date", "Организация_Key", "Контрагент_Key", "Договор_Key",
                "ВалютаДокумента_Key", "Курс", "Кратность", "СуммаДокумента") if key in basis},
            "ВидОперации": operation, "КодВидаОперации": "01",
            "СуммаНДСДокумента": vat_total(basis), **link,
            "ДокументыОснования": [{"LineNumber": "1", **link}],
        }
        if operation == "Поступление":
            body.update({
                "НомерВходящегоДокумента": basis["НомерВходящегоДокумента"],
                "ДатаВходящегоДокумента": basis.get("ДатаВходящегоДокумента") or basis["Date"],
                "ДатаПолучения": basis["Date"], "НДСПредъявленКВычету": True,
            })
        return body

    def opening_debts(self):
        """One document with what everybody owed on the start date."""
        try:
            jobs = self.api("opening-debt-jobs")["items"]
        except HTTPError as exc:
            if exc.code != 404:  # the application is not updated yet
                raise
            return
        for job in jobs:
            try:
                result = self.opening_debt(job)
            except HTTPError as exc:
                result = {"error": "1С отклонила долги: " + odata_error(exc)}
            except ValueError as exc:
                result = {"error": str(exc)}
            self.api("opening-debt-result", body={"id": job["id"], **result})
            LOG.info("Opening debts: %s %s", result.get("number"), result.get("error", ""))

    def living(self, collection, params=None):
        # UNF refuses most catalogue filters (ИНН, owner) and gets DeletionMark
        # wrong, so everything is read and compared here
        return [row for row in self.everything(collection, params) if not row["DeletionMark"]]

    def opening_debt(self, job):
        # Долги принадлежат ООО; вторая организация (ИП) в 1С им не мешает.
        organizations = [row for row in self.living("Catalog_Организации")
                         if row.get("ЮридическоеФизическоеЛицо") != "ФизическоеЛицо"]
        if len(organizations) != 1:
            raise ValueError("В 1С должно быть ровно одно юридическое лицо")
        organization = organizations[0]["Ref_Key"]
        parties, problems = {}, []
        for card in self.living("Catalog_Контрагенты"):
            parties.setdefault(card.get("ИНН"), []).append(card)
        contracts = self.living("Catalog_ДоговорыКонтрагентов")
        for row in job["rows"]:
            found = parties.get(row["inn"], [])
            account = DEBT_ACCOUNTS[row["kind"].split("_")[0]]
            if len(found) > 1:
                problems.append(f"{row['name']} (ИНН {row['inn']}): в 1С несколько карточек")
            elif found and found[0].get(account) == EMPTY_REF:
                problems.append(f"{row['name']} (ИНН {row['inn']}): в карточке 1С "
                                "не заполнены счета расчётов")
        if problems:
            raise ValueError("; ".join(sorted(set(problems))))
        tables = {"РасчетыСПокупателями": [], "РасчетыСПоставщиками": []}
        for row in job["rows"]:
            side, kind = row["kind"].split("_")
            role = "customer" if side == "customer" else "provider"
            party, contract = self.debt_party(
                row, role, parties.get(row["inn"]), contracts, organization)
            table = tables["РасчетыСПокупателями" if role == "customer" else "РасчетыСПоставщиками"]
            table.append({
                "LineNumber": str(len(table) + 1), "Контрагент_Key": party,
                "Договор_Key": contract, "ПризнакАванса": kind == "advance",
                "Сумма": row["amount"], "СуммаВал": row["amount"],
            })
        ref = str(UUID(job["ref"]))
        collection = "Document_ВводНачальныхОстатков"
        entity = f"{collection}(guid'{ref}')"
        body = {
            "Date": job["date"], "Организация_Key": organization,
            "РазделУчета": "РасчетыСПоставщикамиИПокупателями",
            "Комментарий": "DragonZap: начальные долги", **tables,
        }
        current = self.document(collection, ref)
        if current is None:
            self.send(collection, {**body, "Ref_Key": ref})
        else:
            if current["Posted"]:
                self.send(f"{entity}/Unpost")
            self.send(entity, {**body, "DeletionMark": False}, method="PATCH")
        self.send(f"{entity}/Post?PostingModeOperational=false")
        row = self.document(collection, ref)
        if not row["Posted"]:
            raise ValueError("1С не провела документ долгов")
        return {"number": row["Number"]}

    def debt_party(self, row, role, found, contracts, organization):
        """The counterparty and its contract, created when 1C does not have them."""
        if found:
            party = found[0]["Ref_Key"]
        else:
            party = str(uuid5(NAMESPACE_URL, f"dragonzap:party:{row['inn']}"))
            self.ensure_card({"kind": "counterparty", "ref": party, "name": row["name"],
                              "role": role, "inn": row["inn"], "kpp": ""})
        wanted = "СПокупателем" if role == "customer" else "СПоставщиком"
        for item in contracts:
            if (item["Owner"] == party and item["ВидДоговора"] == wanted
                    and item["Организация_Key"] == organization):
                return party, item["Ref_Key"]
        contract = str(uuid5(NAMESPACE_URL, f"dragonzap:contract:{row['inn']}:{role}"))
        self.ensure_card({"kind": "contract", "ref": contract, "name": "Основной договор",
                          "role": role, "owner": party, "organization": organization,
                          "number": "", "date": ""})
        return party, contract

    def expenses(self):
        """Delivery costs: UNF adds them to the cost of the received goods."""
        try:
            jobs = self.api("expense-jobs")["items"]
        except HTTPError as exc:
            if exc.code != 404:  # the application is not updated yet
                raise
            return
        for job in jobs:
            try:
                result = self.expense(job)
            except HTTPError as exc:
                result = {"error": "1С отклонила расходы: " + odata_error(exc)}
            except ValueError as exc:
                result = {"error": str(exc)}
            self.api("expense-result", body={"id": job["id"], **result})
            LOG.info("Expense %s: number=%s", job["id"], result.get("number"))

    def expense(self, job):
        basis = self.document("Document_ПриходнаяНакладная", job["basis_ref"])
        if basis is None or basis["DeletionMark"] or not basis["Posted"]:
            raise ValueError("Поступление в 1С не найдено или не проведено")
        inn = job["carrier_inn"]
        if not inn.isdigit():
            raise ValueError("Неверный ИНН перевозчика")
        parties = [row for row in self.living("Catalog_Контрагенты") if row.get("ИНН") == inn]
        if len(parties) != 1:
            raise ValueError(f"Перевозчик с ИНН {inn}: в 1С найдено карточек {len(parties)}")
        contracts = [row for row in self.living("Catalog_ДоговорыКонтрагентов")
                     if row["Owner"] == parties[0]["Ref_Key"]
                     and row["ВидДоговора"] == "СПоставщиком"
                     and row["Организация_Key"] == basis["Организация_Key"]]
        if not contracts:
            raise ValueError("Заведите в 1С договор с поставщиком услуг для перевозчика")
        ref = str(UUID(job["ref"]))
        collection = "Document_ДополнительныеРасходы"
        row = self.document(collection, ref)
        if row is None:
            self.send(collection, {**self.expense_body(
                basis, job, contracts[0], self.delivery_service(basis),
                self.odata("Catalog_СтавкиНДС")), "Ref_Key": ref})
        if row is None or not row["Posted"]:
            self.send(f"{collection}(guid'{ref}')/Post?PostingModeOperational=false")
        return {"number": self.document(collection, ref)["Number"]}

    def delivery_service(self, basis):
        ref = "7e570000-0000-4000-8000-000000000010"
        if self.document("Catalog_Номенклатура", ref) is None:
            self.send("Catalog_Номенклатура", {
                "Ref_Key": ref, "Description": "Доставка товаров (расходы на приобретение)",
                "НаименованиеПолное": "Доставка товаров", "ТипНоменклатуры": "Услуга",
                "ЕдиницаИзмерения_Key": basis["Запасы"][0]["ЕдиницаИзмерения"],
                "ВидСтавкиНДС": "Общая"})
        return ref

    def expense_body(self, basis, job, contract, service, rates):
        amount = job["amount"]
        first = basis["Запасы"][0]
        rate = first["СтавкаНДС_Key"] if job["vat_included"] else self.vat_rate_ref(rates, None)
        percent = next((float(item["Ставка"]) for item in rates
                        if item["Ref_Key"] == rate and not item["НеОблагается"]), 0)
        vat = round(amount * percent / (100 + percent), 2)
        total = sum(line["Всего"] for line in basis["Запасы"])
        if total <= 0:
            raise ValueError("В поступлении 1С нет суммы для распределения")
        goods, left = [], amount
        for number, line in enumerate(basis["Запасы"], start=1):
            share = (round(left, 2) if number == len(basis["Запасы"])
                     else round(amount * line["Всего"] / total, 2))
            left -= share
            goods.append({
                **{key: line[key] for key in (
                    "Номенклатура_Key", "Характеристика_Key", "Партия_Key", "Количество",
                    "ЕдиницаИзмерения", "ЕдиницаИзмерения_Type", "Цена", "Сумма",
                    "СтавкаНДС_Key", "СуммаНДС", "Всего") if key in line},
                "LineNumber": str(number), "ДокументПоступления": basis["Ref_Key"],
                "ДокументПоступления_Type": "StandardODATA.Document_ПриходнаяНакладная",
                "СуммаРасходов": share,
                "СуммаРасходовБезНДС": round(share - share * percent / (100 + percent), 2),
                "СтруктурнаяЕдиница_Key": basis["СтруктурнаяЕдиница_Key"],
            })
        return {
            **{key: basis[key] for key in (
                "Организация_Key", "ВалютаДокумента_Key", "Курс", "Кратность",
                "СтруктурнаяЕдиница_Key", "НалогообложениеНДС")},
            "Date": max(basis["Date"], time.strftime(
                "%Y-%m-%dT%H:%M:%S", time.gmtime(time.time() + 10800))),
            "Контрагент_Key": contract["Owner_Key"], "Договор_Key": contract["Ref_Key"],
            "СуммаВключаетНДС": True, "СуммаДокумента": amount, "Комментарий": job["comment"],
            "Расходы": [{
                "LineNumber": "1", "Номенклатура_Key": service, "Количество": 1,
                "ЕдиницаИзмерения": first["ЕдиницаИзмерения"],
                "ЕдиницаИзмерения_Type": first["ЕдиницаИзмерения_Type"],
                "Цена": amount, "Сумма": amount, "СтавкаНДС_Key": rate, "СуммаНДС": vat,
                "Всего": amount,
            }],
            "Запасы": goods,
        }

    def prices(self):
        """Write our prices with one price-setting document per batch."""
        try:
            jobs = self.api("price-jobs")["items"]
        except HTTPError as exc:
            if exc.code != 404:  # the application is not updated yet
                raise
            return
        for job in jobs:
            try:
                result = {"written": self.price_batch(job)}
            except HTTPError as exc:
                result = {"error": "1С отклонила цены: " + odata_error(exc)}
            except ValueError as exc:
                result = {"error": str(exc)}
            self.api("price-result", body={"id": job["id"], "offset": job["offset"], **result})
            LOG.info("Prices %s from %s: written=%s", job["id"], job["offset"],
                     result.get("written"))

    def price_batch(self, job):
        kinds = [row["Ref_Key"] for row in self.odata("Catalog_ВидыЦен")
                 if row["Description"] == job["kind"]]
        if len(kinds) != 1:
            raise ValueError(f"Вид цен «{job['kind']}» в 1С не найден")
        # goods UNF has never received have no card yet: they are skipped
        units = {row["Ref_Key"]: row["ЕдиницаИзмерения_Key"] for row in self.everything(
            "Catalog_Номенклатура", {"$select": "Ref_Key,ЕдиницаИзмерения_Key",
                                     "$orderby": "Ref_Key"})}
        rows = [line for line in job["lines"] if line["ref"] in units]
        if not rows:
            return 0
        collection = "Document_УстановкаЦенНоменклатуры"
        ref = str(uuid5(NAMESPACE_URL, f"dragonzap:prices:{job['id']}:{job['offset']}"))
        existing = self.document(collection, ref)
        if existing is None:
            self.send(collection, {
                "Ref_Key": ref, "Date": time.strftime(
                    "%Y-%m-%dT%H:%M:%S", time.gmtime(time.time() + 10800)),
                "Комментарий": "Цены из прайса DragonZap",
                "ЗаписыватьНовыеЦеныПоверхУстановленных": True,
                "Запасы": [{
                    "LineNumber": str(number), "Номенклатура_Key": line["ref"],
                    "ВидЦены_Key": kinds[0], "Цена": line["price"],
                    "ЕдиницаИзмерения": units[line["ref"]],
                    "ЕдиницаИзмерения_Type":
                        "StandardODATA.Catalog_КлассификаторЕдиницИзмерения",
                } for number, line in enumerate(rows, start=1)],
            })
        if existing is None or not existing["Posted"]:
            self.send(f"{collection}(guid'{ref}')/Post?PostingModeOperational=false")
        return len(rows)

    def acts(self):
        """Collect the figures of the reconciliation acts people asked for."""
        try:
            jobs = self.api("act-jobs")["items"]
        except HTTPError as exc:
            if exc.code != 404:  # the application is not updated yet
                raise
            return
        for job in jobs:
            try:
                result = self.act(job)
            except HTTPError as exc:
                result = {"error": "1С не отдала расчёты: " + odata_error(exc)}
            except ValueError as exc:
                result = {"error": str(exc)}
            self.api("act-result", body={"id": job["id"], **result})

    def act(self, job):
        ref = str(UUID(job["party_ref"]))
        start = f"datetime'{job['date_from']}T00:00:00'"
        end = f"datetime'{job['date_to']}T23:59:59'"
        quote_mark = "'"
        condition = ("Condition='Контрагент_Key eq guid" + quote_mark * 2 + ref
                     + quote_mark * 3)
        opening, totals = 0, {}
        # a positive amount means the party owes us
        for register, sign in (("РасчетыСПокупателями", 1), ("РасчетыСПоставщиками", -1)):
            name = f"AccumulationRegister_{register}"
            for row in self.everything(f"{name}/Balance(Period={start},{condition})"):
                opening += sign * row["СуммаBalance"]
            for row in self.everything(
                    f"{name}/Turnovers(StartPeriod={start},EndPeriod={end},"
                    f"{condition},Dimensions='Контрагент,Документ')"):
                entry = totals.setdefault((row.get("Документ_Type"), row["Документ"]), [0, 0])
                received = row.get("СуммаReceipt") or 0
                spent = row.get("СуммаExpense") or 0
                entry[0] += received if sign > 0 else spent
                entry[1] += spent if sign > 0 else received
        rows = []
        for (kind, document), (debit, credit) in totals.items():
            if not debit and not credit:
                continue
            collection = (kind or "").replace("StandardODATA.", "")
            row = self.document(collection, document) if collection else None
            rows.append({"date": (row or {}).get("Date"), "number": (row or {}).get("Number"),
                         "type": collection, "debit": round(debit, 2),
                         "credit": round(credit, 2)})
        return {"opening": round(opening, 2), "rows": rows}

    def payments(self):
        """How much of every issued invoice is already paid."""
        try:
            jobs = self.api("payment-jobs")["items"]
        except HTTPError as exc:
            if exc.code != 404:  # the application is not updated yet
                raise
            return
        if not jobs:
            return
        paid = {}
        for row in self.everything(
                "AccumulationRegister_ОплатаСчетовИЗаказов/Turnovers("
                "Dimensions='СчетНаОплату')"):
            paid[row["СчетНаОплату"]] = (row.get("СуммаОплатыTurnover") or 0) + (
                row.get("СуммаАвансаTurnover") or 0)
        self.api("payment-result", body={"rows": [
            {"order_id": job["order_id"],
             "paid": round(sum(paid.get(ref, 0) for ref in job["refs"]), 2)}
            for job in jobs]})

    def corrections(self):
        """Create correction documents; UNF gives them their numbers."""
        try:
            jobs = self.api("correction-jobs")["items"]
        except HTTPError as exc:
            if exc.code != 404:  # the application is not updated yet
                raise
            return
        for job in jobs:
            try:
                result = self.correction(job)
            except HTTPError as exc:
                result = {"error": "1С отклонила корректировку: " + odata_error(exc)}
            except ValueError as exc:
                result = {"error": str(exc)}
            self.api("correction-result", body={"id": job["id"], **result})
            LOG.info("Correction %s (%s): number=%s", job["id"], job["kind"],
                     result.get("number"))

    def correction(self, job):
        collection = job["collection"]
        if CORRECTIONS.get(collection) != job["basis_collection"]:
            raise ValueError("Unexpected correction collection")
        basis = self.document(job["basis_collection"], job["basis_ref"])
        if basis is None or basis["DeletionMark"] or not basis["Posted"]:
            raise ValueError("Исходный документ в 1С не найден или не проведён")
        ref = str(UUID(job["ref"]))
        entity = f"{collection}(guid'{ref}')"
        row = self.document(collection, ref)
        if row is None:
            self.send(collection, {**self.correction_body(basis, job), "Ref_Key": ref})
        elif not row["Posted"]:
            self.send(entity, self.correction_body(basis, job), method="PATCH")
        if row is None or not row["Posted"]:
            self.send(f"{entity}/Post?PostingModeOperational=false")
        row = self.document(collection, ref)
        if not row["Posted"]:
            raise ValueError("1С не провела корректировку")
        return {"number": row["Number"], "date": row["Date"]}

    @staticmethod
    def correction_body(basis, job):
        """Changed lines as "before and after", everything else from the basis."""
        if not basis.get("СуммаВключаетНДС"):
            raise ValueError("Сумма исходного документа в 1С не включает НДС")
        sale = job["kind"] == "shipment"
        unused = list(basis.get("Запасы") or [])
        lines = []
        for number, change in enumerate(job["lines"], start=1):
            same = [line for line in unused if change["product"] in (
                line.get("Номенклатура_Key"), line.get("Номенклатура"))]
            if not same:
                raise ValueError("В исходном документе 1С нет строки корректировки")
            source = next((line for line in same if change["price_before"] is not None
                           and float(line["Цена"]) == change["price_before"]), same[0])
            unused.remove(source)
            price_before = change["price_before"]
            if price_before is None:
                price_before = float(source["Цена"])
            price_after = change["price_after"]
            if price_after is None:
                price_after = price_before
            full = float(source.get("Всего") or source["Сумма"])
            share = float(source.get("СуммаНДС") or 0) / full if full else 0
            line = {key: source[key] for key in (
                "ЕдиницаИзмерения", "ЕдиницаИзмерения_Type", "СтавкаНДС_Key", "КлючСвязи",
                "Характеристика_Key",
            ) if key in source}
            warehouse = source.get("СтруктурнаяЕдиница_Key")
            if not warehouse or warehouse == str(UUID(int=0)):
                warehouse = basis["СтруктурнаяЕдиница_Key"]
            line.update({
                "LineNumber": str(number), "Номенклатура_Key": change["product"],
                "СтруктурнаяЕдиница_Key": warehouse,
                "СтавкаНДСДоИзменения_Key": source.get("СтавкаНДС_Key"),
                "ЕстьВДокументеРеализации" if sale else "ЕстьВДокументеПоступления": True,
            })
            if sale:
                line["НомерСтрокиДокументаОснования"] = str(source["LineNumber"])
            for suffix, quantity, price in (
                ("", change["quantity_after"], price_after),
                ("ДоИзменения", change["quantity_before"], price_before),
                ("ДоКорректировки", change["quantity_before"], price_before),
            ):
                total = round(quantity * price, 2)
                line.update({
                    "Количество" + suffix: quantity, "Цена" + suffix: price,
                    "Сумма" + suffix: total, "Всего" + suffix: total,
                    "СуммаНДС" + suffix: round(total * share, 2),
                })
            lines.append(line)
        date = job["date"]
        if date <= basis["Date"]:
            date = basis["Date"][:11] + "23:59:00"
        body = {key: basis[key] for key in (
            "Организация_Key", "Контрагент_Key", "Договор_Key", "ВалютаДокумента_Key",
            "Кратность", "Курс", "НалогообложениеНДС", "СуммаВключаетНДС",
            "СтруктурнаяЕдиница_Key", "Подразделение_Key", "Ответственный_Key",
        ) if key in basis}
        body.update({
            "Date": date, "Комментарий": job["comment"], "ОтражатьВУчете": True,
            "СуммаДокумента": round(sum(line["Всего"] for line in lines), 2),
            "Запасы": lines, "ДокументОснование": basis["Ref_Key"],
            "ДокументОснование_Type": "StandardODATA." + job["basis_collection"],
        })
        if sale:
            body["ЭтоУниверсальныйДокумент"] = True
            if job.get("number"):
                body["Number"] = job["number"]
        else:
            body["НомерВходящегоДокумента"] = job["supplier_number"]
            if job.get("supplier_date"):
                body["ДатаВходящегоДокумента"] = job["supplier_date"] + "T00:00:00"
        return body

    def deliver(self):
        """A person waits for queued documents: they go ahead of background work."""
        if time.monotonic() - self.delivered_at < DELIVERY_INTERVAL:
            return
        try:
            self.write_documents()
            self.revise_documents()
            self.invoices()
            self.corrections()
            self.vat_invoices()
            self.opening_debts()
            self.payments()
            self.acts()
            self.expenses()
            self.prices()
        except (HTTPError, URLError, TimeoutError, ConnectionError, ValueError, KeyError) as exc:
            LOG.warning("Delivery deferred: %s %s", type(exc).__name__,
                        getattr(exc, "code", ""))
        self.delivered_at = time.monotonic()

    def send(self, path, body=None, method="POST"):
        url = UNF + quote(path, safe="/(),'?=&$") + ("&" if "?" in path else "?") \
            + "%24format=json"
        if not self.vpn_ready():
            raise ConnectionError("Rarus VPN route is unavailable")
        payload = b"" if body is None else json.dumps(body, ensure_ascii=False).encode()
        req = Request(url, data=payload, method=method, headers={
            **self.odata_headers, "Content-Type": "application/json",
            "Accept": "application/json",
        })
        try:
            with self.opener.open(req, timeout=40) as response:
                return response.read()
        except HTTPError as exc:
            if exc.code in AUTH_FAILURES:
                raise AuthenticationError(f"UNF OData rejected authorization ({exc.code})") \
                    from None
            raise

    def revise_documents(self):
        """Apply queued changes and cancellations to documents UNF already has."""
        for job in self.api("revision-jobs")["items"]:
            try:
                result = self.revise_document(job)
            except HTTPError as exc:
                result = {"error": odata_error(exc)}
            except ValueError as exc:
                result = {"error": str(exc)}
            self.api("revision-result", body={"event_id": job["event_id"], **result})
            LOG.info("Revision job %s (%s): done=%s", job["event_id"], job["kind"],
                     result.get("done", False))

    def revise_document(self, job):
        collection = job["collection"]
        if collection not in COLLECTIONS:
            raise ValueError("Unexpected revised document collection")
        ref = str(UUID(job["ref"]))
        entity = f"{collection}(guid'{ref}')"
        row = self.document(collection, ref)
        if row is None:
            raise ValueError("Документ не найден в УНФ по GUID")
        error = None
        if job["kind"] == "cancel":
            if row["Posted"]:
                self.send(f"{entity}/Unpost")
                row = self.document(collection, ref)
            done = not row["Posted"]
        elif job["kind"] == "update":
            if row["DeletionMark"]:
                raise ValueError("Документ в УНФ помечен на удаление")
            patch = self.revision_patch(row, job["lines"])
            if not (row["Posted"] and self.same_lines(row, patch)):
                error = self.rewrite(entity, row, patch)
                row = self.document(collection, ref)
            done = bool(row["Posted"]) and self.same_lines(row, patch)
        else:
            raise ValueError("Unknown revision kind")
        return {"ref": ref, "number": row["Number"], "date": row["Date"],
                "posted": row["Posted"], "done": done, "error": error}

    def rewrite(self, entity, row, patch):
        """Replace the lines of a document and post it; returns the posting error.

        UNF refuses to unpost a receipt whose goods are already shipped, but it
        can post it again with the new lines, so the document stays posted.
        """
        post = f"{entity}/Post?PostingModeOperational=false"
        was_posted, in_place = row["Posted"], False
        if was_posted:
            try:
                self.send(f"{entity}/Unpost")
            except HTTPError:
                in_place = True
        try:
            self.send(entity, patch, method="PATCH")
        except HTTPError:
            # Nothing changed: give the accountant back the posted document.
            if was_posted and not in_place:
                self.send(post)
            raise
        try:
            self.send(post)
        except HTTPError as exc:
            if not in_place:
                return "изменён, но не проведён. " + odata_error(exc)
            # The posted movements still match the old lines: put them back.
            self.send(entity, {key: row[key] for key in patch if key in row}, method="PATCH")
            self.send(post)
            return "изменение не проведено, оставлена прежняя версия. " + odata_error(exc)
        return None

    def revision_patch(self, row, wanted):
        """New goods section built on the lines UNF already has in this document."""
        current = row.get("Запасы")
        if not current:
            raise ValueError("В документе УНФ нет строк-образцов для изменения")
        composite = "Номенклатура_Key" not in current[0]
        product_key = "Номенклатура" if composite else "Номенклатура_Key"
        rates = None
        unused = list(current)
        next_key = max((int(line.get("КлючСвязи") or 0) for line in current), default=0)
        lines = []
        for number, item in enumerate(wanted, start=1):
            index = next((i for i, line in enumerate(unused)
                          if line.get(product_key) == item["product"]), None)
            if index is None:
                line = dict(current[0])
                line[product_key] = item["product"]
                if "КлючСвязи" in line:
                    next_key += 1
                    line["КлючСвязи"] = str(next_key)
                for key in ("Характеристика_Key", "Партия_Key"):
                    if key in line:
                        line[key] = str(UUID(int=0))
                for key in ("Содержание", "Резерв"):
                    if key in line:
                        line[key] = "" if key == "Содержание" else 0
            else:
                line = dict(unused.pop(index))
            line["LineNumber"] = str(number)
            line["Количество"] = item["quantity"]
            line["Цена"] = item["price"]
            vat = 0
            if "СтавкаНДС_Key" in line:
                if rates is None:
                    rates = self.odata("Catalog_СтавкиНДС")
                rate = item["vat_rate"]
                line["СтавкаНДС_Key"] = self.vat_rate_ref(rates, rate)
                vat = 0 if rate is None else round(item["amount"] * rate / (100 + rate), 2)
            for key, value in (("Сумма", item["amount"]), ("СуммаНДС", vat),
                               ("Всего", item["amount"]), ("ПроцентСкидкиНаценки", 0),
                               ("СуммаСкидкиНаценки", 0)):
                if key in line:
                    line[key] = value
            if "Резерв" in line:
                line["Резерв"] = min(float(line["Резерв"] or 0), item["quantity"])
            lines.append(line)
        patch = {"Запасы": lines,
                 "СуммаДокумента": round(sum(item["amount"] for item in wanted), 2)}
        if "СуммаВключаетНДС" in row:
            patch["СуммаВключаетНДС"] = True
        return patch

    @staticmethod
    def vat_rate_ref(rates, rate):
        found = [
            item for item in rates
            if not item["DeletionMark"] and not item["Расчетная"]
            and item["НеОблагается"] is (rate is None)
            and (rate is None or float(item["Ставка"]) == rate)
        ]
        if len(found) != 1:
            raise ValueError(f"Ставка НДС {rate} не найдена в УНФ однозначно")
        return found[0]["Ref_Key"]

    @staticmethod
    def same_lines(row, patch):
        def normalized(lines):
            return sorted((
                str(line.get("Номенклатура_Key") or line.get("Номенклатура")),
                float(line.get("Количество") or 0), float(line.get("Цена") or 0),
                float(line.get("Всего", line.get("Сумма")) or 0),
            ) for line in lines)

        return normalized(row.get("Запасы") or []) == normalized(patch["Запасы"])

    def create_document(self, job):
        kind = job.get("kind", "shipment")
        collection = DOCUMENTS[kind][0]
        ref = str(UUID(job["ref"]))
        for card in job.get("cards") or []:
            self.ensure_card(card)
        # A repeated job must find the document it already created, not add another.
        row = self.document(collection, ref)
        if row is None:
            self.send(collection, self.build_body(job, ref))
            row = self.document(collection, ref)
        if row is None:
            raise ValueError("1С не вернула созданный документ")
        error = None
        if not row["Posted"]:
            try:
                if kind in ("shipment", "supplier_return"):
                    self.place_on_warehouses(collection, ref, row)
                self.send(f"{collection}(guid'{ref}')/Post?PostingModeOperational=false")
            except HTTPError as exc:
                error = odata_error(exc)
            row = self.document(collection, ref)
        return {"ref": ref, "number": row["Number"], "date": row["Date"],
                "posted": row["Posted"], "error": error}

    def ensure_card(self, card):
        """Create a missing product, counterparty or contract under our GUID."""
        kind = card["kind"]
        collection, condition, keys = {
            "product": ("Catalog_Номенклатура", {"ТипНоменклатуры": "Запас"}, (
                "ЕдиницаИзмерения_Key", "КатегорияНоменклатуры_Key",
                "КоэффициентЕдиницыДляОтчетов", "МетодОценки",
                "НаправлениеДеятельности_Key", "СпособПополнения", "ВидСтавкиНДС",
                "СчетУчетаЗапасов_Key", "СчетУчетаЗатрат_Key", "ТипНоменклатуры",
                "ФиксированнаяСтоимость",
            )),
            "counterparty": ("Catalog_Контрагенты", {"Покупатель": True}, (
                "ВестиРасчетыПоДоговорам", "ВестиРасчетыПоДокументам",
                "ВестиРасчетыПоЗаказам", "ВестиУчетОплатыПоСчетам", "СтранаРегистрации_Key",
                "СчетУчетаАвансовПокупателя_Key", "СчетУчетаАвансовПоставщику_Key",
                "СчетУчетаРасчетовСПокупателем_Key", "СчетУчетаРасчетовСПоставщиком_Key",
            )),
            "contract": ("Catalog_ДоговорыКонтрагентов", {}, ("ВалютаРасчетов_Key",)),
        }[kind]
        ref = str(UUID(card["ref"]))
        if self.document(collection, ref) is not None:
            return
        # UNF returns nothing for "$filter=DeletionMark eq false" on some
        # catalogues, so the sample is chosen here.
        rows = [row for row in self.request(
            UNF, quote(collection), self.odata_headers, {"$top": 50, "$format": "json"},
        )["value"] if not row.get("DeletionMark") and not row.get("IsFolder")
            and all(row.get(key) == value for key, value in condition.items())]
        if not rows:
            raise ValueError(f"В УНФ нет карточки-образца: {collection}")
        body = {**self.defaults(rows[0], keys), "Ref_Key": ref, "Description": card["name"][:100]}
        if kind == "product":
            body.update({"Code": card["code"], "Артикул": card["article"],
                         "НаименованиеПолное": card["name"]})
        elif kind == "counterparty":
            person = "ФизическоеЛицо" if len(card["inn"]) == 12 else "ЮридическоеЛицо"
            body.update({
                "НаименованиеПолное": card["name"], "ИНН": card["inn"], "КПП": card["kpp"],
                "ВидКонтрагента": person, "ЮридическоеФизическоеЛицо": person,
                "Покупатель": card["role"] == "customer",
                "Поставщик": card["role"] == "provider",
            })
        else:
            body.update({
                "Owner": card["owner"], "Owner_Type": "StandardODATA.Catalog_Контрагенты",
                "Организация_Key": card["organization"],
                "ВидДоговора": "СПокупателем" if card["role"] == "customer"
                else "СПоставщиком",
                "НомерДоговора": card["number"],
            })
            if card["date"]:
                body["ДатаДоговора"] = card["date"] + "T00:00:00"
        self.send(collection, body)
        LOG.info("Created %s card %s", kind, ref)

    def place_on_warehouses(self, collection, ref, row):
        """Write every line off the warehouse that actually holds the goods."""
        lines = [dict(line) for line in row.get("Запасы") or []]
        if not lines or "Номенклатура_Key" not in lines[0]:
            return
        stock = {}
        for item in self.odata("AccumulationRegister_ЗапасыНаСкладах/Balance()"):
            holds = stock.setdefault(item["Номенклатура_Key"], {})
            warehouse = item["СтруктурнаяЕдиница_Key"]
            holds[warehouse] = holds.get(warehouse, 0) + float(item["КоличествоBalance"] or 0)
        head = row["СтруктурнаяЕдиница_Key"]
        chosen = []
        for line in lines:
            quantity = float(line["Количество"])
            holds = stock.get(line["Номенклатура_Key"], {})
            order = sorted(holds, key=lambda key: (key != head, -holds[key]))
            warehouse = next((key for key in order if holds[key] >= quantity), head)
            # Not enough anywhere: stay on the header warehouse and let UNF explain.
            if warehouse in holds:
                holds[warehouse] -= quantity
            chosen.append(warehouse)
        before = [line.get("СтруктурнаяЕдиница_Key") or head for line in lines]
        if row.get("ПоложениеСклада") != "ВТабличнойЧасти":
            before = [head] * len(lines)
        if chosen == before:
            return
        for line, warehouse in zip(lines, chosen):
            line["СтруктурнаяЕдиница_Key"] = warehouse
        self.send(f"{collection}(guid'{ref}')",
                  {"ПоложениеСклада": "ВТабличнойЧасти", "Запасы": lines}, method="PATCH")

    def sample(self, kind, organization):
        """The latest posted document of this kind supplies the defaults.

        UNF ignores "$filter" on the operation, so the choice is made here.
        """
        collection, operation = DOCUMENTS[kind]
        fields = "Ref_Key,Date,Posted,Организация_Key" + (",ВидОперации" if operation else "")
        rows = [row for row in self.odata(collection, {"$select": fields})
                if row["Posted"] and (not operation or row["ВидОперации"] == operation)]
        # A new organization (the sole proprietor) has no documents of its own yet.
        rows = [row for row in rows if row["Организация_Key"] == organization] or rows
        if rows:
            row = self.document(collection, max(rows, key=lambda row: row["Date"])["Ref_Key"])
            if row and row.get("Запасы"):
                return row, row["Запасы"][0]
        raise ValueError("В УНФ нет проведённого документа-образца: "
                         f"{collection} {operation or ''}".strip())

    def document_lines(self, job, sample_line):
        kind = job["kind"]
        priced = kind != "writeoff"
        taxed = kind not in ("surplus", "writeoff")
        rates = self.odata("Catalog_СтавкиНДС") if taxed else []
        lines = []
        for number, line in enumerate(job["lines"], start=1):
            built = {
                "LineNumber": str(number), "Количество": line["quantity"],
                "ЕдиницаИзмерения": sample_line["ЕдиницаИзмерения"],
                "ЕдиницаИзмерения_Type": sample_line["ЕдиницаИзмерения_Type"],
            }
            if "КлючСвязи" in sample_line:
                built["КлючСвязи"] = str(number)
            if kind == "customer_order":
                built.update({
                    "Номенклатура": line["product"],
                    "Номенклатура_Type": "StandardODATA.Catalog_Номенклатура",
                    "ТипНоменклатурыЗапас": True, "ДатаОтгрузки": job["date"],
                })
            else:
                built["Номенклатура_Key"] = line["product"]
            if kind == "supplier_order":
                built["ДатаПоступления"] = job["date"]
            if priced:
                built.update({"Цена": line["price"], "Сумма": line["amount"]})
            if taxed:
                rate = line["vat_rate"]
                built.update({
                    "СтавкаНДС_Key": self.vat_rate_ref(rates, rate),
                    "СуммаНДС": 0 if rate is None else
                    round(line["amount"] * rate / (100 + rate), 2),
                    "Всего": line["amount"],
                })
                if kind not in ("customer_order", "supplier_order"):
                    built["СтруктурнаяЕдиница_Key"] = job["warehouse"]
            lines.append(built)
        return lines

    @staticmethod
    def defaults(sample, keys):
        return {key: sample[key] for key in keys if key in sample}

    def build_body(self, job, ref):
        kind = job.setdefault("kind", "shipment")
        operation = DOCUMENTS[kind][1]
        sample, sample_line = self.sample(kind, job["organization"])
        body = {
            **self.defaults(sample, DEFAULTS), "Ref_Key": ref, "Date": job["date"],
            "Организация_Key": job["organization"], "Комментарий": job["comment"],
            "Запасы": self.document_lines(job, sample_line),
        }
        # Sales are numbered by UNF, everything else keeps the DragonZap number.
        if job.get("number"):
            body["Number"] = job["number"]
        if operation:
            body["ВидОперации"] = operation
        # The sample may belong to a VAT payer: lines without VAT say otherwise.
        if job["lines"] and all("vat_rate" in line and line["vat_rate"] is None
                                for line in job["lines"]):
            body["НалогообложениеНДС"] = "НеОблагаетсяНДС"
        if job.get("counterparty"):
            body["Контрагент_Key"] = job["counterparty"]
        if job.get("contract"):
            body["Договор_Key"] = job["contract"]
        if kind != "writeoff":
            body["СуммаДокумента"] = round(sum(line["amount"] for line in job["lines"]), 2)
        if kind not in ("surplus", "writeoff"):
            body["СуммаВключаетНДС"] = True
        if kind == "supplier_order":
            # The header unit of an order is a department, not a warehouse.
            body.update(self.defaults(sample, ("СтруктурнаяЕдиница_Key",)))
            body["ДатаПоступления"] = job["date"]
        elif kind == "customer_order":
            body["ДатаОтгрузки"] = job["date"]
        else:
            body["СтруктурнаяЕдиница_Key"] = job["warehouse"]
        if kind == "receipt":
            body["НомерВходящегоДокумента"] = job["supplier_number"]
        return body

    def catalog_page(self, job):
        collection, fields = CATALOGS[job["kind"]]
        if collection != job["collection"]:
            raise ValueError("Unexpected catalogue collection")
        rows = self.odata(collection, {"$orderby": "Ref_Key", "$top": job["limit"],
                                       "$skip": job["offset"], "$select": fields})
        normalized = [{
            "ref": row["Ref_Key"], "code": row.get("Code"), "name": row.get("Description"),
            "inn": row.get("ИНН"), "kpp": row.get("КПП"), "article": row.get("Артикул"),
            "owner": row.get("Owner") if row.get("Owner_Type") ==
            "StandardODATA.Catalog_Контрагенты" else None,
            "organization": row.get("Организация_Key"), "role": row.get("ВидДоговора"),
            "number": row.get("НомерДоговора"), "date": row.get("ДатаДоговора"),
            "deleted": row["DeletionMark"], "folder": row.get("IsFolder", False),
        } for row in rows]
        return self.api("catalog-page", body={"kind": job["kind"],
                        "scan": job["scan"] or str(uuid4()), "offset": job["offset"],
                        "rows": normalized})

    def everything(self, collection, params=None):
        rows = []
        while True:
            page = self.odata(collection, {**(params or {}), "$top": 1000, "$skip": len(rows)})
            rows.extend(page)
            if len(page) < 1000:
                return rows

    def finance_page(self, job):
        """Debts, this month's sales and payments of every counterparty."""
        start = f"datetime'{job['month_start']}'"
        totals = {}

        def add(ref, key, value):
            if ref and ref != str(UUID(int=0)) and value:
                row = totals.setdefault(ref, {})
                row[key] = row.get(key, 0) + value

        for register, side in (("РасчетыСПокупателями", "customer"),
                               ("РасчетыСПоставщиками", "supplier")):
            for row in self.everything(f"AccumulationRegister_{register}/Balance"):
                kind = "advance" if row["ТипРасчетов"] == "Аванс" else "debt"
                amount = row["СуммаBalance"]
                add(row["Контрагент_Key"], f"{side}_{kind}",
                    abs(amount) if kind == "advance" else amount)
        sales = self.everything(
            f"AccumulationRegister_Продажи/Turnovers(StartPeriod={start},"
            "Dimensions='Контрагент')")
        for row in sales:
            add(row["Контрагент_Key"], "sales", row["СуммаTurnover"])
            add(row["Контрагент_Key"], "cost", row["СебестоимостьTurnover"])
        for collection, key in (("Document_ПоступлениеНаСчет", "paid_in"),
                                ("Document_ПоступлениеВКассу", "paid_in"),
                                ("Document_РасходСоСчета", "paid_out"),
                                ("Document_РасходИзКассы", "paid_out")):
            for row in self.everything(collection, {
                    "$filter": f"Posted eq true and Date ge {start}", "$orderby": "Ref_Key"}):
                add(row.get("Контрагент_Key"), key, row.get("СуммаДокумента") or 0)
        rows = []
        for ref, values in totals.items():
            card = self.document("Catalog_Контрагенты", ref)
            rows.append({"ref": ref, "name": (card or {}).get("Description") or ref,
                         **{key: round(value, 2) for key, value in values.items()}})
        return self.api("finance-page",
                        body={"month_start": job["month_start"], "rows": rows})

    def inbound_page(self, job):
        collection = job["collection"]
        if collection not in COLLECTIONS:
            raise ValueError("Unexpected inbound document collection")
        rows = self.odata(collection, {"$orderby": "Ref_Key", "$top": job["limit"],
                                       "$skip": job["offset"]})
        normalized = [{
            "ref": row["Ref_Key"], "number": row["Number"], "date": row["Date"],
            "posted": row["Posted"], "deleted": row["DeletionMark"],
            "operation": row.get("ВидОперации"), "data": row,
        } for row in rows]
        return self.api("inbound-page", body={"kind": job["kind"],
                        "scan": job["scan"] or str(uuid4()), "offset": job["offset"],
                        "rows": normalized})

    def balance_page(self, job):
        warehouse = job["kind"] == "warehouse_balance"
        if not warehouse and job["kind"] != "accounting_balance":
            raise ValueError("Unexpected balance kind")
        register = "AccumulationRegister_ЗапасыНаСкладах" if warehouse else \
            "AccumulationRegister_Запасы"
        dimension = "СтруктурнаяЕдиница_Key" if warehouse else \
            "СтруктурнаяЕдиница,СтруктурнаяЕдиница_Type"
        path = (register + f"/Balance(Period=datetime'{job['period']}',"
                "Dimensions='Номенклатура,Организация,СтруктурнаяЕдиница')")
        rows = self.odata(path, {"$orderby": "Номенклатура_Key,Организация_Key," + dimension,
                                 "$top": job["limit"], "$skip": job["offset"]})
        normalized = [{
            "product": row["Номенклатура_Key"], "organization": row["Организация_Key"],
            "warehouse": row["СтруктурнаяЕдиница_Key"] if warehouse else row["СтруктурнаяЕдиница"],
            "warehouse_type": "StandardODATA.Catalog_СтруктурныеЕдиницы" if warehouse else
            row["СтруктурнаяЕдиница_Type"],
            "quantity": row["КоличествоBalance"], "amount": row.get("СуммаBalance"),
            "net_amount": row.get("СуммаБезНДСBalance"),
        } for row in rows]
        return self.api("balance-page", body={"kind": job["kind"], "scan": job["scan"],
                        "offset": job["offset"], "rows": normalized})

    @staticmethod
    def observation(job, row):
        version = {key: job[key] for key in (
            "event_id", "message_no", "sent_at", "previous_received_at",
        )}
        lines = None
        if "Запасы" in row:
            lines = [{
                "ref": line.get("Номенклатура_Key") or (
                    line.get("Номенклатура") if line.get("Номенклатура_Type") ==
                    "StandardODATA.Catalog_Номенклатура" else None
                ),
                "quantity": line.get("Количество"), "price": line.get("Цена"),
                "amount": line.get("Всего", line.get("Сумма")),
            } for line in row["Запасы"]]
        return {**version, "ref": row["Ref_Key"], "number": row["Number"],
                "date": row["Date"], "posted": row["Posted"], "deleted": row["DeletionMark"],
                "audit": {
                    "party_ref": row.get("Контрагент_Key"), "contract_ref": row.get("Договор_Key"),
                    "organization_ref": row.get("Организация_Key"),
                    "basis_ref": row.get("ДокументОснование_Key") or (
                        row.get("ДокументОснование") if str(row.get("ДокументОснование_Type", ""))
                        .startswith("StandardODATA.Document_") else None
                    ),
                    "total": row.get("СуммаДокумента"), "lines": lines,
                }}

    def reconcile(self, jobs, seen, deadline=None):
        observed, missing = [], []
        processed = 0
        for job in jobs:
            if deadline is not None and time.monotonic() >= deadline:
                break
            self.deliver()
            processed += 1
            if job["event_id"] in seen:
                continue
            seen.add(job["event_id"])
            if job["collection"] not in COLLECTIONS:
                continue
            try:
                rows = [self.document(job["collection"], ref) for ref in set(job["refs"])]
                actual = [row for row in rows if row is not None]
                if len(actual) == 1:
                    observed.append(self.observation(job, actual[0]))
                else:
                    missing.append({key: job[key] for key in (
                        "event_id", "message_no", "sent_at", "previous_received_at",
                    )} | {"reason": "ambiguous" if actual else "missing"})
            except (HTTPError, URLError, TimeoutError, ConnectionError,
                    ValueError, KeyError) as exc:
                LOG.warning("Document %s check deferred: %s %s", job["event_id"],
                            type(exc).__name__, getattr(exc, "code", ""))
        result = self.api("observations", body={"items": observed, "missing": missing})
        return {**result, "processed": processed}

    def reconcile_pages(self, deadline):
        cursor_path = self.state_dir / "cursor.txt"
        cursor = int(cursor_path.read_text().strip() or "0") if cursor_path.exists() else 0
        seen = set()
        # Recent delivered documents get confirmation promptly, while the
        # historical cursor sweeps older failures and already verified records.
        recent = self.api("pending", {"recent": "true", "limit": 12})
        result = self.reconcile(recent["items"], seen, min(deadline, time.monotonic() + 20))
        LOG.info("Recent observations accepted: %s", result["applied"])
        if time.monotonic() >= deadline:
            return
        page = self.api("pending", {
            # Проверка старых документов на сервере долгая: берём понемногу
            "after_id": cursor, "limit": 6, "include_reconciled": "true",
        })
        historical = self.reconcile(page["items"], seen, deadline)
        processed = historical["processed"]
        next_cursor = page["next_after_id"] if processed == len(page["items"]) else (
            page["items"][processed - 1]["event_id"] if processed else cursor
        )
        temporary = cursor_path.with_suffix(".tmp")
        temporary.write_text(str(next_cursor))
        temporary.replace(cursor_path)
        LOG.info("Historical observations accepted: %s", historical["applied"])

    def cycle(self, deadline):
        self.odata("Document_РасходнаяНакладная", {"$top": 1, "$select": "Ref_Key,Number,Posted"})
        self.reconcile_pages(min(deadline, time.monotonic() + 35))
        # Round-robin pages with a time budget; one transient source failure must
        # not starve other collections. No concurrent OData requests.
        for _ in range(3):
            progress = False
            for endpoint, handler in (("catalog-jobs", self.catalog_page),
                                      ("inbound-jobs", self.inbound_page),
                                      ("balance-jobs", self.balance_page),
                                      ("finance-jobs", self.finance_page)):
                if time.monotonic() >= deadline:
                    break
                try:
                    queued = self.api(endpoint)["items"]
                except HTTPError as exc:
                    if exc.code != 404:  # the application is not updated yet
                        raise
                    continue
                for job in queued:
                    self.deliver()
                    if time.monotonic() >= deadline:
                        break
                    try:
                        result = handler(job)
                        LOG.info("%s page complete=%s next=%s", job["kind"],
                                 result.get("complete"), result.get("next_offset"))
                        progress = True
                    except (HTTPError, URLError, TimeoutError, ConnectionError, ValueError) as exc:
                        LOG.warning("%s page deferred: %s %s", job["kind"], type(exc).__name__,
                                    getattr(exc, "code", ""))
            if not progress or time.monotonic() >= deadline:
                break
        result = self.api("inbound-auto-documents", body={})
        LOG.info("Incoming documents: %s", result)
        (self.state_dir / "last-success").touch()
