"""Prepare the official Emex tape PDF and route it through Windows printing."""

import base64

from sqlalchemy import select

from dz_fastapi.models.notification import AppNotificationLevel
from dz_fastapi.models.partner import CustomerPriceListConfig
from dz_fastapi.models.printing import PrintJob
from dz_fastapi.services.emex import EmexError, emex_client, request
from dz_fastapi.services.emex_invoices import invoice_from_shipment
from dz_fastapi.services.notifications import create_notification


async def enqueue_stickers(session, shipment, user_id):
    configs = (await session.scalars(select(CustomerPriceListConfig).where(
        CustomerPriceListConfig.customer_id == shipment.customer_id,
        CustomerPriceListConfig.is_active.is_(True),
        CustomerPriceListConfig.emex_sticker_printer_id.is_not(None),
        CustomerPriceListConfig.emex_price_list_code.is_not(None),
    ).limit(2))).all()
    if not configs:
        return None
    if len(configs) != 1:
        return {"error": "Выберите один принтер Emex для клиента"}
    config = configs[0]
    job = PrintJob(
        request_key=f"emex-stickers-{shipment.id}",
        user_id=user_id, device_id=config.emex_sticker_printer_id,
        kind="label", title=f"Emex · {shipment.doc_number or shipment.id}"[:160],
        html="", status="emex_prepare",
        emex_context={"config_id": config.id, "shipment_id": shipment.id},
    )
    session.add(job)
    await session.flush()
    return {"job_id": job.id, "message": "Стикеры Emex поставлены в очередь подготовки"}


async def cancel_unstarted_stickers(session, shipment_id):
    job = await session.scalar(select(PrintJob).where(
        PrintJob.request_key == f"emex-stickers-{shipment_id}",
    ).with_for_update(of=PrintJob))
    if job is None:
        return
    if job.status in {"emex_prepare", "error"} and not job.emex_context.get("create_started"):
        await session.delete(job)
        return
    raise ValueError(
        "Создание документа Emex уже началось. Сверьте документ Emex перед корректировкой"
    )


async def _notify(session, job, message, level):
    if job.user_id:
        await create_notification(
            session, user_id=job.user_id, title=job.title, message=message, level=level,
            link=f"/warehouse/shipments/{job.emex_context['shipment_id']}", commit=False,
        )


async def _failed(session, job, exc):
    context = job.emex_context
    if context.get("create_started") and not context.get("document_id"):
        job.status = "emex_unknown"
        job.error = f"Проверьте, создан ли документ в Emex. {exc}"[:2000]
    else:
        job.status = "error"
        job.error = str(exc)[:2000]
    await _notify(session, job, job.error, AppNotificationLevel.WARNING)
    await session.commit()


async def _prepare(session, job):
    context = job.emex_context
    config_id, shipment_id = context["config_id"], context["shipment_id"]
    document_id = context.get("document_id")
    try:
        if not job.device.active:
            raise EmexError("Принтер стикеров Emex недоступен. Проверьте регистрацию принтера")
        async with emex_client(config_id) as client:
            if not document_id:
                config = await session.get(CustomerPriceListConfig, config_id)
                if not config or not config.is_active or not config.emex_price_list_code:
                    raise EmexError("Настройка Emex отключена")
                invoice = await invoice_from_shipment(session, config, shipment_id)
                if invoice["warnings"]:
                    raise EmexError("\n".join(invoice["warnings"]))
                body = {**invoice["body"], "stickerType": "supplierStickered"}
                job.status = "emex_unknown"
                job.error = "Ожидается ответ о создании документа Emex"
                job.emex_context = {**context, "create_started": True}
                await session.commit()
                try:
                    result = await request(client, "POST", "/invoices/create", payload=body)
                except EmexError as exc:
                    if exc.status in {400, 401, 403, 422, 429}:
                        job.emex_context = context
                    raise
                document_id = result.get("documentId")
                if type(document_id) is not int or document_id <= 0:
                    raise EmexError("Emex не вернул идентификатор документа для стикеров")
                job.emex_context = {**job.emex_context, "document_id": document_id}
                job.status = "emex_prepare"
                job.error = None
                await session.commit()
                return
            await request(client, "GET", f"/invoices/{document_id}/stickers")
            pdf = await request(
                client, "POST", f"/invoices/{document_id}/stickers/print",
                payload={"format": "tape"}, pdf=True,
            )
            if len(pdf) > 15_000_000:
                raise EmexError("PDF стикеров больше 15 МБ. Напечатайте его из раздела Emex")
    except EmexError as exc:
        await _failed(session, job, exc)
        return
    job.pdf_base64 = base64.b64encode(pdf).decode("ascii")
    job.status = "pending"
    job.error = None
    await _notify(
        session, job,
        f"Стикеры отправлены в очередь принтера {job.device.display_name}. "
        f"После наклейки завершите стикерование в разделе Emex по документу №{document_id}.",
        AppNotificationLevel.INFO,
    )
    await session.commit()


async def prepare_sticker_jobs(session_factory):
    async with session_factory() as session:
        ids = (await session.scalars(select(PrintJob.id).where(
            PrintJob.status == "emex_prepare",
        ).order_by(PrintJob.id).limit(10))).all()
    for job_id in ids:
        async with session_factory() as session:
            job = await session.scalar(select(PrintJob).where(
                PrintJob.id == job_id, PrintJob.status == "emex_prepare",
            ).with_for_update(of=PrintJob, skip_locked=True))
            if job:
                await _prepare(session, job)
