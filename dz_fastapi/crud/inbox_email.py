import logging
from datetime import date, datetime, time, timedelta
from typing import List, Optional, Set, Tuple

from sqlalchemy import and_, case, delete, func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from dz_fastapi.core.time import MOSCOW_TZ, now_moscow
from dz_fastapi.models.inbox_email import EmailRulePattern, InboxEmail
from dz_fastapi.models.partner import CustomerOrderConfig, Provider, SupplierResponseConfig

logger = logging.getLogger("dz_fastapi")


# ---------------------------------------------------------------------------
# InboxEmail CRUD
# ---------------------------------------------------------------------------


async def get_inbox_email(
    session: AsyncSession, email_id: int
) -> Optional[InboxEmail]:
    result = await session.execute(
        select(InboxEmail).where(InboxEmail.id == email_id)
    )
    return result.scalars().first()


INBOX_STATUSES = (
    "no_rule", "pending", "error", "processed", "ignored", "notification", "review", "queued",
)
ATTENTION_STATUSES = ("no_rule", "error", "review")


def inbox_status_expr():
    """States shared by the list, counters and the detail view."""
    result = InboxEmail.processing_result["status"].as_string()
    subject = func.lower(func.coalesce(InboxEmail.subject, ""))
    sender = func.lower(InboxEmail.from_email)
    notification = and_(
        InboxEmail.rule_type.is_(None),
        InboxEmail.has_attachments.is_not(True),
        or_(
            and_(sender == "supplier@emex.ru", subject.like("извещение о загрузке прайс-листа%")),
            and_(sender == "marketplace@seller.ozon.ru", subject.like("есть новый заказ%")),
        ),
    )
    return case(
        (InboxEmail.rule_type.in_(("ignore", "spam")), "ignored"),
        (or_(InboxEmail.processing_error != "", result == "failed"), "error"),
        (result.in_(("missing_config", "pending_manual_review", "partially_triggered")), "review"),
        (notification, "notification"),
        (InboxEmail.rule_type.is_(None), "no_rule"),
        (result == "queued", "queued"),
        (InboxEmail.processed.is_(True), "processed"),
        else_="pending",
    )


async def inbox_latest_id(session: AsyncSession, email_account_id: int | None = None) -> int:
    stmt = select(InboxEmail.id).order_by(InboxEmail.id.desc()).limit(1)
    if email_account_id is not None:
        stmt = stmt.where(InboxEmail.email_account_id == email_account_id)
    return await session.scalar(stmt) or 0


def _received_expr():
    """Когда письмо пришло; если дата не известна — когда загружено."""
    return func.coalesce(InboxEmail.received_at, InboxEmail.fetched_at)


async def list_inbox_emails(
    session: AsyncSession,
    *,
    email_account_id: Optional[int] = None,
    days: int = 3,
    date_from: Optional[date] = None,
    date_to: Optional[date] = None,
    page: int = 1,
    page_size: int = 50,
    only_unprocessed: bool = False,
    status: Optional[str] = None,
    subject_contains: Optional[str] = None,
    sender_contains: Optional[str] = None,
    customer_id: Optional[int] = None,
    provider_id: Optional[int] = None,
) -> Tuple[List[InboxEmail], int, dict]:
    """Список писем: ящик, период (дни или даты), статус, поиск.

    Период считается по дате получения письма (а не загрузки). Возвращает
    также счётчики по статусам для текущих фильтров без самого статуса.
    """
    received = _received_expr()
    filters = []
    if date_from or date_to:
        if date_from:
            filters.append(
                received >= datetime.combine(date_from, time.min, tzinfo=MOSCOW_TZ)
            )
        if date_to:
            filters.append(
                received
                < datetime.combine(
                    date_to + timedelta(days=1), time.min, tzinfo=MOSCOW_TZ
                )
            )
    else:
        filters.append(received >= now_moscow() - timedelta(days=days))

    if email_account_id is not None:
        filters.append(InboxEmail.email_account_id == email_account_id)
    if only_unprocessed:
        filters.append(InboxEmail.rule_type.is_(None))
    normalized_subject = (subject_contains or "").strip()
    if normalized_subject:
        filters.append(InboxEmail.subject.ilike(f"%{normalized_subject}%"))

    normalized_sender = (sender_contains or "").strip().lower()
    if normalized_sender:
        filters.append(
            func.lower(InboxEmail.from_email).like(f"%{normalized_sender}%")
        )

    has_partner_filter = customer_id is not None or provider_id is not None
    if has_partner_filter:
        partner_emails: Set[str] = set()
        if customer_id is not None:
            partner_emails.update(
                await _collect_customer_order_emails(session, customer_id)
            )
        if provider_id is not None:
            partner_emails.update(
                await _collect_provider_sender_emails(session, provider_id)
            )
        if not partner_emails:
            return [], 0, {name: 0 for name in INBOX_STATUSES}
        filters.append(
            func.lower(InboxEmail.from_email).in_(sorted(partner_emails))
        )

    status_expr = inbox_status_expr()
    counts_result = await session.execute(
        select(status_expr, func.count())
        .select_from(InboxEmail)
        .where(and_(*filters))
        .group_by(status_expr)
    )
    counts = {name: 0 for name in INBOX_STATUSES}
    for name, count in counts_result.all():
        counts[name] = int(count)

    page_filters = list(filters)
    if status == "attention":
        page_filters.append(status_expr.in_(ATTENTION_STATUSES))
        total = sum(counts[name] for name in ATTENTION_STATUSES)
    elif status in INBOX_STATUSES:
        page_filters.append(status_expr == status)
        total = counts[status]
    else:
        total = sum(counts.values())

    items_result = await session.execute(
        select(InboxEmail, status_expr.label("inbox_status"))
        .where(and_(*page_filters))
        .order_by(received.desc(), InboxEmail.id.desc())
        .offset((page - 1) * page_size)
        .limit(page_size)
    )
    items = []
    for email, email_status in items_result:
        email.inbox_status = email_status
        items.append(email)
    return items, total, counts


def _normalize_email_set(value: object) -> Set[str]:
    if value is None:
        return set()
    if isinstance(value, str):
        chunks = value.split(",")
    elif isinstance(value, (list, tuple, set)):
        chunks = [str(item or "") for item in value]
    else:
        chunks = [str(value)]

    normalized: Set[str] = set()
    for chunk in chunks:
        cleaned = chunk.strip().lower()
        if cleaned:
            normalized.add(cleaned)
    return normalized


async def _collect_customer_order_emails(
    session: AsyncSession, customer_id: int
) -> Set[str]:
    rows = (
        await session.execute(
            select(
                CustomerOrderConfig.order_email,
                CustomerOrderConfig.order_emails,
            ).where(
                CustomerOrderConfig.customer_id == customer_id,
                CustomerOrderConfig.is_active.is_(True),
            )
        )
    ).all()

    emails: Set[str] = set()
    for row in rows:
        emails.update(_normalize_email_set(row.order_email))
        emails.update(_normalize_email_set(row.order_emails))
    return emails


async def _collect_provider_sender_emails(
    session: AsyncSession, provider_id: int
) -> Set[str]:
    emails: Set[str] = set()

    provider = (
        await session.execute(
            select(Provider.email_incoming_price).where(
                Provider.id == provider_id
            )
        )
    ).first()
    if provider is not None:
        emails.update(_normalize_email_set(provider.email_incoming_price))

    rows = (
        await session.execute(
            select(SupplierResponseConfig.sender_emails).where(
                SupplierResponseConfig.provider_id == provider_id,
                SupplierResponseConfig.is_active.is_(True),
            )
        )
    ).all()
    for row in rows:
        emails.update(_normalize_email_set(row.sender_emails))

    return emails


async def exists_inbox_email(
    session: AsyncSession,
    *,
    email_account_id: int,
    uid: str,
    folder: Optional[str] = None,
) -> bool:
    """Проверка: письмо с таким uid уже есть в БД."""
    filters = [
        InboxEmail.email_account_id == email_account_id,
        InboxEmail.uid == uid,
    ]
    if folder is not None:
        filters.append(InboxEmail.folder == folder)
    result = await session.execute(
        select(func.count()).select_from(InboxEmail).where(and_(*filters))
    )
    return result.scalar_one() > 0


async def create_inbox_email(
    session: AsyncSession,
    *,
    email_account_id: int,
    uid: Optional[str],
    folder: Optional[str],
    from_email: str,
    from_name: Optional[str],
    subject: Optional[str],
    body_preview: Optional[str],
    body_full: Optional[str],
    has_attachments: bool,
    attachment_info: list,
    received_at: Optional[datetime],
    imap_uidvalidity: Optional[int] = None,
) -> InboxEmail:
    obj = InboxEmail(
        email_account_id=email_account_id,
        uid=uid,
        imap_uidvalidity=imap_uidvalidity,
        folder=folder,
        from_email=from_email,
        from_name=from_name,
        subject=subject,
        body_preview=body_preview,
        body_full=body_full,
        has_attachments=has_attachments,
        attachment_info=attachment_info,
        received_at=received_at,
        fetched_at=now_moscow(),
    )
    session.add(obj)
    await session.flush()
    await session.refresh(obj)
    return obj


async def update_inbox_email_rule(
    session: AsyncSession,
    *,
    email: InboxEmail,
    rule_type: str,
    rule_set_by_id: Optional[int] = None,
    auto_detected: bool = False,
) -> InboxEmail:
    email.rule_type = rule_type
    email.rule_set_at = now_moscow()
    email.rule_set_by_id = rule_set_by_id
    email.rule_auto_detected = auto_detected
    session.add(email)
    await session.flush()
    return email


async def mark_processed(
    session: AsyncSession,
    *,
    email: InboxEmail,
    result: Optional[dict] = None,
    error: Optional[str] = None,
) -> InboxEmail:
    email.processed = True
    email.processed_at = now_moscow()
    email.processing_result = result
    email.processing_error = error
    session.add(email)
    await session.flush()
    return email


async def cleanup_old_inbox_emails(
    session: AsyncSession, max_days: int = 7
) -> int:
    """Удаляет письма старше max_days дней. Возвращает кол-во удалённых."""
    cutoff = now_moscow() - timedelta(days=max_days)
    result = await session.execute(
        delete(InboxEmail).where(InboxEmail.fetched_at < cutoff)
    )
    await session.commit()
    return result.rowcount


# ---------------------------------------------------------------------------
# EmailRulePattern CRUD
# ---------------------------------------------------------------------------


async def list_rule_patterns(
    session: AsyncSession,
    *,
    email_account_id: Optional[int] = None,
    rule_type: Optional[str] = None,
    active_only: bool = True,
) -> List[EmailRulePattern]:
    filters = []
    if active_only:
        filters.append(EmailRulePattern.is_active.is_(True))
    if email_account_id is not None:
        filters.append(
            (EmailRulePattern.email_account_id == email_account_id)
            | (EmailRulePattern.email_account_id.is_(None))
        )
    if rule_type is not None:
        filters.append(EmailRulePattern.rule_type == rule_type)

    result = await session.execute(
        select(EmailRulePattern)
        .where(and_(*filters) if filters else True)
        .order_by(EmailRulePattern.times_applied.desc())
    )
    return result.scalars().all()


async def get_rule_pattern(
    session: AsyncSession, pattern_id: int
) -> Optional[EmailRulePattern]:
    result = await session.execute(
        select(EmailRulePattern).where(EmailRulePattern.id == pattern_id)
    )
    return result.scalars().first()


async def create_rule_pattern(
    session: AsyncSession,
    *,
    email_account_id: Optional[int],
    from_email_pattern: Optional[str],
    from_domain_pattern: Optional[str],
    subject_keywords: List[str],
    requires_attachments: Optional[bool],
    attachment_extensions: List[str],
    rule_type: str,
    created_by_id: Optional[int],
) -> EmailRulePattern:
    obj = EmailRulePattern(
        email_account_id=email_account_id,
        from_email_pattern=from_email_pattern,
        from_domain_pattern=from_domain_pattern,
        subject_keywords=subject_keywords,
        requires_attachments=requires_attachments,
        attachment_extensions=attachment_extensions,
        rule_type=rule_type,
        created_by_id=created_by_id,
    )
    session.add(obj)
    await session.flush()
    await session.refresh(obj)
    return obj


async def update_rule_pattern(
    session: AsyncSession,
    *,
    pattern: EmailRulePattern,
    **kwargs,
) -> EmailRulePattern:
    for key, value in kwargs.items():
        if hasattr(pattern, key) and value is not None:
            setattr(pattern, key, value)
    session.add(pattern)
    await session.flush()
    return pattern


async def increment_pattern_applied(
    session: AsyncSession, pattern: EmailRulePattern
) -> None:
    pattern.times_applied = (pattern.times_applied or 0) + 1
    session.add(pattern)
    await session.flush()


async def increment_pattern_confirmed(
    session: AsyncSession, pattern: EmailRulePattern
) -> None:
    pattern.times_confirmed = (pattern.times_confirmed or 0) + 1
    session.add(pattern)
    await session.flush()


async def delete_rule_pattern(session: AsyncSession, pattern_id: int) -> bool:
    pattern = await get_rule_pattern(session, pattern_id)
    if not pattern:
        return False
    session.delete(pattern)
    await session.commit()
    return True


async def find_matching_pattern(
    session: AsyncSession,
    *,
    email_account_id: int,
    from_email: str,
    subject: str,
    has_attachments: bool,
    attachment_extensions: List[str],
) -> Optional[EmailRulePattern]:
    """
    Ищет наиболее подходящий паттерн для входящего письма.
    Возвращает первый совпавший паттерн (сортировка по times_applied desc).
    """
    patterns = await list_rule_patterns(
        session,
        email_account_id=email_account_id,
        active_only=True,
    )

    from_domain = (
        from_email.split("@")[-1].lower() if "@" in from_email else ""
    )
    subject_lower = subject.lower() if subject else ""

    for pattern in patterns:
        # Проверка from_email
        if pattern.from_email_pattern:
            if pattern.from_email_pattern.lower() != from_email.lower():
                continue

        # Проверка домена отправителя
        if pattern.from_domain_pattern:
            if pattern.from_domain_pattern.lower() != from_domain:
                continue

        # Проверка ключевых слов в теме
        keywords = pattern.subject_keywords or []
        if keywords and not all(
            kw.lower() in subject_lower for kw in keywords
        ):
            continue

        # Проверка наличия вложений
        if pattern.requires_attachments is not None:
            if pattern.requires_attachments != has_attachments:
                continue

        # Проверка расширений вложений
        ext_list = pattern.attachment_extensions or []
        if ext_list and attachment_extensions:
            if not any(ext in attachment_extensions for ext in ext_list):
                continue

        return pattern  # первый совпавший

    return None
