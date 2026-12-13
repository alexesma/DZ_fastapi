"""IMAP checkpoints are scoped to a folder and its UIDVALIDITY generation."""

from dataclasses import dataclass, field

from sqlalchemy import insert, select, update

from dz_fastapi.models.inbox_email import inbox_folder_cursor


def parse_imap_uid(value) -> int | None:
    if isinstance(value, bytes):
        value = value.decode("ascii", errors="ignore")
    if not isinstance(value, str) or not value.isascii() or not value.isdigit():
        return None
    if len(value) > 10:
        return None
    uid = int(value)
    return uid if 0 < uid <= 4_294_967_295 else None


def mailbox_response_uid(mailbox, code):
    # SELECT returns these IMAP response codes without an extra network request.
    client = getattr(mailbox, "client", None)
    if client is None:
        return None
    _, values = client.response(code)
    return parse_imap_uid(values[-1]) if values else None


@dataclass(frozen=True)
class FolderCursor:
    uidvalidity: int
    last_uid: int | None
    accept_legacy: bool


@dataclass
class FolderBatch:
    previous: FolderCursor | None
    uidvalidity: int | None = None
    accept_legacy: bool = True
    lower_bound: int | None = None
    scanned_uids: list[int] = field(default_factory=list)
    acknowledged: set[int] = field(default_factory=set)

    def start(self, uidvalidity: int | None) -> None:
        self.uidvalidity = uidvalidity
        if self.previous is not None:
            self.accept_legacy = (
                self.previous.uidvalidity == uidvalidity and self.previous.accept_legacy
            )
            if self.previous.uidvalidity == uidvalidity:
                self.lower_bound = self.previous.last_uid

    def scan(self, uids: list[int], uidnext: int | None = None) -> None:
        self.scanned_uids = sorted(set(uids))
        if self.lower_bound is None:
            if self.scanned_uids:
                self.lower_bound = self.scanned_uids[0] - 1
            elif uidnext:
                self.lower_bound = uidnext - 1

    def checkpoint(self) -> FolderCursor | None:
        if self.uidvalidity is None:
            return None
        last_uid = self.lower_bound
        for uid in self.scanned_uids:
            if uid not in self.acknowledged:
                break
            last_uid = uid
        return FolderCursor(self.uidvalidity, last_uid, self.accept_legacy)


async def load_inbox_cursors(session, account_id: int) -> dict[str, FolderCursor]:
    table = inbox_folder_cursor
    result = await session.execute(select(table).where(table.c.account_id == account_id))
    return {
        row.folder: FolderCursor(row.uidvalidity, row.last_uid, row.accept_legacy)
        for row in result
    }


async def save_inbox_cursors(session, account_id: int, batches: dict[str, FolderBatch]) -> None:
    """Only the account lock owner can store checkpoints."""
    table = inbox_folder_cursor
    changed = False
    for folder, batch in batches.items():
        cursor = batch.checkpoint()
        if cursor is None or cursor == batch.previous:
            continue
        values = dict(uidvalidity=cursor.uidvalidity, last_uid=cursor.last_uid,
                      accept_legacy=cursor.accept_legacy)
        if batch.previous is None:
            stmt = insert(table).values(account_id=account_id, folder=folder, **values)
        else:
            stmt = update(table).where(
                table.c.account_id == account_id, table.c.folder == folder,
            ).values(**values)
        await session.execute(stmt)
        changed = True
    if changed:
        await session.commit()
