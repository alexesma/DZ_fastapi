from datetime import date, datetime, time, timedelta

from pydantic import BaseModel, ConfigDict, Field, model_validator

from dz_fastapi.core.time import MOSCOW_TZ

CLOCK = r"^([01][0-9]|2[0-3]):[0-5][0-9]$"


class DispatchSlot(BaseModel):
    model_config = ConfigDict(extra="forbid")
    cutoff: str = Field(pattern=CLOCK)
    ready: str = Field(pattern=CLOCK)
    pickup: str = Field(pattern=CLOCK)

    @model_validator(mode="after")
    def chronological(self):
        if not self.cutoff <= self.ready <= self.pickup:
            raise ValueError("Проверьте порядок времени приёма, сборки и приезда машины")
        return self


class DispatchCalendar(BaseModel):
    model_config = ConfigDict(extra="forbid")
    week: dict[str, DispatchSlot] = Field(min_length=1, max_length=7)
    exceptions: dict[str, DispatchSlot | None] = Field(default_factory=dict, max_length=366)
    warning_minutes: int = Field(default=30, ge=0, le=1440)

    @model_validator(mode="after")
    def valid_keys(self):
        if not set(self.week) <= set("1234567"):
            raise ValueError("Номер дня недели должен быть от 1 до 7")
        for key in self.exceptions:
            if date.fromisoformat(key).isoformat() != key:
                raise ValueError("Дата должна быть в формате ГГГГ-ММ-ДД")
        return self

    def slot(self, day):
        return self.exceptions.get(day.isoformat(), self.week.get(str(day.isoweekday())))

    def next_day(self, start):
        for offset in range(7 * (len(self.exceptions) + 1)):
            day = start + timedelta(days=offset)
            if self.slot(day):
                return day
        raise ValueError("Не найден день отгрузки")


def dispatch_plan(raw, received_at: datetime | None, override: date | None = None):
    if not raw or not received_at:
        return None
    calendar = DispatchCalendar.model_validate(raw)
    local = (received_at.astimezone(MOSCOW_TZ) if received_at.tzinfo
             else received_at.replace(tzinfo=MOSCOW_TZ))
    day = local.date()
    slot = calendar.slot(day)
    if not slot or local.time() >= time.fromisoformat(slot.cutoff):
        day = calendar.next_day(day + timedelta(days=1))
    if override:
        day = calendar.next_day(override)
    slot = calendar.slot(day)

    def stamp(value):
        return datetime.combine(day, time.fromisoformat(value), tzinfo=MOSCOW_TZ)

    return {
        "day": day, "cutoff": stamp(slot.cutoff), "ready": stamp(slot.ready),
        "pickup": stamp(slot.pickup), "warning_minutes": calendar.warning_minutes,
        "manual": override is not None,
    }
