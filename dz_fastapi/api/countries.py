from typing import List, Optional

from fastapi import APIRouter, Depends, HTTPException, status
from pydantic import BaseModel, ConfigDict, Field, field_validator
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from dz_fastapi.api.deps import require_admin
from dz_fastapi.core.db import get_session
from dz_fastapi.models.country import Country
from dz_fastapi.services.countries import reload_directory

router = APIRouter(prefix="/countries", tags=["countries"])


class CountryBase(BaseModel):
    code: str = Field(pattern=r"^\d{3}$", description="Цифровой код ОКСМ, три цифры")
    alpha2: Optional[str] = Field(default=None, max_length=2)
    name: str = Field(min_length=1, max_length=255)
    is_active: bool = True

    @field_validator("alpha2", mode="before")
    @classmethod
    def _alpha2(cls, value):
        text = str(value or "").strip().upper()
        return text or None

    @field_validator("name", mode="before")
    @classmethod
    def _name(cls, value):
        return " ".join(str(value or "").split())


class CountryUpdate(BaseModel):
    code: Optional[str] = Field(default=None, pattern=r"^\d{3}$")
    alpha2: Optional[str] = Field(default=None, max_length=2)
    name: Optional[str] = Field(default=None, min_length=1, max_length=255)
    is_active: Optional[bool] = None


class CountryOut(CountryBase):
    id: int

    model_config = ConfigDict(from_attributes=True)


@router.get("/", response_model=List[CountryOut])
async def list_countries(session: AsyncSession = Depends(get_session)):
    """Справочник стран ОКСМ: цифровой код, альфа-2, название."""
    rows = (await session.execute(select(Country).order_by(Country.name))).scalars().all()
    # Страница справочника и выбор страны читают список — заодно освежаем кэш
    # этого процесса (правки могли прийти из другого).
    await reload_directory(session)
    return rows


@router.post("/", response_model=CountryOut, status_code=status.HTTP_201_CREATED)
async def create_country(
    payload: CountryBase,
    session: AsyncSession = Depends(get_session),
    _=Depends(require_admin),
):
    exists = (
        await session.execute(select(Country.id).where(Country.code == payload.code))
    ).first()
    if exists:
        raise HTTPException(status_code=409, detail="Страна с таким кодом уже есть")
    country = Country(**payload.model_dump())
    session.add(country)
    await session.commit()
    await session.refresh(country)
    await reload_directory(session)
    return country


@router.patch("/{country_id}", response_model=CountryOut)
async def update_country(
    country_id: int,
    payload: CountryUpdate,
    session: AsyncSession = Depends(get_session),
    _=Depends(require_admin),
):
    country = await session.get(Country, country_id)
    if country is None:
        raise HTTPException(status_code=404, detail="Страна не найдена")
    changes = payload.model_dump(exclude_unset=True)
    if changes.get("code") and changes["code"] != country.code:
        taken = (
            await session.execute(select(Country.id).where(Country.code == changes["code"]))
        ).first()
        if taken:
            raise HTTPException(status_code=409, detail="Страна с таким кодом уже есть")
    if "name" in changes and changes["name"]:
        changes["name"] = " ".join(changes["name"].split())
    if "alpha2" in changes:
        changes["alpha2"] = (changes["alpha2"] or "").strip().upper() or None
    for key, value in changes.items():
        setattr(country, key, value)
    await session.commit()
    await session.refresh(country)
    await reload_directory(session)
    return country


@router.delete("/{country_id}")
async def delete_country(
    country_id: int,
    session: AsyncSession = Depends(get_session),
    _=Depends(require_admin),
):
    country = await session.get(Country, country_id)
    if country is None:
        raise HTTPException(status_code=404, detail="Страна не найдена")
    await session.delete(country)
    await session.commit()
    await reload_directory(session)
    return {"id": country_id, "deleted": True}
