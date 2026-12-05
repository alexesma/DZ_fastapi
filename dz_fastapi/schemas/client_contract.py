from datetime import date, datetime
from decimal import Decimal
from typing import Literal, Optional

from pydantic import BaseModel, ConfigDict, Field, field_validator

ContractRole = Literal["supplier", "customer"]


class ClientContractBase(BaseModel):
    number: str = Field(min_length=1, max_length=100)
    contract_date: Optional[date] = None
    name: Optional[str] = Field(default=None, max_length=255)
    vat_rate: Optional[Decimal] = Field(default=None, ge=0, le=100)
    prices_include_vat: bool = True
    currency: str = Field(default="RUB", max_length=8)
    valid_until: Optional[date] = None
    is_main: bool = False
    is_active: bool = True
    one_c_guid: Optional[str] = Field(default=None, max_length=36)
    comment: Optional[str] = None

    @field_validator("number", mode="before")
    @classmethod
    def _strip_number(cls, value):
        return str(value).strip() if value is not None else value

    @field_validator("one_c_guid", mode="before")
    @classmethod
    def _empty_guid(cls, value):
        return (str(value).strip() or None) if value is not None else None


class ClientContractCreate(ClientContractBase):
    client_id: int
    role: Optional[ContractRole] = None


class ClientContractUpdate(BaseModel):
    number: Optional[str] = Field(default=None, min_length=1, max_length=100)
    contract_date: Optional[date] = None
    name: Optional[str] = Field(default=None, max_length=255)
    vat_rate: Optional[Decimal] = Field(default=None, ge=0, le=100)
    prices_include_vat: Optional[bool] = None
    currency: Optional[str] = Field(default=None, max_length=8)
    valid_until: Optional[date] = None
    is_main: Optional[bool] = None
    is_active: Optional[bool] = None
    one_c_guid: Optional[str] = Field(default=None, max_length=36)
    comment: Optional[str] = None


class ClientContractResponse(ClientContractBase):
    id: int
    client_id: int
    role: str
    label: str
    created_at: Optional[datetime] = None

    model_config = ConfigDict(from_attributes=True)
