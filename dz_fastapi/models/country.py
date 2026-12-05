from sqlalchemy import Boolean, Column, String

from dz_fastapi.core.db import Base


class Country(Base):
    """Справочник стран по ОКСМ: цифровой код → название."""

    code = Column(String(3), nullable=False, unique=True, index=True)
    alpha2 = Column(String(2), nullable=True)
    name = Column(String(255), nullable=False)
    is_active = Column(Boolean, nullable=False, default=True, server_default="true")
