"""Short-lived single-use grants and independent browser sessions for the UNF web client."""

from sqlalchemy import Column, DateTime, ForeignKey, Integer, String

from dz_fastapi.core.db import Base


class OneCWorkspaceSession(Base):
    __tablename__ = "one_c_workspace_session"

    user_id = Column(Integer, ForeignKey("app_user.id", ondelete="CASCADE"), nullable=False)
    login_hash = Column(String(64), nullable=False, index=True)
    ticket_hash = Column(String(64), nullable=False, unique=True)
    ticket_expires_at = Column(DateTime(timezone=True), nullable=False)
    consumed_at = Column(DateTime(timezone=True), nullable=True)
    session_hash = Column(String(64), nullable=True, unique=True)
    expires_at = Column(DateTime(timezone=True), nullable=False, index=True)
    target = Column(String(512), nullable=False)
