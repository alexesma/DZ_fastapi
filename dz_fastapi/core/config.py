from pydantic import Field, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    app_title: str = "Приложения для работы DragonZap"
    app_description: str = "Проект DragonZap на FastAPI"
    database_url: str = Field(..., validation_alias="DATABASE_URL")
    test_database_url: str = Field(..., validation_alias="TEST_DATABASE_URL")
    asyncpg_dsn: str = Field(..., validation_alias="ASYNCPG_DSN")
    use_test_db: bool = False
    database_echo: bool = False
    jwt_secret: str = Field("change-me", validation_alias="JWT_SECRET")
    jwt_algorithm: str = "HS256"
    jwt_access_token_expire_minutes: int = 60 * 24
    auth_cookie_name: str = "access_token"
    auth_cookie_secure: bool = False
    api_docs_enabled: bool = Field(False, validation_alias="API_DOCS_ENABLED")
    admin_email: str | None = Field(None, validation_alias="ADMIN_EMAIL")
    admin_password: str | None = Field(None, validation_alias="ADMIN_PASSWORD")
    ozon_client_id: str | None = Field(None, max_length=64, validation_alias="OZON_CLIENT_ID")
    ozon_api_key: SecretStr | None = Field(None, validation_alias="OZON_API_KEY")
    ozon_auto_sync: bool = Field(False, validation_alias="OZON_AUTO_SYNC")
    ozon_auto_fbs: bool = Field(False, validation_alias="OZON_AUTO_FBS")
    ozon_fbs_customer_id: int = Field(0, ge=0, validation_alias="OZON_FBS_CUSTOMER_ID")
    ozon_fbs_warehouse_id: int = Field(0, ge=0, validation_alias="OZON_FBS_WAREHOUSE_ID")
    ozon_remote_warehouse_id: int = Field(0, ge=0, validation_alias="OZON_REMOTE_WAREHOUSE_ID")
    ozon_auto_stock_offers: str = Field("", validation_alias="OZON_AUTO_STOCK_OFFERS")
    ozon_stock_buffer: int = Field(0, ge=0, validation_alias="OZON_STOCK_BUFFER")
    ozon_auto_finance: bool = Field(False, validation_alias="OZON_AUTO_FINANCE")
    ozon_carriage_method_id: int = Field(0, ge=0, validation_alias="OZON_CARRIAGE_METHOD_ID")
    ozon_carriage_time: str = Field(
        "",
        pattern=r"^(?:|(?:[01][0-9]|2[0-3]):[0-5][0-9])$",
        validation_alias="OZON_CARRIAGE_TIME",
    )
    ozon_allow_warehouse_writes: bool = Field(
        False, validation_alias="OZON_ALLOW_WAREHOUSE_WRITES"
    )
    ozon_allow_fbo_writes: bool = Field(False, validation_alias="OZON_ALLOW_FBO_WRITES")
    # Пока остатки из прайса старой базы: недостающее в ячейках приходуется само
    ozon_receipt_from_pricelist: bool = Field(
        True, validation_alias="OZON_RECEIPT_FROM_PRICELIST"
    )
    ozon_allow_fbs_assembly: bool = Field(False, validation_alias="OZON_ALLOW_FBS_ASSEMBLY")
    ozon_allow_stock_writes: bool = Field(False, validation_alias="OZON_ALLOW_STOCK_WRITES")
    ozon_allow_product_writes: bool = Field(False, validation_alias="OZON_ALLOW_PRODUCT_WRITES")
    diadoc_client_id: str | None = Field(None, validation_alias="DIADOC_CLIENT_ID")
    diadoc_client_secret: str | None = Field(None, validation_alias="DIADOC_CLIENT_SECRET")
    diadoc_oauth_redirect_uri: str | None = Field(
        None, validation_alias="DIADOC_OAUTH_REDIRECT_URI"
    )
    diadoc_api_base_url: str = Field(
        "https://diadoc-api.kontur.ru",
        validation_alias="DIADOC_API_BASE_URL",
    )
    diadoc_oidc_base_url: str = Field(
        "https://identity.kontur.ru",
        validation_alias="DIADOC_OIDC_BASE_URL",
    )
    diadoc_default_environment: str = Field(
        "staging", validation_alias="DIADOC_DEFAULT_ENVIRONMENT"
    )

    model_config = SettingsConfigDict(
        extra="allow",
        env_file=".env",
        env_file_encoding="utf-8",
    )

    def get_database_url(self, test: bool = False) -> str:
        return self.test_database_url if test else self.database_url

    def get_asyncpg_dsn(self) -> str:
        return self.asyncpg_dsn


settings = Settings()
