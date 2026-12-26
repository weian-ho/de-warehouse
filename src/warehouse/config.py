"""Load settings from .env (secrets) and config.yaml (everything else).

Precedence, highest first:
    1. real environment variables   (CI, or `export POSTGRES_PORT=...`)
    2. .env file                    (your local secrets, never committed)
    3. config.yaml                  (non-secret defaults, committed)
    4. defaults written below

Both files are found from the repo root, not the current directory (T073): Airflow
runs tasks in temporary directories, and `uv run warehouse` from a subfolder works too.
"""

from pathlib import Path

from pydantic import BaseModel, SecretStr
from pydantic_settings import (
    BaseSettings,
    PydanticBaseSettingsSource,
    SettingsConfigDict,
    YamlConfigSettingsSource,
)

# repo root = two levels above src/warehouse/config.py (same rule as gold.BUILD_DIR)
REPO_ROOT = Path(__file__).resolve().parents[2]


##we got the http settings in the config.yaml
class HttpSettings(BaseModel):
    connect_timeout_s: float = 3.05
    read_timeout_s: float = 10.0
    max_attempts: int = 5
    retry_base_s: float = 1.0  # T028:first backoff ceiling; doubles each failed attempt
    retry_cap_s: float = 30.0  # T028:backoff ceiling never grows past this


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=REPO_ROOT / ".env",
        env_file_encoding="utf-8",
        yaml_file=REPO_ROOT / "config.yaml",
        extra="ignore",  # .env also holds PGADMIN_* for docker-compose; ignore them(email,password)
    )

    # --- from .env (the same variables docker-compose already uses) ---
    postgres_user: str
    postgres_password: SecretStr
    postgres_db: str
    postgres_host: str = "localhost"
    postgres_port: int = 5432

    # --- from config.yaml ---
    symbols: list[str] = ["BTCUSDT"]
    base_url: str = "https://data-api.binance.vision"
    bulk_base_url: str = "https://data.binance.vision"  # daily zips (T073 ensure_staging)
    page_limit: int = 1000
    log_level: str = "INFO"
    http: HttpSettings = HttpSettings()

    @property
    def dsn(self) -> SecretStr:
        """Postgres connection string, kept masked until .get_secret_value()."""
        return SecretStr(
            f"postgresql://{self.postgres_user}:"
            f"{self.postgres_password.get_secret_value()}"
            f"@{self.postgres_host}:{self.postgres_port}/{self.postgres_db}"
        )

    @classmethod  ##Tell Pydantic which configuration sources to use, and in which priority order.
    def settings_customise_sources(
        cls,
        settings_cls: type[BaseSettings],
        init_settings: PydanticBaseSettingsSource,
        env_settings: PydanticBaseSettingsSource,
        dotenv_settings: PydanticBaseSettingsSource,
        file_secret_settings: PydanticBaseSettingsSource,
    ) -> tuple[PydanticBaseSettingsSource, ...]:
        # Order = priority. Earlier sources win.
        return (
            init_settings,
            env_settings,
            dotenv_settings,
            YamlConfigSettingsSource(settings_cls),
        )


class AlertSettings(BaseSettings):
    """T079: where alerts go. Separate from Settings on purpose: an alert must still go out when the
    database settings are what's broken, and from the DAG processor, which has no database settings."""

    model_config = SettingsConfigDict(env_file=REPO_ROOT / ".env", env_file_encoding="utf-8", extra="ignore")

    alert_webhook_url: SecretStr | None = None  # a secret: whoever has the URL can post to the channel


def get_settings() -> Settings:
    return Settings()
