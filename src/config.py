from functools import lru_cache
from typing import Literal

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Runtime configuration loaded from environment variables or .env."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    # Database settings
    postgres_host: str = "localhost"
    postgres_port: int = 5432
    postgres_db: str = "finance_db"
    postgres_user: str = "finance"
    postgres_password: str = "finance_pass"

    # Scheduling and timezone
    app_timezone: str = "America/Sao_Paulo"
    pipeline_cron: str = "0 18 * * 1-5"

    # Providers
    data_provider: Literal["api", "mock"] = "api"
    awesome_api_base_url: str = "https://economia.awesomeapi.com.br"
    bcb_api_base_url: str = "https://api.bcb.gov.br"
    api_timeout_seconds: float = 15.0
    mock_dir: str = "/app/data/mock"

    # Scope
    fx_pairs: str = "USD-BRL,EUR-BRL,GBP-BRL"
    timeframe: str = "1d"
    lookback_candles: int = 60
    bcb_lookback_days: int = 90
    bcb_series: str = "1:PTAX_USD_SELL,432:SELIC_TARGET"

    # Alert thresholds
    alert_pct_change_threshold: float = 1.0
    alert_rsi_overbought: float = 65.0
    alert_rsi_oversold: float = 35.0
    alert_webhook_url: str = ""

    # Resilience demo flag
    simulate_failure: bool = False

    @property
    def postgres_dsn(self) -> str:
        return (
            f"host={self.postgres_host} port={self.postgres_port} "
            f"dbname={self.postgres_db} user={self.postgres_user} "
            f"password={self.postgres_password}"
        )

    @property
    def fx_pairs_list(self) -> list[str]:
        return [item.strip().upper() for item in self.fx_pairs.split(",") if item.strip()]

    @property
    def bcb_series_list(self) -> list[tuple[int, str]]:
        parsed: list[tuple[int, str]] = []
        for entry in self.bcb_series.split(","):
            entry = entry.strip()
            if not entry:
                continue
            code_str, name = entry.split(":", maxsplit=1)
            parsed.append((int(code_str.strip()), name.strip()))
        return parsed


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    return Settings()