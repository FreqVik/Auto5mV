import os
from dotenv import load_dotenv

load_dotenv()


class Config:
    """Application configuration."""

    # Service
    SERVICE_NAME: str = os.getenv(
        "SERVICE_NAME",
        "AutoTrader3",
    )

    # API
    HOST: str = os.getenv(
        "HOST",
        "0.0.0.0",
    )

    PORT: int = int(
        os.getenv(
            "PORT",
            "8000",
        )
    )

    # Market Data
    SYMBOL_LIST: list[str] = [
        symbol.strip()
        for symbol in os.getenv(
            "SYMBOL_LIST",
            "BTC/USDT:USDT,ETH/USDT:USDT",
        ).split(",")
        if symbol.strip()
    ]

    TIMEFRAME_LIST: list[str] = [
        timeframe.strip()
        for timeframe in os.getenv(
            "TIMEFRAME_LIST",
            #"5m",
        ).split(",")
        if timeframe.strip()
    ]

    REDIS_URL: str = os.getenv(
        "REDIS_URL",
        "redis://localhost:6379/0",
    )

    SIGNAL_CHANNEL: str = "auto_signals"
    PORTFOLIO_API_URL: str = os.getenv(
        "PORTFOLIO_API_URL",
        "http://127.0.0.1:8000",
    ).rstrip("/")

    LOOKBACK_PERIOD: int = int(
        os.getenv(
            "LOOKBACK_PERIOD",
            "2000",
        )
    )

    MAX_CONCURRENT_REQUESTS: int = int(
        os.getenv(
            "MAX_CONCURRENT_REQUESTS",
            "5",
        )
    )

    # Exchange
    EXCHANGE_TIMEOUT: int = int(
        os.getenv(
            "EXCHANGE_TIMEOUT",
            "30",
        )
    )

    EXCHANGE_RETRIES: int = int(
        os.getenv(
            "EXCHANGE_RETRIES",
            "3",
        )
    )
