import os
from dataclasses import dataclass

try:  # pick up your .env if python-dotenv is installed
    from dotenv import load_dotenv

    load_dotenv()
except ImportError:
    pass


def _csv(name: str) -> list[str]:
    return [x.strip() for x in os.getenv(name, "").split(",") if x.strip()]


@dataclass(frozen=True)
class BotConfig:
    token: str
    allowed_ids: frozenset[int]          # users who may control the bot AND receive notifications
    api_base_url: str = "http://localhost:5000"
    redis_url: str = "redis://localhost:6379/0"
    trades_channel: str = "trades"
    muted_events: frozenset[str] = frozenset()

    @classmethod
    def from_env(cls) -> "BotConfig":
        token = os.getenv("TELEGRAM_BOT_TOKEN")
        if not token:
            raise RuntimeError("TELEGRAM_BOT_TOKEN is not set (create a bot with @BotFather)")
        return cls(
            token=token,
            allowed_ids=frozenset(int(x) for x in _csv("TELEGRAM_ALLOWED_IDS")),
            api_base_url=os.getenv(
                "API_BASE_URL",
                f"http://127.0.0.1:{os.getenv('PORT', '5000')}",
            ).rstrip("/"),
            redis_url=os.getenv("REDIS_URL", cls.redis_url),
            trades_channel=os.getenv("TRADES_CHANNEL", cls.trades_channel),
            muted_events=frozenset(_csv("TELEGRAM_MUTED_EVENTS")),
        )
