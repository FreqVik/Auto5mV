import json
from typing import Any

import pandas as pd
from redis.asyncio import Redis
from redis.exceptions import RedisError
from strategy.indicators import Indicators


class Strat1:
    TIMEFRAME = "5m"
    SIGNAL_CHANNEL = "auto"

    def __init__(self, df: pd.DataFrame, adx_min: float = 25.0):
        self.adx_min = adx_min
        self.data = Indicators(df).add_indicators()
        self.data["signal"] = 0

    def long(self) -> pd.DataFrame:
        """Long: Supertrend up, volume above MA, and HVI in range."""
        d = self.data
        d.loc[
	    (d["close"] > d["open"])
            & (d["SUPERT_DIR"] == 1)
            & (d["VOL_MA"] < d["volume"])
            & (d["volume"] <= 3 * d["VOL_MA"]),
            #& (d["HVI"] > 99.9)
            #& (d["HVI"] < 400),
            "signal",
        ] = 1
        return d

    def short(self) -> pd.DataFrame:
        """Short: mirror of the long conditions."""
        d = self.data
        d.loc[
	    (d["close"] < d["open"])
            & (d["SUPERT_DIR"] == -1)
            & (d["VOL_MA"] < d["volume"])
            & (d["volume"] <= 3 * d["VOL_MA"]),
            #& (d["HVI"] > 99.9)
	        #& (d["HVI"] < 400),
            #& (d["VOL_MA"] < d["volume"]),
            "signal",
        ] = -1
        return d

    def generate(self) -> pd.DataFrame:
        self.long()
        self.short()
        self.data["position"] = self.data["signal"].shift(1).fillna(0)
        return self.data

    async def publish_latest_signal(
        self,
        redis_client: Redis,
        pair: str,
        timeframe: str,
    ) -> bool:
        """Publish the latest closed-candle signal once."""
        if timeframe != self.TIMEFRAME:
            return False

        generated = self.generate()
        if generated.empty:
            return False

        row = generated.iloc[-1]
        signal = int(row["signal"])
        if signal == 0:
            return False

        direction = "long" if signal == 1 else "short"
        timestamp = row.get("timestamp", generated.index[-1])
        timestamp_value = (
            timestamp.isoformat()
            if hasattr(timestamp, "isoformat")
            else str(timestamp)
        )
        signal_id = f"{pair}:{self.TIMEFRAME}:{timestamp_value}:{direction}"
        indicator_names = (
            "ADX",
            "SUPERT",
            "SUPERT_DIR",
            "EMA100",
            "HVI",
            "VOL_MA",
        )
        indicator_values: dict[str, Any] = {
            name: row[name].item() if hasattr(row[name], "item") else row[name]
            for name in indicator_names
            if name in row.index and pd.notna(row[name])
        }
        payload = {
            "signal_id": signal_id,
            "pair": pair,
            "direction": direction,
            "entry_price": float(row["close"]),
            "indicator_values": indicator_values,
        }

        dedupe_key = f"auto_signals:published:{signal_id}"
        published = await redis_client.set(
            dedupe_key,
            "1",
            nx=True,
            ex=86400 * 7,
        )
        if not published:
            return False

        try:
            await redis_client.publish(self.SIGNAL_CHANNEL, json.dumps(payload))
        except RedisError:
            await redis_client.delete(dedupe_key)
            raise
        return True
