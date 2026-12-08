import pandas as pd
import pandas_ta as pta
from mdata.data import DataFrameF


class Indicators:
    def __init__(self, df: DataFrameF | pd.DataFrame):
        self.df = df.copy()

    def _require(self, result, name: str) -> pd.DataFrame:
        if result is None:  # pandas_ta returns None when history is too short
            raise ValueError(f"Not enough data to compute {name}")
        return result

    def add_adx(self, length: int = 14) -> pd.DataFrame:
        out = self._require(
            pta.adx(self.df["high"], self.df["low"], self.df["close"], length=length),
            "ADX",
        )
        self.df["ADX"] = out[f"ADX_{length}"]
        return self.df

    def supertrend(self, period: int = 14, multiplier: float = 2.5) -> pd.DataFrame:
        out = self._require(
            pta.supertrend(
                self.df["high"], self.df["low"], self.df["close"],
                length=period, multiplier=multiplier,
            ),
            "Supertrend",
        )
        self.df["SUPERT"] = out[f"SUPERT_{period}_{multiplier}"]
        self.df["SUPERT_DIR"] = out[f"SUPERTd_{period}_{multiplier}"]  # 1 up, -1 down
        return self.df

    def ema100(self) -> pd.DataFrame:
        self.df["EMA100"] = self._require(
            pta.ema(self.df["close"], length=100), "EMA100"
        )
        return self.df

    def hvi(self, period: int = 10) -> pd.DataFrame:
        """Volume as a % of the highest volume of the PREVIOUS `period` bars.
        Below 100: not a new high. Above 100: a new high, and by how much
        (e.g. 140 means 40% more volume than any of the last 10 bars)."""
        prev_high = self.df["volume"].rolling(window=period).max().shift(1)
        self.df["HVI"] = self.df["volume"] / prev_high * 100
        return self.df

    def volume_ma(self, period: int = 20) -> pd.DataFrame:
        """Simple moving average of volume (includes the current bar,
        like TradingView's volume MA)."""
        self.df["VOL_MA"] = self.df["volume"].rolling(window=period).mean()
        return self.df

    def add_indicators(self) -> pd.DataFrame:
        self.add_adx()
        self.supertrend()
        self.ema100()
        self.hvi()
        self.volume_ma()
        return self.df