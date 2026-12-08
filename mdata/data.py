import asyncio
import logging
from typing import AsyncGenerator, Optional

import ccxt.pro as ccxt
import pandas as pd

from config import Config


logger = logging.getLogger(__name__)


class DataFrameFetcherError(Exception):
    """Raised when market data fetching fails."""
    pass


class DataFrameF:
    """
    Manages OHLCV data for multiple trading pairs and timeframes.

    Only fully CLOSED candles are ever stored (see _drop_forming).

    Structure:

    {
        "BTC/USDT:USDT": {
            "5m": DataFrame,
            "1h": DataFrame,
        },
        "ETH/USDT:USDT": {
            "5m": DataFrame,
            "1h": DataFrame,
        }
    }
    """

    COLUMNS = [
        "timestamp",
        "open",
        "high",
        "low",
        "close",
        "volume",
    ]

    MIN_SYMBOLS = 2
    MAX_SYMBOLS = 3

    MIN_TIMEFRAMES = 1
    MAX_TIMEFRAMES = 3

    DEFAULT_TIMEFRAMES = Config.TIMEFRAME_LIST[:3]

    def __init__(
        self,
        symbols: Optional[list[str]] = None,
        timeframes: Optional[
            dict[str, list[str]]
        ] = None,
        limit: int = 200,
        max_concurrent: int = Config.MAX_CONCURRENT_REQUESTS,
    ) -> None:

        self.limit = limit
        self._semaphore = asyncio.Semaphore(
            max_concurrent
        )
        self.symbols: list[str] = []

        # {
        #   "BTC/USDT:USDT": ["5m", "1h"],
        #   "ETH/USDT:USDT": ["5m", "1h"]
        # }
        self.timeframes: dict[str, list[str]] = {}

        # Actual market data storage
        self.dataframes: dict[str, dict[str, pd.DataFrame]] = {}
        self.exchange = ccxt.krakenfutures({
            "options": {
                "defaultType": "swap",
                "defaultSubType": "linear",
            },
            "enableRateLimit": True,
            "timeout": Config.EXCHANGE_TIMEOUT * 1000,
        })

        self.configure(
            symbols=symbols or Config.SYMBOL_LIST,
            timeframes=timeframes,
        )

        logger.info(
            "Initialized DataFrameFetcher | "
            "symbols=%s | timeframes=%s",
            self.symbols,
            self.timeframes,
        )

    # --------------------------------------------------
    # CONFIGURATION
    # --------------------------------------------------

    def configure(
        self,
        symbols: list[str],
        timeframes: Optional[
            dict[str, list[str]]
        ] = None,
    ) -> None:
        """
        Configure active symbols and timeframes.
        symbols:
            Must contain 2 or 3 pairs.
        timeframes:
            Optional mapping:
            {
                "BTC/USDT:USDT": ["5m", "1h"],
                "ETH/USDT:USDT": ["5m", "15m", "1h"]
            }
        If omitted, every pair gets:
            ["5m", "1h"]
        """
        symbols = list(dict.fromkeys(symbols))
        if not (self.MIN_SYMBOLS <= len(symbols) <= self.MAX_SYMBOLS):
            raise ValueError(
                f"Exactly {self.MIN_SYMBOLS}-"
                f"{self.MAX_SYMBOLS} symbols are required."
            )

        configured_timeframes = {}
        for symbol in symbols:
            symbol_timeframes = (
                timeframes.get(
                    symbol,
                    self.DEFAULT_TIMEFRAMES
                )
                if timeframes
                else self.DEFAULT_TIMEFRAMES
            )

            symbol_timeframes = list(dict.fromkeys(symbol_timeframes))

            if not (
                self.MIN_TIMEFRAMES
                <= len(symbol_timeframes)
                <= self.MAX_TIMEFRAMES
            ):
                raise ValueError(
                    f"{symbol} must have "
                    f"{self.MIN_TIMEFRAMES}-"
                    f"{self.MAX_TIMEFRAMES} timeframes."
                )

            configured_timeframes[symbol] = (
                symbol_timeframes
            )

        self.symbols = symbols
        self.timeframes = configured_timeframes

        # Preserve existing DataFrames where possible
        new_dataframes = {}

        for symbol in self.symbols:
            new_dataframes[symbol] = {}
            for timeframe in self.timeframes[symbol]:
                existing_df = (
                    self.dataframes
                    .get(symbol, {})
                    .get(timeframe)
                )
                new_dataframes[symbol][timeframe] = (
                    existing_df
                    if existing_df is not None
                    else self._empty_dataframe()
                )

        self.dataframes = new_dataframes

    def get_configuration(self) -> dict:
        return {
            "symbols": self.symbols,
            "timeframes": self.timeframes,
            "limit": self.limit,
        }

    # --------------------------------------------------
    # DATAFRAME HELPERS
    # --------------------------------------------------

    @classmethod
    def _empty_dataframe(cls) -> pd.DataFrame:

        return pd.DataFrame(
            columns=cls.COLUMNS
        )

    def _drop_forming(
        self,
        df: pd.DataFrame,
        timeframe: str,
    ) -> pd.DataFrame:
        """
        Keep only fully closed candles (open time + period <= now).

        The exchange always returns the still-forming candle as the last
        row; storing it would give us a frozen partial snapshot.
        """
        if df.empty:
            return df

        period = pd.Timedelta(
            seconds=self.exchange.parse_timeframe(timeframe)
        )
        now = pd.Timestamp.now(tz="UTC")

        return df[
            df["timestamp"] + period <= now
        ].reset_index(drop=True)

    async def close(self) -> None:

        await self.exchange.close()

    # --------------------------------------------------
    # FETCH OHLCV
    # --------------------------------------------------

    async def fetch_ohlcv(
        self,
        symbol: str,
        timeframe: str,
        since: Optional[int] = None,
        limit: Optional[int] = None,
    ) -> pd.DataFrame:
        """
        Fetch candles from the exchange. Returns CLOSED candles only.
        """

        async with self._semaphore:

            last_error: Optional[
                Exception
            ] = None

            fetch_limit = (
                limit
                if limit is not None
                else self.limit
            )

            for attempt in range(
                1,
                Config.EXCHANGE_RETRIES + 1,
            ):

                try:
                    data = (
                        await self.exchange.fetch_ohlcv(
                            symbol,
                            timeframe=timeframe,
                            since=since,
                            limit=fetch_limit,
                        )
                    )

                    if not data:
                        return (
                            self._empty_dataframe()
                        )
                    df = pd.DataFrame(
                        data,
                        columns=self.COLUMNS,
                    )
                    df["timestamp"] = (
                        pd.to_datetime(
                            df["timestamp"],
                            unit="ms",
                            utc=True,
                        )
                    )
                    return self._drop_forming(df, timeframe)
                except ccxt.NetworkError as e:
                    last_error = e
                    logger.warning(
                        "[%s][%s] Network error "
                        "(attempt %s/%s): %s",
                        symbol,
                        timeframe,
                        attempt,
                        Config.EXCHANGE_RETRIES,
                        e,
                    )
                except ccxt.ExchangeError as e:
                    last_error = e
                    logger.error(
                        "[%s][%s] Exchange error: %s",
                        symbol,
                        timeframe,
                        e,
                    )
                    break
                except Exception as e:
                    last_error = e
                    logger.exception(
                        "[%s][%s] Unexpected error: %s",
                        symbol,
                        timeframe,
                        e,
                    )
                if attempt < Config.EXCHANGE_RETRIES:
                    await asyncio.sleep(
                        2 ** attempt
                    )
            raise DataFrameFetcherError(
                f"[{symbol}][{timeframe}] "
                f"Fetch failed: {last_error}"
            )

    # --------------------------------------------------
    # INITIAL LOAD
    # --------------------------------------------------

    async def load_initial_data(
        self,
    ) -> dict[
        str,
        dict[str, pd.DataFrame]
    ]:
        """
        Load the configured number of candles for every
        symbol/timeframe combination.
        """

        tasks = []
        keys = []

        for symbol in self.symbols:

            for timeframe in (
                self.timeframes[symbol]
            ):

                tasks.append(
                    self.fetch_ohlcv(
                        symbol=symbol,
                        timeframe=timeframe,
                        limit=self.limit,
                    )
                )
                keys.append(
                    (
                        symbol,
                        timeframe,
                    )
                )

        results = await asyncio.gather(
            *tasks,
            return_exceptions=True,
        )
        for (
            symbol,
            timeframe,
        ), result in zip(
            keys,
            results,
        ):

            if isinstance(
                result,
                Exception,
            ):

                logger.error(
                    "Initial load failed "
                    "[%s][%s]: %s",
                    symbol,
                    timeframe,
                    result,
                )

                self.dataframes[symbol][
                    timeframe
                ] = self._empty_dataframe()

            else:

                self.dataframes[symbol][
                    timeframe
                ] = result

                logger.info(
                    "Loaded %s candles "
                    "[%s][%s]",
                    len(result),
                    symbol,
                    timeframe,
                )

        return self.dataframes

    # --------------------------------------------------
    # APPEND NEW CANDLES
    # --------------------------------------------------

    async def append_new(
        self,
        symbol: str,
        timeframe: str,
    ) -> pd.DataFrame:
        """
        Fetch new candles and append them to the
        internally stored DataFrame.
        """

        df = (
            self.dataframes
            .get(symbol, {})
            .get(
                timeframe,
                self._empty_dataframe(),
            )
        )

        if df.empty:

            new_df = await self.fetch_ohlcv(
                symbol=symbol,
                timeframe=timeframe,
            )

            self.dataframes[symbol][
                timeframe
            ] = new_df

            return new_df

        last_timestamp = (
            df["timestamp"].iloc[-1]
        )

        since = int(
            last_timestamp.timestamp() * 1000
        )
        try:
            new_df = await self.fetch_ohlcv(
                symbol=symbol,
                timeframe=timeframe,
                since=since,
            )
        except DataFrameFetcherError as e:
            logger.warning(
                "[%s][%s] Update failed: %s",
                symbol,
                timeframe,
                e,
            )
            return df
        if new_df.empty:
            return df
        combined = pd.concat(
            [
                df,
                new_df,
            ],
            ignore_index=True,
        )
        combined = (
            combined
            .drop_duplicates(
                subset=["timestamp"],
                keep="last",
            )
            .sort_values("timestamp")
            .reset_index(drop=True)
        )
        # Keep a bounded history
        max_rows = self.limit * 5
        if len(combined) > max_rows:

            combined = (
                combined
                .tail(max_rows)
                .reset_index(drop=True)
            )

        self.dataframes[symbol][
            timeframe
        ] = combined

        logger.debug(
            "[%s][%s] DataFrame updated | "
            "rows=%s",
            symbol,
            timeframe,
            len(combined),
        )

        return combined

    # --------------------------------------------------
    # UPDATE EVERYTHING
    # --------------------------------------------------

    async def update_all(
        self,
    ) -> dict[
        str,
        dict[str, pd.DataFrame]
    ]:
        """
        Update every configured symbol/timeframe.
        """

        tasks = []
        keys = []

        for symbol in self.symbols:

            for timeframe in (
                self.timeframes[symbol]
            ):

                tasks.append(
                    self.append_new(
                        symbol,
                        timeframe,
                    )
                )

                keys.append(
                    (
                        symbol,
                        timeframe,
                    )
                )

        results = await asyncio.gather(
            *tasks,
            return_exceptions=True,
        )

        for (
            symbol,
            timeframe,
        ), result in zip(
            keys,
            results,
        ):

            if isinstance(
                result,
                Exception,
            ):

                logger.error(
                    "Update failed "
                    "[%s][%s]: %s",
                    symbol,
                    timeframe,
                    result,
                )

                continue

            self.dataframes[symbol][
                timeframe
            ] = result

        return self.dataframes

    # --------------------------------------------------
    # CONTINUOUS CANDLE UPDATE LOOP
    # --------------------------------------------------

    async def run_update_loop(
        self,
        interval: int = 5,
    ) -> None:
        """
        Continuously refresh all DataFrames.
        """

        logger.info(
            "Starting market data update loop"
        )

        while True:
            try:
                await self.update_all()
            except Exception as e:
                logger.exception(
                    "Market update loop error: %s",
                    e,
                )
            await asyncio.sleep(interval)

    # --------------------------------------------------
    # CURRENT PRICE
    # --------------------------------------------------

    async def fetch_prices(
        self,
    ) -> dict[str, float]:
        """
        Fetch the latest price for every configured symbol.
        """

        async def fetch_symbol_price(
            symbol: str,
        ):

            async with self._semaphore:

                ticker = (
                    await self.exchange.fetch_ticker(
                        symbol
                    )
                )

                return (
                    symbol,
                    ticker["last"],
                )

        tasks = [
            fetch_symbol_price(symbol)
            for symbol in self.symbols
        ]

        results = await asyncio.gather(
            *tasks,
            return_exceptions=True,
        )

        prices = {}

        for result in results:

            if isinstance(
                result,
                Exception,
            ):

                logger.error(
                    "Price fetch failed: %s",
                    result,
                )

                continue

            symbol, price = result

            prices[symbol] = price

        return prices

    # --------------------------------------------------
    # PRICE STREAM
    # --------------------------------------------------

    async def stream_prices(self, pair):
        """
        """
        while True:
            ticker = await self.exchange.watch_ticker(pair)

            yield {
            "symbol": ticker["symbol"],
            "price": ticker["last"],
            "timestamp": ticker["timestamp"],
        }

    # --------------------------------------------------
    # ACCESS CURRENT DATA
    # --------------------------------------------------

    def get_dataframes(
        self,
    ) -> dict[
        str,
        dict[str, pd.DataFrame]
    ]:

        return self.dataframes

    def get_dataframe(
        self,
        symbol: str,
        timeframe: str,
    ) -> pd.DataFrame:

        try:

            return self.dataframes[
                symbol
            ][timeframe]

        except KeyError:

            raise ValueError(
                f"No data available for "
                f"{symbol} [{timeframe}]"
            )
