import ccxt.pro as ccxt
from collections.abc import AsyncGenerator


async def stream_prices(
    self,
) -> AsyncGenerator[
    dict[str, float],
    None,
]:
    """
    True WebSocket price stream from the exchange.

    Continuously receives ticker updates and yields:

    {
        "BTC/USDT:USDT": 65000.0,
        "ETH/USDT:USDT": 3500.0,
    }
    """

    async def watch_symbol(symbol: str):

        while True:

            try:

                ticker = await self.exchange.watch_ticker(
                    symbol
                )

                price = (
                    ticker.get("last")
                    or ticker.get("close")
                )

                if price is not None:

                    await self._price_queue.put(
                        {
                            "symbol": symbol,
                            "price": price,
                            "timestamp": ticker.get(
                                "timestamp"
                            ),
                        }
                    )

            except Exception as e:

                logger.exception(
                    "[%s] WebSocket stream error: %s",
                    symbol,
                    e,
                )

                await asyncio.sleep(2)

    # Create a queue for incoming price updates
    self._price_queue = asyncio.Queue()

    # One WebSocket watcher per symbol
    tasks = [
        asyncio.create_task(
            watch_symbol(symbol)
        )
        for symbol in self.symbols
    ]

    try:

        while True:

            update = await self._price_queue.get()

            yield update

    finally:

        for task in tasks:

            task.cancel()

        await asyncio.gather(
            *tasks,
            return_exceptions=True,
        )

if __name__ == "__main__":
    import asyncio

    from data.data import DataFrameF

    async def main():

        fetcher = DataFrameF(
            symbols=[
                "BTC/USDT:USDT",
                "ETH/USDT:USDT",
                "XMR/USDT:USDT",
                "DOGE/USDT:USDT",
            ],
            timeframes=[
                "1m",
                "5m",
                "1h",
            ],
        )

        try:

            async for update in fetcher.stream_prices():

                print(update)

        finally:

            await fetcher.close()

    asyncio.run(main())