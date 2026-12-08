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

        # Initial historical data
        market_data = await fetcher.fetch_all()

        btc_1m = market_data[
            "BTC/USDT:USDT"
        ]["1m"]

        btc_5m = market_data[
            "BTC/USDT:USDT"
        ]["5m"]
        doge_5m = market_data["DOGE/USDT:USDT"]["5m"]

        eth_5m = market_data["ETH/USDT:USDT"]["5m"]
        xmr_1h = market_data["XMR/USDT:USDT"]["1h"]
        xmr_5m = market_data["XMR/USDT:USDT"]["5m"]
        doge_5m = market_data["DOGE/USDT:USDT"]["5m"]
        #print(btc_1m.tail())
        #print(eth_5m.tail())
        print(xmr_1h.tail())
        print(xmr_5m.tail())
        print(doge_5m.tail())


        # Update all symbol/timeframe combinations
        market_data = await fetcher.append_all(
            market_data
        )

    finally:

        await fetcher.close()
    


if __name__ == "__main__":
    asyncio.run(main())