import asyncio
import ccxt.pro as ccxt  # Note the .pro import


async def watch_ticker():
  exchange = ccxt.bybit()
  while True:
    try:
      ticker = await exchange.watch_ticker('DOGE/USDT:USDT')
      print(ticker['symbol'], ticker['last'])
    except Exception as e:
      print(e)
      break
  await exchange.close()


asyncio.run(watch_ticker())

"""
# Python
async def watch_ohlcv(symbol: str):
    exchange = ccxt.binance()
    if not exchange.has['watchOHLCV']:
        while True:
            try:
                trades = await exchange.watch_trades(symbol)
                ohlcvc = exchange.build_ohlcvc(trades, '1m')
                print(ohlcvc)
            except Exception as e:
                print(e)
                # stop the loop on exception or leave it commented to retry
                # raise e
if __name__ == "__main__":
    asyncio.run(watch_ohlcv('DOGE/USDT:USDT'))
"""