"""
Shared, process-wide state for the market data API.

Kept in its own module (rather than main.py) so both main.py (lifespan)
and router.py (request handlers) can import the same fetcher instance
without a circular import.
"""

import asyncio
import logging
from datetime import datetime, timedelta, timezone

from fastapi import HTTPException
from redis.asyncio import Redis

from config import Config
from mdata.data import DataFrameF
from strategy.strat import Strat1
#from trading.signal_listener import SignalListener

logger = logging.getLogger(__name__)

# How often the loop wakes up to *check* whether anything is due.
# This is purely a polling cadence, not a scheduling source of truth —
# actual due-ness is computed from wall-clock boundaries in is_due().
UPDATE_INTERVAL_SECONDS = 5

# Grace period after a candle's expected close time before we bother
# fetching it, since exchanges take a moment to finalize/publish it.
FETCH_BUFFER_SECONDS = 5

# Delay between consecutive fetches within a single update pass, so
# pairs sharing a timeframe boundary don't all hit the exchange in the
# same instant.
STAGGER_SECONDS = 0.5

_TIMEFRAME_UNIT_SECONDS = {
    "s": 1,
    "m": 60,
    "h": 3600,
    "d": 86400,
    "w": 604800,
}


def timeframe_seconds(timeframe: str) -> int:
    """
    Parse ccxt-style timeframe strings ("1m", "5m", "1h", "4h", "1d", ...)
    into seconds. Falls back to treating the whole loop interval as "due"
    every tick if the format is unrecognized, so a bad string degrades to
    the old (safe but chatty) behavior rather than crashing the loop.
    """
    try:
        unit = timeframe[-1]
        value = int(timeframe[:-1])
        return value * _TIMEFRAME_UNIT_SECONDS[unit]
    except (ValueError, KeyError, IndexError):
        logger.warning("Unrecognized timeframe format %r; treating as always-due", timeframe)
        return 0


fetcher: DataFrameF | None = None
last_updated: dict[tuple[str, str], datetime] = {}
update_loop_task: asyncio.Task | None = None
redis_client: Redis | None = None
#signal_listener: SignalListener | None = None
signal_listener_task: asyncio.Task | None = None
# subscription_id -> {"symbol", "channel", "timeframe"}
subscriptions: dict[str, dict] = {}


def get_fetcher() -> DataFrameF:
    if fetcher is None:
        raise HTTPException(status_code=503, detail="Service not ready")
    return fetcher


def validate_symbol_timeframe(symbol: str, timeframe: str) -> None:
    f = get_fetcher()
    if symbol not in f.symbols:
        raise HTTPException(status_code=404, detail=f"Unknown symbol: {symbol}")
    if timeframe not in f.timeframes[symbol]:
        raise HTTPException(
            status_code=404,
            detail=f"Unknown timeframe {timeframe} for {symbol}",
        )


def staleness_threshold_seconds(timeframe: str) -> int:
    """
    How long a pair's last successful update can lag behind before it's
    fairly called stale — scaled to that pair's own timeframe rather
    than one flat number for every pair. A 5m pair is only stale if it
    hasn't updated in ~5m+slack; a 1h pair needs ~1h+slack. Without this,
    a single global threshold (e.g. 30s) would mark every non-1m pair as
    permanently "stale" even when it's updating exactly on schedule.
    """
    period = timeframe_seconds(timeframe)
    if period <= 0:
        return UPDATE_INTERVAL_SECONDS * 6
    return period + FETCH_BUFFER_SECONDS + UPDATE_INTERVAL_SECONDS


def is_update_loop_alive() -> bool:
    return update_loop_task is not None and not update_loop_task.done()


def _floor_to_boundary(now: datetime, period_seconds: int) -> datetime:
    """
    Floor `now` down to the most recent timeframe boundary on the real
    UTC clock — e.g. for a 1h period, 2:47:xx always floors to 2:00:00;
    for 5m, 2:47:xx floors to 2:45:00. Pure epoch math: doesn't depend on
    when the service started, what data is loaded, or any prior fetch.
    That floored boundary is also the close time of the last fully
    completed candle.
    """
    epoch = now.timestamp()
    floored = (int(epoch) // period_seconds) * period_seconds
    return datetime.fromtimestamp(floored, tz=timezone.utc)


def is_due(symbol: str, timeframe: str) -> bool:
    """
    Whether the most recently closed real-world candle for this pair is
    still missing from our stored data. The boundary is computed purely
    from wall-clock time (see _floor_to_boundary) — not from service
    start time, not from when we last checked, not from any prior fetch.
    A 1h pair becomes due at exactly HH:00:00 UTC (plus a small buffer
    for the exchange to publish it), every hour, forever, regardless of
    when the process happened to boot.

    Only closed candles are stored, so the newest stored candle should
    open exactly one period before the boundary.
    """
    period = timeframe_seconds(timeframe)
    if period <= 0:
        return True

    now = datetime.now(timezone.utc)
    boundary = _floor_to_boundary(now, period)

    # The candle for this boundary may not be published yet if we're
    # right on top of it — give the exchange a moment.
    if now < boundary + timedelta(seconds=FETCH_BUFFER_SECONDS):
        return False

    f = get_fetcher()
    df = f.dataframes[symbol][timeframe]
    if df.empty:
        return True

    last_candle_ts = df["timestamp"].iloc[-1].to_pydatetime()
    # The newest closed candle opens one period before the boundary.
    latest_closed_open = boundary - timedelta(seconds=period)
    return last_candle_ts < latest_closed_open


async def tracked_update_loop(interval: int = UPDATE_INTERVAL_SECONDS) -> None:
    """
    Same job as DataFrameF.run_update_loop, but also stamps last_updated
    per symbol/timeframe so /status can report staleness.

    Wakes up every `interval` seconds and, for each pair, checks whether
    a new candle should exist yet based on the real timeframe boundary
    (see is_due). A 1h pair only gets fetched once an hour, right after
    it actually closes — not once an hour after the service happened to
    start.

    When multiple pairs share a timeframe, they all become due on the
    exact same wall-clock second (e.g. every 5m pair at :00, :05, :10...).
    Firing those back-to-back with no delay can still clump into a burst
    tight enough to trip the exchange's rate limit even though the
    overall request rate is low. STAGGER_SECONDS spaces out fetches that
    land on the same tick so they hit the exchange as a trickle instead
    of a burst.
    """
    assert fetcher is not None
    while True:
        for symbol in fetcher.symbols:
            for timeframe in fetcher.timeframes[symbol]:
                if not is_due(symbol, timeframe):
                    continue

                try:
                    await fetcher.append_new(symbol, timeframe)
                    if redis_client is not None:
                        strategy = Strat1(fetcher.get_dataframe(symbol, timeframe))
                        await strategy.publish_latest_signal(
                            redis_client,
                            pair=symbol,
                            timeframe=timeframe,
                        )
                    last_updated[(symbol, timeframe)] = datetime.now(timezone.utc)
                except Exception as e:
                    logger.error("Update failed [%s][%s]: %s", symbol, timeframe, e)

                # Only pause after an actual fetch, not after a skip —
                # no point slowing down the due-check pass itself.
                await asyncio.sleep(STAGGER_SECONDS)

        await asyncio.sleep(interval)


class InitialLoadError(RuntimeError):
    """
    Raised when startup fails to load initial market data for one or
    more configured symbol/timeframe pairs. Left uncaught, this aborts
    the FastAPI lifespan before the app starts serving requests, which
    is what actually "kills everything" rather than limping along with
    partial/empty data.
    """


async def startup() -> None:
    global fetcher, update_loop_task, redis_client, signal_listener, signal_listener_task

    fetcher = DataFrameF()
    dataframes = await fetcher.load_initial_data()
    redis_client = Redis.from_url(Config.REDIS_URL, decode_responses=True)
    #signal_listener = SignalListener(redis_client)

    # load_initial_data() swallows per-pair fetch errors internally and
    # just leaves that pair's DataFrame empty rather than raising — so
    # emptiness here is our signal that the initial load actually failed
    # for that pair (as opposed to the exchange legitimately having no
    # candles yet, which shouldn't happen for the pairs you configure).
    failed = [
        (symbol, timeframe)
        for symbol, tf_map in dataframes.items()
        for timeframe, df in tf_map.items()
        if df.empty
    ]

    if failed:
        pairs = ", ".join(f"{s}[{t}]" for s, t in failed)
        logger.error("Initial data load failed for: %s — aborting startup", pairs)
        await fetcher.close()
        raise InitialLoadError(f"Initial data load failed for: {pairs}")

    now = datetime.now(timezone.utc)
    for symbol in fetcher.symbols:
        for timeframe in fetcher.timeframes[symbol]:
            last_updated[(symbol, timeframe)] = now

    update_loop_task = asyncio.create_task(tracked_update_loop())
    #signal_listener_task = asyncio.create_task(signal_listener.run())
    logger.info("Startup complete: initial data loaded, update loop running")


async def shutdown() -> None:
    if signal_listener is not None:
        await signal_listener.stop()
    if signal_listener_task is not None:
        signal_listener_task.cancel()
    if update_loop_task is not None:
        update_loop_task.cancel()
    if fetcher is not None:
        await fetcher.close()
    if redis_client is not None:
        await redis_client.aclose()
        redis_client = None
    logger.info("Shutdown complete")