"""Thin async client for your FastAPI app (portfolio + trades endpoints)."""

import httpx


class ApiError(Exception):
    def __init__(self, status: int, detail: str):
        super().__init__(detail)
        self.status = status


class Api:
    def __init__(self, base_url: str, portfolio_id: str | None = None):
        self._client = httpx.AsyncClient(base_url=base_url, timeout=20)
        self._portfolio_id = portfolio_id

    @property
    def selected_portfolio_id(self) -> str | None:
        return self._portfolio_id

    def select_portfolio(self, portfolio_id: str) -> None:
        self._portfolio_id = portfolio_id

    def clear_selection(self) -> None:
        self._portfolio_id = None

    async def aclose(self) -> None:
        await self._client.aclose()

    async def _request(self, method: str, path: str, **kw):
        try:
            r = await self._client.request(method, path, **kw)
        except httpx.HTTPError as e:
            raise ApiError(0, f"API unreachable ({e.__class__.__name__})")
        if r.status_code >= 400:
            try:
                detail = r.json().get("detail", r.text)
            except Exception:
                detail = r.text
            raise ApiError(r.status_code, str(detail))
        return r.json() if r.content else None

    # ---- portfolio -------------------------------------------------
    async def portfolio_id(self) -> str:
        """Return the selected portfolio or report that selection is required."""
        if self._portfolio_id is None:
            raise ApiError(409, "Select a portfolio from /start before using the bot")
        return self._portfolio_id

    async def portfolios(self) -> list[dict]:
        items = []
        skip = 0
        page_size = 500
        while True:
            page = await self._request(
                "GET",
                "/portfolios",
                params={"skip": skip, "limit": page_size},
            )
            items.extend(page)
            if len(page) < page_size:
                return items
            skip += page_size

    async def start_engine(self, portfolio_id: str) -> dict:
        return await self._request(
            "POST",
            "/trades/engine/start",
            json={"portfolio_id": portfolio_id},
        )

    async def portfolio(self) -> dict:
        return await self._request("GET", f"/portfolios/{await self.portfolio_id()}")

    async def reset_wallet(self) -> dict:
        return await self._request("POST", f"/portfolios/{await self.portfolio_id()}/reset")

    async def set_balance(self, amount: str) -> dict:
        return await self._request(
            "PATCH",
            f"/portfolios/{await self.portfolio_id()}/balance",
            json={"wallet_balance": amount},
        )

    # ---- trades ----------------------------------------------------
    async def open_trades(self) -> list[dict]:
        return await self._request("GET", "/trades/open")

    async def trade(self, trade_id: str) -> dict:
        return await self._request("GET", f"/trades/{trade_id}")

    async def recent(self, limit: int = 10) -> list[dict]:
        return await self._request("GET", "/trades", params={"status": "closed", "limit": limit})

    async def stats(self) -> dict:
        return await self._request("GET", "/trades/stats")

    async def close_trade(self, trade_id: str) -> dict:
        return await self._request("POST", f"/trades/{trade_id}/close")

    async def close_all(self) -> dict:
        return await self._request("POST", "/trades/close-all")

    async def clear_trades(self) -> dict:
        return await self._request("DELETE", "/trades", params={"confirm": "true"})