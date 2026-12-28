"""
Валюта ответов Steam.

Новый маркет показывает анонимному запросу цены в валюте страны, откуда пришёл
запрос, и сменить её параметром нельзя (проверено 2026-12-28). Сервер бота в
Европе — ему приходят евро, прокси может оказаться в любой стране. Считаем всё в
долларах, поэтому чужую валюту пересчитываем по курсу. Курс берём там же, где
прайс-лист; раз в 12 часов этого хватает — точность тут около процента.
"""

from __future__ import annotations

import logging
import time

import aiohttp

from http_session import get_session

log = logging.getLogger("steam_bot.fx")

URL = "https://prices.csgotrader.app/latest/exchange_rates.json"
TTL_SECONDS = 12 * 60 * 60
RETRY_SECONDS = 10 * 60
USD = 1

# Коды валют кошелька Steam. Суммы во всех — в сотых долях.
CODES = {
    1: "USD", 2: "GBP", 3: "EUR", 4: "CHF", 5: "RUB", 6: "PLN", 7: "BRL", 8: "JPY", 9: "NOK",
    10: "IDR", 11: "MYR", 12: "PHP", 13: "SGD", 14: "THB", 15: "VND", 16: "KRW", 17: "TRY",
    18: "UAH", 19: "MXN", 20: "CAD", 21: "AUD", 22: "NZD", 23: "CNY", 24: "INR", 25: "CLP",
    26: "PEN", 27: "COP", 28: "ZAR", 29: "HKD", 30: "TWD", 31: "SAR", 32: "AED", 34: "ARS",
    35: "ILS", 37: "KZT", 38: "KWD", 39: "QAR", 40: "CRC", 41: "UYU",
}

_rates: dict[str, float] = {}  # сколько единиц валюты за доллар
_next_load = 0.0


async def ensure_rates() -> None:
    """Обновить курсы, если пора. Не вышло — остаются прежние."""
    global _next_load
    if time.time() < _next_load:
        return
    _next_load = time.time() + RETRY_SECONDS
    try:
        async with get_session().get(URL, timeout=aiohttp.ClientTimeout(total=20)) as resp:
            resp.raise_for_status()
            raw = await resp.json(content_type=None)
        fresh = {str(k): float(v) for k, v in raw.items() if float(v) > 0}
        if fresh.get("USD") != 1 or "EUR" not in fresh:
            raise ValueError("в файле нет доллара или евро")
    except Exception as e:  # noqa: BLE001 — без курса живём на прежнем
        log.warning("курсы валют не обновлены: %s", type(e).__name__)
        return
    _rates.clear()
    _rates.update(fresh)
    _next_load = time.time() + TTL_SECONDS
    log.info("курсы валют обновлены: %d, евро %.4f за доллар", len(_rates), _rates["EUR"])


def to_usd(cents: int, currency: int) -> float:
    """Сумма в сотых долях валюты Steam -> доллары. Нет курса — RuntimeError."""
    if currency == USD:
        return cents / 100
    rate = _rates.get(CODES.get(currency, ""))
    if not rate:
        raise RuntimeError(f"Steam отдал цены в валюте {CODES.get(currency, currency)}, курса для неё нет")
    return cents / 100 / rate


def from_usd(dollars: float, currency: int) -> float:
    """Доллары -> сотые доли валюты Steam."""
    return dollars / to_usd(1, currency) if currency != USD else dollars * 100
