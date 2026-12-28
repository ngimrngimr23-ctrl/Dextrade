"""Разовая проверка запросов нового маркета Steam: ответы — в лог. Временный модуль."""
import asyncio
import json
import logging
from urllib.parse import quote

from http_session import get_session

log = logging.getLogger("steam_bot.market_probe")
ITEM = "AK-47 | Redline (Field-Tested)"
STICKER = {"accessory_CSGO_Tool_Sticker": ["Sticker | Fnatic | Katowice 2014"]}
PAGE = "https://steamcommunity.com/market/listings/730/" + quote(ITEM)
S = {"accessory_CSGO_Tool_Sticker": "Sticker | Fnatic | Katowice 2014"}
ACT = "https://steamcommunity.com/market/actions"
Q = {"q": "QueryListingsForItem", "qp": json.dumps([{"appid": 730, "strItemName": ITEM, "start": 20}])}
ALL = {"q": "SearchDescriptions", "qp": json.dumps([{"appid": 730, "start": 0, "accessoryFilters": STICKER}])}
PROBES = [
    ("page-data", PAGE, None, "routeData", 0),
    ("actions-start20", ACT, Q, "queryAction", 4500),
    ("page-html", PAGE, None, None, 0),
    ("page-data+sticker", PAGE, S, "routeData", 0),
    ("search-all+sticker", "https://steamcommunity.com/market/search", {"appid": "730", **S}, "routeData", 0),
    ("actions-all+sticker", ACT, ALL, "queryAction", 3000),
]


async def run(_context=None) -> None:
    for tag, url, params, kind, show in PROBES:
        try:
            async with get_session().get(
                url, params=params, headers={"x-valve-request-type": kind} if kind else {},
            ) as r:
                body = await r.text()
                log.info("probe %s: HTTP %s %s тип=%s, сжато %s, текст %d, путь %s", tag, r.status,
                         r.headers.get("Content-Type"), r.headers.get("x-valve-response-type"),
                         r.content.total_bytes, len(body), str(r.url)[:200])
                for i in range(0, min(len(body), show), 1500):
                    log.info("probe %s [%d]: %s", tag, i, body[i:min(i + 1500, show)])
                # Кусок вокруг лотов и форма запроса — по ним пишется разбор.
                for mark, before, after in (("market_item_search", 200, 700), ("listingid", 200, 4500),
                                            ("market_search_descriptions", 200, 700), ("total_count", 100, 200)):
                    at = body.find(mark)
                    if at >= 0 and r.status == 200 and not show:
                        cut = body[max(0, at - before):at + after]
                        for i in range(0, len(cut), 1500):
                            log.info("probe %s <%s %d> n=%d: %s", tag, mark, i, body.count(mark), cut[i:i + 1500])
        except Exception as e:  # noqa: BLE001
            log.warning("probe %s: %s %s", tag, type(e).__name__, str(e)[:200])
        await asyncio.sleep(4)
