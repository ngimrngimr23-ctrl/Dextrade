"""Разовая проверка запросов нового маркета Steam: ответы — в лог. Временный модуль."""
import json
import logging
import time

from http_session import get_session

log = logging.getLogger("steam_bot.market_probe")
ITEM = "AK-47 | Redline (Field-Tested)"
STICKER = {"accessory_CSGO_Tool_Sticker": ["Sticker | Fnatic | Katowice 2014"]}
PROBES = [
    ("base", "actions", "QueryListingsForItem", [{"appid": 730, "strItemName": ITEM, "start": 0}], 9000),
    ("count100", "actions", "QueryListingsForItem", [{"appid": 730, "strItemName": ITEM, "start": 0, "count": 100}], 300),
    ("start20", "actions", "QueryListingsForItem", [{"appid": 730, "strItemName": ITEM, "start": 20}], 300),
    ("item+sticker", "actions", "QueryListingsForItem",
     [{"appid": 730, "strItemName": ITEM, "start": 0, "accessoryFilters": STICKER}], 300),
    ("all+sticker", "actions", "SearchDescriptions",
     [{"appid": 730, "start": 0, "accessoryFilters": STICKER}], 6000),
    ("all+sticker100", "actions", "SearchDescriptions",
     [{"appid": 730, "start": 0, "count": 100, "accessoryFilters": STICKER}], 300),
    ("history", "actions", "QueryPriceHistory", [730, ITEM], 1500),
    ("book", "orderbook", "Load", [730, ITEM], 300),
]


async def run(_context=None) -> None:
    import asyncio
    for tag, path, method, args, show in PROBES:
        began = time.monotonic()
        try:
            async with get_session().get(
                f"https://steamcommunity.com/market/{path}",
                params={"q": method, "qp": json.dumps(args, separators=(",", ":"))},
                headers={"x-valve-request-type": "queryAction"},
                allow_redirects=False,
            ) as r:
                body = await r.text()
                info = ""
                try:
                    data = json.loads(body).get("data")
                    if isinstance(data, dict):
                        info = ", ".join(
                            f"{k}={len(v) if isinstance(v, (list, dict)) else v}" for k, v in data.items()
                        )[:400]
                except ValueError:
                    pass
                log.info("probe %s: HTTP %s %s, сжато %s, текст %d, %.1f с | %s", tag, r.status,
                         r.headers.get("Content-Type"), r.headers.get("Content-Length"), len(body),
                         time.monotonic() - began, info)
                for i in range(0, min(len(body), show), 1500):
                    log.info("probe %s [%d]: %s", tag, i, body[i:min(i + 1500, show)])
        except Exception as e:  # noqa: BLE001
            log.warning("probe %s: %s", tag, type(e).__name__)
        await asyncio.sleep(5)
