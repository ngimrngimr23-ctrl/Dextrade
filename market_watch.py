"""
Что открывать на новом маркете Steam: стакан смотрим у всех, лоты — только там,
где в нём появилось новое.

ЗАЧЕМ. С ноября 2026 старого /render/ нет. Новый маркет отдаёт лоты порциями
(QueryListingsForItem) под жёстким лимитом, а стакан (orderbook) — лёгкий, около
3 КБ, и почти без лимита: 2026-12-28 прошло 60 запросов подряд за 10 секунд, в
том числе с адреса, которому страницы маркета в это время отвечали 429. Стакан не
знает про наклейки, зато по нему видно, на какой цене прибавился лот, и какой он
по счёту от самого дешёвого. Значит, можно открыть ровно ту порцию, где он лежит.

ЧТО ПОМНИМ. По предмету — «просмотрено»: {цена в центах: сколько лотов по этой
цене уже видели}. Новое — там, где в стакане лотов больше, чем просмотрено. Первый
проход отдельного режима не требует: у нового предмета не просмотрено ничего,
поэтому открываются все DEPTH_LOTS самых дешёвых, порция за порцией.

Состояние лежит в файле рядом с ботом, а не в Upstash: пишется оно каждый прогон,
а у Upstash месячный лимит команд. Потеря файла — это повторный первый проход, не
поломка.
"""

from __future__ import annotations

import json
import logging
import os
import statistics
import time
from pathlib import Path

import envcfg

log = logging.getLogger("steam_bot.market_watch")

STATE_DIR = Path(__file__).parent

# Сколько самых дешёвых лотов предмета держим под наблюдением — столько же,
# сколько смотрел старый /render/.
DEPTH_LOTS = max(1, envcfg.env_int("WATCH_DEPTH_LOTS", 100))
# Сколько порций лотов открыть за один прогон. Остальное не теряется: оно
# останется непросмотренным и попадёт в следующий прогон.
PAGES_PER_RUN = max(1, envcfg.env_int("WATCH_PAGES_PER_RUN", 300))
# Лоты, доехавшие до DEPTH_LOTS снизу (дешёвые над ними раскупили), не новые —
# просто раньше были глубже. Ради одного-двух порцию не открываем, копим.
TAIL_MIN_LOTS = 10
# Steam отдаёт лоты только ровными порциями: start=0, 20, 40… С другим start он
# отвечает кодом 10 (проверено 2026-12-28), поэтому начало порции округляем вниз.
DEFAULT_PAGE_LOTS = 20
MISS_LIMIT = 3
REFRESH_SECONDS = 12 * 3600  # чаще просмотренное без причины не перечитываем

Ladder = list[tuple[int, int]]  # [(цена в сотых долях валюты стакана, сколько лотов)], от дешёвых


def _tiers(ladder: Ladder):
    """(цена, номер первого лота, сколько лотов этой цены входит в DEPTH_LOTS)."""
    rank = 0
    for price, count in ladder:
        if rank >= DEPTH_LOTS:
            return
        yield price, rank, min(count, DEPTH_LOTS - rank)
        rank += count


class WatchState:
    """Просмотренное по предметам. Меняется только из цикла событий бота."""

    def __init__(self, path: Path) -> None:
        self.path = path
        self.items: dict[str, dict] = {}
        self.page_lots = DEFAULT_PAGE_LOTS
        self.currency = 0
        try:
            raw = json.loads(path.read_text(encoding="utf-8"))
            self.currency = int(raw.get("currency") or 0)
            self.items = {
                name: {"seen": {int(p): int(n) for p, n in rec["seen"].items()},
                       "miss": {int(p): int(n) for p, n in rec.get("miss", {}).items()},
                       "done": bool(rec.get("done")), "at": float(rec.get("at") or 0),
                       "tried": float(rec.get("tried") or 0)}
                for name, rec in raw["items"].items()
            }
        except FileNotFoundError:
            pass
        except (OSError, ValueError, KeyError, TypeError, AttributeError) as e:
            log.warning("market_watch: состояние не прочитано (%s) — начинаю первый проход заново",
                        type(e).__name__)
            self.items = {}

    def save(self) -> None:
        tmp = self.path.with_suffix(".tmp")
        try:
            tmp.write_text(json.dumps({
                "saved_at": int(time.time()), "page_lots": self.page_lots,
                "currency": self.currency, "items": self.items,
            }, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
            os.replace(tmp, self.path)
        except OSError as e:
            log.warning("market_watch: состояние не записано: %s", e)

    def _rec(self, name: str) -> dict:
        return self.items.setdefault(name, {"seen": {}, "miss": {}, "done": False, "at": 0.0, "tried": 0.0})

    def is_done(self, name: str) -> bool:
        """Первый проход по предмету закончен."""
        return bool(self.items.get(name, {}).get("done"))

    def is_touched(self, name: str) -> bool:
        """Хоть одну порцию предмета уже смотрели."""
        rec = self.items.get(name, {})
        return bool(rec.get("done") or rec.get("seen"))

    def tried_at(self, name: str) -> float:
        """Когда в последний раз открывали или пытались открыть лоты, 0 — никогда."""
        rec = self.items.get(name, {})
        return max(rec.get("at", 0.0), rec.get("tried", 0.0))

    def note_failed(self, name: str) -> None:
        self._rec(name)["tried"] = time.time()

    def note_page_size(self, lots: int) -> None:
        # Круглые числа: одна случайно короткая порция не должна сбить ровный шаг.
        if lots > 0 and lots % 10 == 0 and lots != self.page_lots:
            log.warning("market_watch: порция стала %d лотов вместо %d", lots, self.page_lots)
            self.page_lots = lots

    def set_currency(self, currency: int) -> None:
        """Стаканы пришли в другой валюте (сменился адрес сервера) — прежние цены не сравнить."""
        if self.currency != currency:
            if self.items:
                log.warning("market_watch: валюта стаканов сменилась (%s -> %s) — первый проход заново",
                            self.currency, currency)
            self.items.clear()
            self.currency = currency

    def plan(self, name: str, ladder: Ladder, low: int | None = None,
             high: int | None = None) -> list[int]:
        """
        С каких номеров (start) открыть порции, чтобы увидеть всё непросмотренное
        среди DEPTH_LOTS самых дешёвых. low/high — границы цены из настроек чата:
        лот вне их всё равно не пройдёт отбор, и трафик на него не тратим.

        Пока первый проход не закончен, идём только вглубь, дороже уже виденного.
        Новые дешёвые лоты ждут его конца: иначе каждый заход открывал заново начало
        списка, и за ночь 2027-01-01 из 12000 открытых лотов проход сдвинулся на 4200.
        """
        rec = self._rec(name)
        now = dict(ladder)
        # Проданное забываем, иначе новый лот по той же цене не был бы виден.
        seen = rec["seen"] = {p: min(n, now[p]) for p, n in rec["seen"].items() if p in now}
        edge = max(seen, default=0)

        fresh: list[tuple[int, int]] = []  # (номер первого, сколько подряд открыть)
        tail: list[tuple[int, int]] = []
        for price, rank, target in _tiers(ladder):
            if (low is not None and price < low) or (high is not None and price > high):
                continue
            if target > seen.get(price, 0):
                # Порядок лотов внутри одной цены неизвестен: новый может стоять
                # где угодно, поэтому открываем цену целиком.
                (tail if price > edge else fresh).append((rank, target))

        enough = sum(n for _, n in tail) >= TAIL_MIN_LOTS
        # Хвост в пару лотов у самой границы DEPTH_LOTS проход не держит: он сдвигается
        # каждый день. Короткий список досматриваем до конца.
        if edge and not enough and (not tail or tail[0][0] >= DEPTH_LOTS - TAIL_MIN_LOTS):
            rec["done"] = True
        if not rec["done"]:
            fresh = tail
        elif enough:
            fresh += tail
        if not fresh:
            if not tail:
                rec["done"] = True
            return []

        starts: list[int] = []
        for first, count in sorted(fresh):
            for position in range(first - first % self.page_lots, first + count, self.page_lots):
                if not starts or position > starts[-1]:
                    starts.append(position)
        return starts

    def refresh(self, name: str, ladder: Ladder, low: int | None = None,
                high: int | None = None) -> tuple[float, int] | None:
        """
        (когда открывали в последний раз, с какого номера открыть снова) или None,
        если рано. Стакан не видит подмену: один лот продали, другой выставили по
        той же цене. Меняются и цены наклеек. Поэтому самую дешёвую порцию
        просмотренного перечитываем, когда остаётся лимит.
        """
        rec = self.items.get(name)
        if not rec or not rec["done"] or time.time() - rec["at"] < REFRESH_SECONDS:
            return None
        for price, rank, _ in _tiers(ladder):
            if (low is None or price >= low) and (high is None or price <= high):
                return rec["at"], rank - rank % self.page_lots
        return None

    def mark(self, name: str, ladder: Ladder, returned: dict[int, int]) -> None:
        """Порция пришла. returned — сколько лотов по каждой цене дали порции этого прогона."""
        seen = self._rec(name)["seen"]
        for price, _, target in _tiers(ladder):
            if price in returned:
                seen[price] = min(target, max(seen.get(price, 0), returned[price]))

    def finish(self, name: str, ladder: Ladder, starts: list[int], returned: dict[int, int],
               whole: bool = True) -> None:
        """
        Все порции из plan() открыты. Стакан и список лотов у Steam обновляются не
        одновременно: лот, который в стакане уже есть, в порцию мог не попасть.
        Такую цену проверяем ещё раз в следующий прогон, но не больше MISS_LIMIT
        раз — иначе вечное расхождение открывало бы предмет каждый прогон.
        whole=False — открыли не все порции плана, первый проход ещё не закончен.
        """
        rec = self._rec(name)
        if returned:
            rec["at"] = time.time()
        misses = rec["miss"]
        for price, rank, target in _tiers(ladder):
            if not any(s < rank + target and rank < s + self.page_lots for s in starts):
                continue
            if rec["seen"].get(price, 0) >= target:
                misses.pop(price, None)
                continue
            misses[price] = misses.get(price, 0) + 1
            if misses[price] >= MISS_LIMIT:
                del misses[price]
                rec["seen"][price] = target
        if returned and whole:
            rec["done"] = True

    def forget_except(self, names) -> None:
        """Убрать предметы, которых больше нет в списках."""
        keep = set(names)
        for name in [n for n in self.items if n not in keep]:
            del self.items[name]


def rate_to_book(pages: list[tuple[int, list[int]]], ladder: Ladder) -> float | None:
    """
    Во сколько раз цены порций отличаются от цен стакана, если валюты разные
    (стакан читаем с адреса сервера, лоты — часто через прокси другой страны).

    Лот номер N в списке — это лот номер N в стакане, поэтому курс берём у самого
    Steam: медиана отношений по всем пришедшим лотам. Сдвиг на пару лотов от
    свежих сделок медиану не портит.
    """
    line = [price for price, count in ladder for _ in range(min(count, DEPTH_LOTS))]
    ratios = [cents / line[start + i]
              for start, page in pages for i, cents in enumerate(page) if start + i < len(line)]
    return statistics.median(ratios) if ratios else None


def match_tiers(cents: list[int], ladder: Ladder, rate: float) -> dict[int, int]:
    """Лоты в чужой валюте -> {цена стакана: сколько лотов}, с допуском на округление."""
    result: dict[int, int] = {}
    capacity = dict(ladder)
    for value in sorted(cents):
        target = value / rate
        slack = 1.5 + 1 / rate
        near = [p for p in capacity if abs(p - target) <= slack]
        if not near:
            continue
        free = [p for p in near if result.get(p, 0) < capacity[p]]
        best = min(free or near, key=lambda p: abs(p - target))
        result[best] = result.get(best, 0) + 1
    return result


_states: dict[int, WatchState] = {}


def state(chat_id: int) -> WatchState:
    """Свой у каждого чата: пороги разные, и просмотренное одним другому не показывали."""
    if chat_id not in _states:
        _states[chat_id] = WatchState(STATE_DIR / f"market_watch_local_{chat_id}.json")
    return _states[chat_id]
