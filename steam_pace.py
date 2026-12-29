"""
Сколько порций лотов просить у Steam с адреса сервера.

Лимита Steam не называет, поэтому подбираем: бюджет на скользящий час, который
растёт, пока отказов нет, и падает ниже числа, на котором отказ случился.

Опора — журнал самого сервера за 2026-12-28/29. Постоянного числа у лимита нет:
ночью шло по 150 в час шесть часов подряд, а днём отказ пришёл и на 115-м, и на
26-м запросе после открытия. Поэтому снижаем темп от того, каким шли, а не от
числа запросов до отказа: иначе ранний отказ загонял бюджет в 18 на неделю.
Замеры из облака Claude не годятся: оно выходит с разных адресов. Прокси сюда не
входят — у них свои адреса.
"""

from __future__ import annotations

import asyncio
import json
import logging
import math
import os
import time
from pathlib import Path

import envcfg

log = logging.getLogger("steam_bot.pace")

PATH = Path(__file__).parent / "steam_pace_local.json"
WINDOW_SECONDS = 60 * 60
# Сутки только считаем: похоже, что Steam ограничивает не час, а число за сутки —
# отказы 2026-12-29 шли при любом темпе (115, 80 и 44 в час). Проверяем по журналу.
DAY_SECONDS = 24 * 3600
STATE_VERSION = 3            # сменить, если прежний подобранный бюджет больше не годится
RUNS_PER_WINDOW = 3          # ручному скану — такая доля бюджета часа
# Автоскан открывает лоты по одному, равномерно, и один заход занимает столько.
# Раньше он слал пачку из 40 и заново читал цены всех предметов каждые 20 минут:
# 2026-12-29 Steam отказал при 115 порциях за час и 2173 запросах всего.
RUN_SECONDS = 40 * 60
REFUSED_PAUSE_SECONDS = 45 * 60
CEILING_SECONDS = 24 * 3600  # сколько помним темп, на котором Steam отказал
CEILING_SHARE = 0.9          # и не поднимаемся выше этой его доли
REFUSED_SHARE = 0.7          # во столько раз замедляемся после отказа
BUDGET_START = max(5, envcfg.env_int("STEAM_LOTS_BUDGET", 40))
BUDGET_MIN = 15
BUDGET_MAX = 600

_sent: list[float] = []   # когда ушли запросы за последние сутки
_budget = BUDGET_START
_raised_at = 0.0
_ceiling: tuple[int, float] = (0, 0.0)  # (при каком бюджете отказал, когда)
_loaded = False
_next_turn = 0.0  # когда автоскану можно открыть следующую порцию (monotonic)


def load() -> bool:
    """Поднять состояние с диска. False — файла ещё не было."""
    global _budget, _raised_at, _ceiling, _loaded
    _loaded = True
    try:
        raw = json.loads(PATH.read_text(encoding="utf-8"))
        if raw.get("version") != STATE_VERSION:
            # Начинаем с чисел из журнала сервера: при 80 в час был отказ, при 18 нет.
            _ceiling = (80, time.time())
            return True
        _budget = min(BUDGET_MAX, max(BUDGET_MIN, int(raw["budget"])))
        _raised_at = float(raw["raised_at"])
        _sent[:] = [float(t) for t in raw["sent"]]
        rate, at = raw.get("ceiling") or (0, 0)
        _ceiling = (int(rate), float(at))
        return True
    except FileNotFoundError:
        return False
    except (OSError, ValueError, KeyError, TypeError) as e:
        log.warning("темп лотов: состояние не прочитано: %s", type(e).__name__)
        return True


def save() -> None:
    if not _loaded:
        return  # тесты и разовые запуски без бота файл не заводят
    tmp = PATH.with_suffix(".tmp")
    try:
        tmp.write_text(json.dumps({"version": STATE_VERSION, "budget": _budget, "raised_at": _raised_at, "sent": _sent, "ceiling": _ceiling}), encoding="utf-8")
        os.replace(tmp, PATH)
    except OSError as e:
        log.warning("темп лотов: состояние не записано: %s", e)


def _used() -> int:
    """Запросов за последний час."""
    now = time.time()
    _sent[:] = [t for t in _sent if t > now - DAY_SECONDS]
    return sum(1 for t in _sent if t > now - WINDOW_SECONDS)


def budget() -> int:
    return _budget


def left() -> int:
    """Сколько запросов ещё можно отправить за этот час."""
    return max(0, _budget - _used())


async def wait_turn(pages: int, stopped) -> bool:
    """
    Дождаться очереди автоскана: порции идут равномерно, а не пачкой.
    stopped — «бот останавливается?»; False — да, запрос не слать.
    """
    global _next_turn
    while not stopped():
        wait = _next_turn - time.monotonic()
        if wait <= 0 and left() > 0:
            _next_turn = time.monotonic() + pages * WINDOW_SECONDS / _budget
            return True
        # Коротко: остановка бота не должна ждать своей очереди.
        await asyncio.sleep(min(5.0, wait) if wait > 0 else 5.0)
    return False


def run_limit(paced: bool = False) -> int:
    """Сколько запросов отдать одному заходу. paced — равномерный, лимит сам освободится по ходу."""
    if paced:
        return max(1, _budget * RUN_SECONDS // WINDOW_SECONDS)
    return min(left(), math.ceil(_budget / RUNS_PER_WINDOW))


def _cap() -> int:
    rate, at = _ceiling
    if rate and time.time() - at < CEILING_SECONDS:
        return max(BUDGET_MIN, int(rate * CEILING_SHARE))
    return BUDGET_MAX


def note_ok() -> None:
    """Steam ответил на прямой запрос. Окно выбрано целиком без отказа — бюджет растёт."""
    global _budget, _raised_at
    _sent.append(time.time())
    # 0.8: между заходами бот читает цены, и час выбирается не до края.
    if _used() >= _budget * 0.8 and time.time() - _raised_at >= WINDOW_SECONDS and _budget < _cap():
        _budget = min(_cap(), round(_budget * 1.1))
        _raised_at = time.time()
        log.info("темп лотов: час прошёл без отказа, бюджет теперь %d в час", _budget)
    save()


def note_refused(first: bool) -> float | None:
    """
    Steam ответил 429. first — до этого лоты шли; повторный отказ о лимите ничего
    не говорит. Возвращает, сколько секунд молчать; None — решает общая
    нарастающая пауза.
    """
    global _budget, _raised_at, _ceiling
    used = _used()
    if used and first:
        _ceiling = (_budget, time.time())
        _budget = max(BUDGET_MIN, int(_budget * REFUSED_SHARE))
        _raised_at = time.time()
    log.warning("темп лотов: отказ после %d запросов за час и %d за сутки, бюджет теперь %d в час",
                used, len(_sent), _budget)
    save()
    return REFUSED_PAUSE_SECONDS if used and first else None
