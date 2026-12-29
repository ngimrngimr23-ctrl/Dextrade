"""
Сколько порций лотов просить у Steam с адреса сервера.

Лимита Steam не называет, поэтому подбираем: бюджет на скользящий час, который
растёт, пока отказов нет, и падает ниже числа, на котором отказ случился.

Опора — журнал самого сервера за 2026-12-28: отказ пришёл, когда за час набралось
209 запросов (76 из них за последние 5 минут), и через 31 минуту ещё держался. Замеры из облака Claude тут не
годятся: оно выходит с разных адресов, и лимит там кажется мягче. Прокси сюда не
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
STATE_VERSION = 2            # сменить, если прежний подобранный бюджет больше не годится
RUNS_PER_WINDOW = 3          # ручному скану — такая доля бюджета часа
# Автоскан открывает лоты по одному, равномерно, и один заход занимает столько.
# Раньше он слал пачку из 40 и заново читал цены всех предметов каждые 20 минут:
# 2026-12-29 Steam отказал при 115 порциях за час и 2173 запросах всего.
RUN_SECONDS = 40 * 60
REFUSED_PAUSE_SECONDS = 45 * 60
CEILING_SECONDS = 7 * 24 * 3600  # сколько помним число, на котором Steam отказал
# Какую долю от отказного числа считаем безопасной. Отказ стоит дорого: 2026-12-29
# после него Steam молчал больше 3,5 часа, это сотни несделанных запросов.
SAFE_SHARE = 0.7
BUDGET_START = max(5, envcfg.env_int("STEAM_LOTS_BUDGET", 140))
BUDGET_MIN = 15
BUDGET_MAX = 600

_sent: list[float] = []   # когда ушли запросы текущего окна
_budget = BUDGET_START
_raised_at = 0.0
_ceiling: tuple[int, float] = (0, 0.0)  # (на каком запросе отказал, когда)
_loaded = False
_next_turn = 0.0  # когда автоскану можно открыть следующую порцию (monotonic)


def load() -> bool:
    """Поднять состояние с диска. False — файла ещё не было."""
    global _budget, _raised_at, _ceiling, _loaded
    _loaded = True
    try:
        raw = json.loads(PATH.read_text(encoding="utf-8"))
        if raw.get("version") != STATE_VERSION:
            # Начинаем с чисел из журнала сервера: отказ на 209-м запросе за час.
            _ceiling = (209, time.time())
            return True
        _budget = min(BUDGET_MAX, max(BUDGET_MIN, int(raw["budget"])))
        _raised_at = float(raw["raised_at"])
        _sent[:] = [float(t) for t in raw["sent"]]
        used, at = raw.get("ceiling") or (0, 0)
        _ceiling = (int(used), float(at))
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
    edge = time.time() - WINDOW_SECONDS
    _sent[:] = [t for t in _sent if t > edge]
    return len(_sent)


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
    used, at = _ceiling
    if used and time.time() - at < CEILING_SECONDS:
        return max(BUDGET_MIN, int(used * SAFE_SHARE))
    return BUDGET_MAX


def note_ok() -> None:
    """Steam ответил на прямой запрос. Окно выбрано целиком без отказа — бюджет растёт."""
    global _budget, _raised_at
    _sent.append(time.time())
    # 0.9: заходы не делят час ровно, последний может не дойти до края.
    if _used() >= _budget * 0.9 and time.time() - _raised_at >= WINDOW_SECONDS and _budget < _cap():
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
        _budget = max(BUDGET_MIN, min(_budget, int(used * SAFE_SHARE)))
        _raised_at = time.time()
        _ceiling = (used, time.time())
    log.warning("темп лотов: отказ после %d запросов за час, бюджет теперь %d в час", used, _budget)
    save()
    return REFUSED_PAUSE_SECONDS if used and first else None
