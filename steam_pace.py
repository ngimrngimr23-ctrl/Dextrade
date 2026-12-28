"""
Сколько порций лотов просить у Steam с адреса сервера.

2026-12-28 с одного адреса прошло около 70 запросов подряд, дальше Steam начал
отвечать 429. Точного лимита он не называет, поэтому подбираем: бюджет на
скользящее окно, который растёт, пока отказов нет, и падает ниже того числа, на
котором отказ случился. После отказа Steam снова отвечал через 3–5 минут, за 14
минут прошло 216 запросов, поэтому окно короткое. Прокси сюда не входят.
"""

from __future__ import annotations

import json
import logging
import math
import os
import time
from pathlib import Path

import envcfg

log = logging.getLogger("steam_bot.pace")

PATH = Path(__file__).parent / "steam_pace_local.json"
WINDOW_SECONDS = 10 * 60
CEILING_SECONDS = 6 * 3600  # сколько помним число, на котором Steam отказал
BUDGET_START = max(5, envcfg.env_int("STEAM_LOTS_BUDGET", 40))
BUDGET_MIN = 10
BUDGET_MAX = 300

_sent: list[float] = []   # когда ушли запросы текущего окна
_budget = BUDGET_START
_raised_at = 0.0
_ceiling: tuple[int, float] = (0, 0.0)  # (на каком запросе отказал, когда)
_loaded = False


def load() -> bool:
    """Поднять состояние с диска. False — файла ещё не было."""
    global _budget, _raised_at, _ceiling, _loaded
    _loaded = True
    try:
        raw = json.loads(PATH.read_text(encoding="utf-8"))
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
        tmp.write_text(json.dumps({"budget": _budget, "raised_at": _raised_at, "sent": _sent, "ceiling": _ceiling}), encoding="utf-8")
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
    """Сколько запросов ещё можно отправить в этом окне."""
    return max(0, _budget - _used())


def _cap() -> int:
    used, at = _ceiling
    if used and time.time() - at < CEILING_SECONDS:
        return max(BUDGET_MIN, int(used * 0.85))
    return BUDGET_MAX


def note_ok() -> None:
    """Steam ответил на прямой запрос. Окно выбрано целиком без отказа — бюджет растёт."""
    global _budget, _raised_at
    _sent.append(time.time())
    if _used() >= _budget and time.time() - _raised_at >= WINDOW_SECONDS and _budget < _cap():
        _budget = min(_cap(), math.ceil(_budget * 1.2))
        _raised_at = time.time()
        log.info("темп лотов: окно прошло без отказа, бюджет теперь %d за %d мин", _budget, WINDOW_SECONDS // 60)
    save()


def note_refused() -> int:
    """Steam ответил 429. Возвращает, сколько прошло до отказа; ноль о лимите ничего не говорит."""
    global _budget, _raised_at, _ceiling
    used = _used()
    if used:
        _budget = max(BUDGET_MIN, min(_budget, int(used * 0.7)))
        _raised_at = time.time()
        _ceiling = (used, time.time())
    log.warning("темп лотов: отказ после %d запросов в окне, бюджет теперь %d", used, _budget)
    save()
    return used
