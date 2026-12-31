"""
Сколько порций лотов просить у Steam с адреса сервера.

Лимита Steam не называет, поэтому подбираем: бюджет на скользящий час, который
растёт, пока отказов нет, и падает ниже числа, на котором отказ случился.

Опора — журнал самого сервера за 2026-12-28..30. Дело не в числе запросов, а в
часах: обе ночи Steam открылся около 22:40 UTC и закрылся под утро (04:40 и 05:56),
хотя в первую шло по 150 порций в час, а во вторую — по 30. Днём он отказывал при
любом темпе (115, 80, 44 и 36 в час). Те дневные отказы были почти все без
входа в аккаунт; со входом день держался 5 часов, поэтому дневной бюджет пробуем
поднять до 60 (2026-12-31). Бюджетов два, ночной и дневной, и
каждый подбирается отдельно. Замеры из облака Claude не годятся: оно выходит с
разных адресов. Прокси сюда не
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
# Число за сутки только пишем в журнал.
DAY_SECONDS = 24 * 3600
STATE_VERSION = 5            # сменить, если прежний подобранный бюджет больше не годится
RUNS_PER_WINDOW = 3          # ручному скану — такая доля бюджета часа
# Автоскан открывает лоты по одному, равномерно, и один заход занимает столько.
# Раньше он слал пачку из 40 и заново читал цены всех предметов каждые 20 минут:
# 2026-12-29 Steam отказал при 115 порциях за час и 2173 запросах всего.
RUN_SECONDS = 40 * 60
REFUSED_PAUSE_SECONDS = 45 * 60
CEILING_SECONDS = 24 * 3600  # сколько помним темп, на котором Steam отказал
CEILING_SHARE = 0.9          # и не поднимаемся выше этой его доли
REFUSED_SHARE = 0.7          # во столько раз замедляемся после отказа
BUDGET_START = max(5, envcfg.env_int("STEAM_LOTS_BUDGET", 60))
BUDGET_MIN = 15
BUDGET_MAX = 600
NIGHT_BUDGET_START = 110
NIGHT_UTC = (22.6, 4.5)      # часы, когда Steam отдаёт лоты охотно (01:36-07:30 МСК)

_sent: list[float] = []   # когда ушли запросы за последние сутки


def _fresh_modes() -> dict[str, dict]:
    # ceiling — (при каком бюджете отказал, когда). Начальные числа — из журнала.
    now = time.time()
    return {
        "day": {"budget": BUDGET_START, "raised_at": now, "ceiling": (0, 0.0)},
        "night": {"budget": NIGHT_BUDGET_START, "raised_at": now, "ceiling": (140, now)},
    }


_modes = _fresh_modes()
_loaded = False
_next_turn = 0.0  # когда автоскану можно открыть следующую порцию (monotonic)


def _is_night() -> bool:
    now = time.gmtime()
    hour = now.tm_hour + now.tm_min / 60
    return hour >= NIGHT_UTC[0] or hour < NIGHT_UTC[1]


def _mode() -> dict:
    return _modes["night" if _is_night() else "day"]


def load() -> bool:
    """Поднять состояние с диска. False — файла ещё не было."""
    global _loaded
    _loaded = True
    try:
        raw = json.loads(PATH.read_text(encoding="utf-8"))
        _sent[:] = [float(t) for t in raw["sent"]]
        if raw.get("version") != STATE_VERSION:
            return True  # бюджеты — начальные, счёт запросов сохраняем
        for name, mode in _modes.items():
            saved = raw["modes"][name]
            mode["budget"] = min(BUDGET_MAX, max(BUDGET_MIN, int(saved["budget"])))
            mode["raised_at"] = float(saved["raised_at"])
            rate, at = saved["ceiling"]
            mode["ceiling"] = (int(rate), float(at))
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
        tmp.write_text(json.dumps({"version": STATE_VERSION, "modes": _modes, "sent": _sent}), encoding="utf-8")
        os.replace(tmp, PATH)
    except OSError as e:
        log.warning("темп лотов: состояние не записано: %s", e)


def _used() -> int:
    """Запросов за последний час."""
    now = time.time()
    _sent[:] = [t for t in _sent if t > now - DAY_SECONDS]
    return sum(1 for t in _sent if t > now - WINDOW_SECONDS)


def budget() -> int:
    return _mode()["budget"]


def per_day() -> float:
    """Сколько порций выходит за сутки: ночь целиком, днём Steam закрыт примерно половину времени."""
    night = (NIGHT_UTC[1] - NIGHT_UTC[0]) % 24
    return _modes["night"]["budget"] * night + _modes["day"]["budget"] * (24 - night) / 2


def left() -> int:
    """Сколько запросов ещё можно отправить за этот час."""
    return max(0, budget() - _used())


async def wait_turn(pages: int, stopped) -> bool:
    """
    Дождаться очереди автоскана: порции идут равномерно, а не пачкой.
    stopped — «бот останавливается?»; False — да, запрос не слать.
    """
    global _next_turn
    while not stopped():
        wait = _next_turn - time.monotonic()
        if wait <= 0 and left() > 0:
            _next_turn = time.monotonic() + pages * WINDOW_SECONDS / budget()
            return True
        # Коротко: остановка бота не должна ждать своей очереди.
        await asyncio.sleep(min(5.0, wait) if wait > 0 else 5.0)
    return False


def run_limit(paced: bool = False) -> int:
    """Сколько запросов отдать одному заходу. paced — равномерный, лимит сам освободится по ходу."""
    if paced:
        return max(1, budget() * RUN_SECONDS // WINDOW_SECONDS)
    return min(left(), math.ceil(budget() / RUNS_PER_WINDOW))


def _cap() -> int:
    rate, at = _mode()["ceiling"]
    if rate and time.time() - at < CEILING_SECONDS:
        return max(BUDGET_MIN, int(rate * CEILING_SHARE))
    return BUDGET_MAX


def note_ok() -> None:
    """Steam ответил на прямой запрос. Окно выбрано целиком без отказа — бюджет растёт."""
    _sent.append(time.time())
    mode = _mode()
    # 0.8: между заходами бот читает цены, и час выбирается не до края.
    if (_used() >= mode["budget"] * 0.8 and time.time() - mode["raised_at"] >= WINDOW_SECONDS
            and mode["budget"] < _cap()):
        mode["budget"] = min(_cap(), round(mode["budget"] * 1.1))
        mode["raised_at"] = time.time()
        log.info("темп лотов: час прошёл без отказа, бюджет теперь %d в час", mode["budget"])
    save()


def note_refused(first: bool) -> float | None:
    """
    Steam ответил 429. first — до этого лоты шли; повторный отказ о лимите ничего
    не говорит. Возвращает, сколько секунд молчать; None — решает общая
    нарастающая пауза.
    """
    used, mode = _used(), _mode()
    if used and first:
        mode["ceiling"] = (mode["budget"], time.time())
        mode["budget"] = max(BUDGET_MIN, int(mode["budget"] * REFUSED_SHARE))
        mode["raised_at"] = time.time()
    log.warning("темп лотов: отказ после %d запросов за час и %d за сутки, бюджет теперь %d в час",
                used, len(_sent), mode["budget"])
    save()
    return REFUSED_PAUSE_SECONDS if used and first else None
