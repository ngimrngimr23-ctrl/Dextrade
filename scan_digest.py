"""
Сводка автоскана два раза в день вместо отчёта после каждого захода.

Копит итоги заходов в файле, чтобы перезапуск бота их не обнулил, и помнит,
сказано ли уже, что Steam закрыл лоты: об этом пишем сразу, но один раз за паузу.
"""

from __future__ import annotations

import datetime as dt
import json
import logging
import os
import time
from pathlib import Path

log = logging.getLogger("steam_bot.digest")

PATH = Path(__file__).parent / "scan_digest_local.json"
MSK = dt.timezone(dt.timedelta(hours=3))  # без tzdata: у Москвы нет перехода на лето
HOURS_MSK = (9, 21)
SAME_ERROR_SECONDS = 12 * 3600

_chats: dict[str, dict] | None = None


def _chat(chat_id: int) -> dict:
    global _chats
    if _chats is None:
        try:
            _chats = json.loads(PATH.read_text(encoding="utf-8"))
        except FileNotFoundError:
            _chats = {}
        except (OSError, ValueError) as e:
            log.warning("сводка: состояние не прочитано: %s", type(e).__name__)
            _chats = {}
    fresh = {
        "since": time.time(), "runs": 0, "items": 0, "lots": 0, "offers": 0, "busy": 0,
        "left": 0, "left_before": None, "left_at": 0.0, "closed": False, "errors": {},
    }
    # Поверх — сохранённое: в файле прежней версии новых полей ещё нет.
    chat = _chats[str(chat_id)] = {**fresh, **_chats.get(str(chat_id), {})}
    return chat


def _save() -> None:
    tmp = PATH.with_suffix(".tmp")
    try:
        tmp.write_text(json.dumps(_chats, ensure_ascii=False), encoding="utf-8")
        os.replace(tmp, PATH)
    except OSError as e:
        log.warning("сводка: состояние не записано: %s", e)


def add(chat_id: int, *, items: int, lots: int, offers: int, busy: int, left: int) -> None:
    """Заход закончен. busy — сколько предметов Steam не отдал из-за временного сбоя,
    left — сколько лотов осталось до конца широкого скана."""
    chat = _chat(chat_id)
    for key, value in (("runs", 1), ("items", items), ("lots", lots), ("offers", offers), ("busy", busy)):
        chat[key] += value
    if chat["left_before"] is None:
        chat.update(left_before=left, left_at=time.time())
    chat["left"] = left
    _save()


def set_closed(chat_id: int, closed: bool) -> bool:
    """Steam закрыл или открыл лоты. True — это новость, о ней ещё не писали."""
    chat = _chat(chat_id)
    if chat["closed"] == closed:
        return False
    chat["closed"] = closed
    _save()
    return True


def new_error(chat_id: int, reason: str) -> bool:
    """True — о такой ошибке за последние 12 часов ещё не писали."""
    chat, now = _chat(chat_id), time.time()
    chat["errors"] = {r: at for r, at in chat["errors"].items() if now - at < SAME_ERROR_SECONDS}
    if reason in chat["errors"]:
        return False
    chat["errors"][reason] = now
    _save()
    return True


def _progress(chat: dict) -> list[str]:
    """Срок считаем по тому, как убывало на деле: новые лоты появляются всё время."""
    before, left = chat["left_before"], chat["left"]
    if not left:
        return ["✅ Широкий скан закончен, слежу за новыми лотами."]
    lines = [f"Широкий скан: осталось до {left} лотов (было {before})."]
    if before > left:
        days = (time.time() - chat["left_at"]) / 86400 * left / (before - left)
        lines.append(f"⏳ С такой скоростью ещё ≈{days:.0f} дн." if days >= 2 else f"⏳ С такой скоростью ещё ≈{days * 24:.0f} ч.")
    elif chat["runs"] > 1:
        lines.append("⚠️ Новые лоты появляются быстрее, чем Steam даёт их открыть.")
    return lines


def text(chat_id: int) -> str:
    chat = _chat(chat_id)
    since = dt.datetime.fromtimestamp(chat["since"], MSK).strftime("%H:%M")
    lines = [f"📋 Итоги скана с {since} МСК", ""]
    if chat["runs"]:
        lines.append(f"Открыто лотов: {chat['lots']}. Находок: {chat['offers']}.")
        if chat["busy"]:
            lines.append(f"Временных сбоев Steam: {chat['busy']}, эти предметы открою позже.")
    else:
        lines.append("Лоты за это время не открывал.")
    if chat["left_before"] is not None:
        lines += ["", *_progress(chat)]
    lines += ["", "⏸ Сейчас Steam лоты не отдаёт, продолжу сам." if chat["closed"]
              else "▶️ Сейчас Steam лоты отдаёт, скан идёт."]
    return "\n".join(lines)


def reset(chat_id: int) -> None:
    """Сводка отправлена, считаем заново."""
    chat = _chat(chat_id)
    if chat["left_before"] is not None:
        chat.update(left_before=chat["left"], left_at=time.time())
    chat.update(since=time.time(), runs=0, items=0, lots=0, offers=0, busy=0)
    _save()
