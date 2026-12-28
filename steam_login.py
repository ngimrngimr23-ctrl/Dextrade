"""
Вход в аккаунт Steam по QR-коду и его автопродление.

Человек подтверждает вход в приложении Steam на телефоне; пароль боту не нужен.
Steam отдаёт долгий токен входа, из него получаем куку steamLoginSecure (живёт
около суток) и обновляем её до истечения. Токен лежит только на сервере, в
steam_login_local.json с правами 600 (файл в .gitignore).

Значения токенов и кук не логируем нигде, включая тексты исключений. Все запросы
идут с прямого адреса: вход с адреса прокси выглядит как кража сессии.
"""

from __future__ import annotations

import base64
import io
import json
import logging
import os
import secrets
import time
from dataclasses import dataclass
from pathlib import Path

import aiohttp

import steam_client
from http_session import get_session

log = logging.getLogger("steam_bot.login")

PATH = Path(__file__).parent / "steam_login_local.json"
API = "https://api.steampowered.com/IAuthenticationService/"
FINALIZE_URL = "https://login.steampowered.com/jwt/finalizelogin"
CHECK_URL = "https://steamcommunity.com/chat/clientjstoken"
COMMUNITY = "https://steamcommunity.com"

WAIT_SECONDS = 5 * 60            # сколько ждём подтверждения в приложении
RENEW_BEFORE_SECONDS = 6 * 3600  # за сколько до конца обновлять куку
_TIMEOUT = aiohttp.ClientTimeout(total=20)
_PLATFORM_WEB = 2
# Временные ответы Steam: сбой, занят, таймаут, недоступен, слишком часто.
_TRANSIENT = {2, 3, 10, 16, 20, 79, 84}

_state: dict = {}


class LoginError(RuntimeError):
    """Steam отказал: вход отклонён, истёк или отозван."""


class LoginUnavailable(RuntimeError):
    """Steam сейчас не ответил — можно повторить позже."""


def token_expires_at(token: str) -> float | None:
    try:
        body = token.split(".")[1]
        return float(json.loads(base64.urlsafe_b64decode(body + "=" * (-len(body) % 4)))["exp"])
    except (IndexError, ValueError, KeyError, TypeError):
        return None


def _save() -> None:
    tmp = PATH.with_suffix(".tmp")
    tmp.unlink(missing_ok=True)
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as f:
        json.dump(_state, f)
    os.replace(tmp, PATH)


def load() -> bool:
    """Поднять сохранённый вход после перезапуска."""
    try:
        data = json.loads(PATH.read_text(encoding="utf-8"))
        if not data["refresh_token"]:
            return False
    except FileNotFoundError:
        return False
    except (OSError, ValueError, KeyError, TypeError) as e:
        log.error("сохранённый вход в Steam не прочитан: %s", type(e).__name__)
        return False
    _state.clear()
    _state.update(data)
    if _state.get("cookie"):
        steam_client.set_login(_state["cookie"], _state.get("session_id", ""))
    return True


def saved() -> bool:
    return bool(_state.get("refresh_token"))


def account_name() -> str:
    return _state.get("account") or ""


def refresh_expires_at() -> float | None:
    return token_expires_at(_state.get("refresh_token") or "")


def forget() -> None:
    _state.clear()
    PATH.unlink(missing_ok=True)
    steam_client.set_login("", "")


async def _request(method: str, url: str, **kwargs) -> tuple[aiohttp.ClientResponse, bytes]:
    try:
        async with get_session().request(method, url, timeout=_TIMEOUT, allow_redirects=False, **kwargs) as resp:
            body = await resp.read()
    except (aiohttp.ClientError, TimeoutError) as e:
        raise LoginUnavailable(type(e).__name__) from None
    if resp.status == 429 or resp.status >= 500:
        raise LoginUnavailable(f"HTTP {resp.status}")
    if resp.status >= 400:
        raise LoginError(f"HTTP {resp.status}")
    return resp, body


def _json(body: bytes) -> dict:
    try:
        data = json.loads(body)
    except ValueError:
        raise LoginUnavailable("ответ не разобран") from None
    if not isinstance(data, dict):
        raise LoginUnavailable("неожиданный ответ")
    return data


async def _api(method: str, data: dict) -> dict:
    resp, body = await _request("POST", f"{API}{method}/v1/", data=data)
    code = resp.headers.get("x-eresult", "1")
    if code != "1":
        kind = LoginUnavailable if code.isdigit() and int(code) in _TRANSIENT else LoginError
        raise kind(f"код Steam {code}")
    return _json(body).get("response") or {}


@dataclass
class QrLogin:
    client_id: str
    request_id: str
    url: str
    interval: float
    seen: bool = False  # код уже открыли в приложении, ждём нажатия


async def begin() -> QrLogin:
    r = await _api("BeginAuthSessionViaQR", {
        "device_friendly_name": "Dextrade bot", "platform_type": _PLATFORM_WEB, "website_id": "Community",
    })
    try:
        return QrLogin(str(r["client_id"]), r["request_id"], r["challenge_url"], max(float(r.get("interval", 5)), 2))
    except KeyError:
        raise LoginUnavailable("Steam не прислал код входа") from None


async def poll(qr: QrLogin) -> bool:
    """True — вход подтверждён, кука получена и сохранена. Ссылка в qr.url может смениться."""
    r = await _api("PollAuthSessionStatus", {"client_id": qr.client_id, "request_id": qr.request_id})
    if r.get("new_client_id"):
        qr.client_id = str(r["new_client_id"])
    if r.get("new_challenge_url"):
        qr.url = r["new_challenge_url"]
    qr.seen = qr.seen or bool(r.get("had_remote_interaction"))
    token = r.get("refresh_token")
    if not token:
        return False
    fresh = {"refresh_token": token, "account": r.get("account_name", "")}
    # Токен выдаётся один раз, поэтому сетевой сбой после него повторяем здесь.
    for attempt in range(3):
        try:
            fresh.update(await _cookie_from(token))
            break
        except LoginUnavailable:
            if attempt == 2:
                raise
    _apply(fresh)
    return True


def _apply(fresh: dict) -> None:
    _state.clear()
    _state.update(fresh)
    steam_client.set_login(_state["cookie"], _state["session_id"])
    _save()


async def _cookie_from(refresh_token: str) -> dict:
    """Обменять долгий токен на куку steamcommunity.com."""
    session_id = secrets.token_hex(12)
    form = aiohttp.FormData()
    form.add_field("nonce", refresh_token)
    form.add_field("sessionid", session_id)
    form.add_field("redir", f"{COMMUNITY}/login/home/?goto=")
    headers = {"Origin": COMMUNITY, "Referer": f"{COMMUNITY}/"}
    _, body = await _request("POST", FINALIZE_URL, data=form, headers=headers)
    answer = _json(body)
    transfers = answer.get("transfer_info")
    if not transfers:
        code = answer.get("error")
        raise (LoginUnavailable if code in _TRANSIENT else LoginError)(f"код Steam {code}")
    # Ссылку берём только на сам steamcommunity.com: в неё уходит одноразовый ключ.
    target = next((t for t in transfers if str(t.get("url", "")).startswith(f"{COMMUNITY}/")), None)
    if target is None:
        raise LoginUnavailable("в ответе нет steamcommunity.com")
    resp, _ = await _request(
        "POST", target["url"], data={**target.get("params", {}), "steamID": str(answer.get("steamID", ""))},
        headers=headers,
    )
    morsel = resp.cookies.get("steamLoginSecure")
    if morsel is None or not morsel.value or morsel.value == "deleted":
        raise LoginUnavailable("Steam не прислал куку")
    return {"cookie": morsel.value, "session_id": session_id}


async def renew_if_needed(force: bool = False) -> bool:
    """Обновить куку, если ей осталось мало. True — обновили."""
    token = _state.get("refresh_token")
    if not token:
        return False
    expires = steam_client.login_expires_at()
    if not force and expires is not None and expires - time.time() > RENEW_BEFORE_SECONDS:
        return False
    fresh = await _cookie_from(token)
    if _state.get("refresh_token") != token:
        return False  # пока ждали ответа, человек вышел или вошёл заново
    _apply({**_state, **fresh})
    return True


async def accepted() -> bool:
    """Видит ли Steam нас вошедшими. Ответ содержит токен чата — берём только флаг."""
    _, body = await _request("GET", CHECK_URL, headers={"Cookie": steam_client.steam_cookie_header()})
    return bool(_json(body).get("logged_in"))


def qr_png(url: str) -> bytes | None:
    """Картинка с кодом; None — библиотеки нет, останется ссылка."""
    try:
        import segno
    except ImportError:
        log.warning("segno не установлен — QR-картинки не будет, только ссылка")
        return None
    buf = io.BytesIO()
    segno.make(url, error="m").save(buf, kind="png", scale=10, border=4)
    return buf.getvalue()
