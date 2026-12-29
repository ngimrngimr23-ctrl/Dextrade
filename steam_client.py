"""
Работа со Steam Community Market: получение всех листингов по предмету
и разбор цены + стикеров на каждом лоте.

Steam отдаёт данные через публичный (не требующий логина) эндпоинт:
    https://steamcommunity.com/market/listings/730/<market_hash_name>/render/
        ?query=&start=<N>&count=100&country=US&language=english&currency=1

За один запрос отдаёт максимум 100 лотов, поэтому листаем через start.

ЧТО НА САМОМ ДЕЛЕ ЧИНИЛО ПРОБЛЕМУ (не переписывать по памяти — история
разбирательства длинная и большинство "очевидных" гипотез оказались ложными).
Симптом был: /render/ отдаёт HTML-страницу сайта вместо JSON. Причина —
Steam включает бета-версию торговой площадки на аккаунт/сессию, и легаси-
эндпоинт для беты отвечает SSR-страницей. Лечится кукой bMarketOptOut=1
(она не секретная, не привязана к аккаунту и работает даже анонимно,
поэтому шлётся безусловно) плюс AJAX-заголовками штатного фронтенда Steam
и encoded=True на URL. Подробности — коммиты e8ae3fc и 8eaefce.

ВАЖНО: прокси эту проблему НЕ решал. Ни прокси, ни куки сессии, ни
браузерные заголовки, ни прогрев сессии не помогали, пока причина была
определена неверно. Прежняя версия этого докстринга утверждала, что
запросы идут через Cloudflare Worker, "потому что Steam банит датацентровые
IP" — это осталось от той ранней ложной гипотезы и вводило в заблуждение
(в т.ч. при разборе совсем другой задачи по CSFloat). Бан по IP у Steam
здесь подтверждён не был.

STEAM_PROXY_URL (Cloudflare Worker вида https://<имя>.<sub>.workers.dev,
интерфейс: GET /proxy?url=<целевой URL>) остаётся опциональным и по
умолчанию пустым — бот ходит в Steam напрямую. Воркер живой, но в рабочей
конфигурации не используется.

Опционально: куки реальной Steam-сессии (STEAM_LOGIN_SECURE и т.п., см.
steam_cookie_header()) — авторизованные запросы получают заметно более
мягкий рейт-лимит, чем анонимные (так делают открытые Steam-market боты
на GitHub, напр. woctezuma/steam-market). ВАЖНО: куки добавляются в
заголовок запроса, который уходит к STEAM_PROXY_URL, если он задан, — то
есть попадают к твоему Cloudflare Worker, а не напрямую в Steam. Чтобы
куки реально дошли до Steam, Worker должен сам переслать заголовок
Cookie на steamcommunity.com (код воркера не в этом репозитории).
"""

import asyncio
import base64
import contextvars
import heapq
import json
import logging
import envcfg
import os
import re
import time
import urllib.parse
import zlib
from collections import deque
from dataclasses import dataclass, field
from typing import NamedTuple

import aiohttp

import cs_inspect
import steam_fx
import steam_pace
from http_session import get_session
from proxy_pool import ProxyPool, mask as mask_proxy
# Текст исключений отсюда уходит прямо в Telegram, а в него попадает адрес
# прокси ЦЕЛИКОМ — вместе с паролем, он лежит в URL. Ровно так пароль один раз
# и уехал в переписку. Чистка логов этот путь не покрывала: она стоит на
# обработчиках логирования, а сообщение шло мимо них.
from scan_errors import scrub
import yarl

log = logging.getLogger("steam_bot.steam_client")

APP_ID = 730  # CS2 / CS:GO
RENDER_COUNT = 100  # максимум, который отдаёт Steam за раз
DEFAULT_MAX_LISTINGS = 100  # сколько самых дешёвых лотов смотреть у предмета, если не сказано иначе

# --- Рейт-лимит Steam ---------------------------------------------------
# Изначально стояло 4 сек (по опыту сообщества), потом временно подняли до
# 12 — в логах 2026-08-14/15 казалось, что 4-й запрос подряд при 4 сек ловит
# 429. При более внимательном разборе оказалось: в ОБОИХ зафиксированных
# случаях 429 приходил именно на priceoverview/market-search (цена стикера),
# а /render/ (листинги — то, от чего зависит вотчлист) ни разу не подводил,
# даже при паузе всего 4 сек. Цена стикера теперь полностью изолирована от
# живого пути (см. pricing.get_sticker_prices) и имеет свой отдельный
# кулдаун (scope="pricing") — так что 12 сек для листингов были подстраховкой
# от несуществующей для них угрозы. Вернули обратно к 4.
# Ключевое: 429 у Steam это НЕ "подожди секунду", а временный бан IP (по
# отзывам — вплоть до нескольких часов), который ПРОДЛЕВАЕТСЯ каждой новой
# попыткой во время бана. Поэтому ретраить 429 нельзя — этим бот только
# закапывает себя глубже. Вместо ретраев: сразу сдаёмся и ставим кулдаун
# для соответствующей области, в течение которого её не трогаем вообще.
MIN_REQUEST_INTERVAL = 4.0  # секунд между ЛЮБЫМИ двумя запросами к Steam (глобально на весь процесс)

# Пауза для РУЧНОГО скана. Меньше фоновой намеренно: ручной запуск случается
# редко и человек ждёт ответа, тогда как фоновый молотит круглосуточно, и
# именно суммарная нагрузка за час доводит Steam до 429, а не промежуток между
# двумя соседними запросами. Разовый всплеск на пару минут он переносит,
# постоянный поток — нет.
MANUAL_REQUEST_INTERVAL = envcfg.env_float("MANUAL_REQUEST_INTERVAL", 2.0)
COOLDOWN_AFTER_429_SECONDS = 30 * 60  # получили 429 -> не трогаем Steam столько времени
# За сколько секунд подряд идущие 429 считаются ОДНИМ инцидентом и не наращивают
# эскалацию (см. note_steam_429). Параллельные проверки цен успевают собрать
# десяток отказов за секунды — это один залп, а не десять провинностей.
ESCALATION_DEBOUNCE_SECONDS = envcfg.env_float("ESCALATION_DEBOUNCE_SECONDS", 120)
COOLDOWN_MAX_SECONDS = 6 * 60 * 60  # потолок при повторных 429 подряд (бан может быть длинным)
# Сколько спокойных часов после конца кулдауна забывают прошлые 429. Счётчик
# сбрасывается успешным ответом, но в редкую область (pricing) успешных может
# не быть сутками: 2026-11-08 первый за сутки 429 посчитался «5-м подряд» по
# счётчику, оставшемуся с прошлых дней, и получил шесть часов вместо тридцати
# минут.
ESCALATION_FORGET_SECONDS = envcfg.env_float("ESCALATION_FORGET_SECONDS", 6 * 60 * 60)

STEAM_PROXY_URL = os.environ.get("STEAM_PROXY_URL", "").rstrip("/")

# Пул резидентных прокси для Steam — ЗАПАСНОЙ маршрут, не основной.
#
# Живёт здесь, а не в pricing, по двум причинам. Во-первых, pricing импортирует
# steam_client, и обратный импорт замкнул бы круг. Во-вторых, по существу: пул
# нужен обоим потребителям — и ценам, и листингам, — а листинги живут тут.
#
# По умолчанию берётся список CSFloat: заводить вторую переменную ради того же
# набора адресов значит гарантированно однажды получить рассинхрон.
STEAM_POOL = ProxyPool(
    os.environ.get("STEAM_HTTP_PROXY") or os.environ.get("CSFLOAT_HTTP_PROXY", ""),
    name="steam",
)

# Сколько раз сменить адрес, прежде чем признать поражение на одном предмете.
#
# 0 (по умолчанию) означает «по размеру пула, но не больше STEAM_RETRY_HARD_CAP».
# Раньше здесь стояла жёсткая тройка, и она незаметно обесценивала большой пул:
# сколько бы адресов ни добавили, на одном предмете пробовались ровно три, а
# остальные простаивали. Потолок всё же нужен — перебирать полсотни адресов
# ради одного предмета дороже, чем отложить предмет до следующего прогона.
STEAM_RETRY_HARD_CAP = envcfg.env_int("STEAM_RETRY_HARD_CAP", 10)
STEAM_LISTINGS_RETRY = envcfg.env_int("STEAM_LISTINGS_RETRY", 0)


def listings_retry_budget() -> int:
    """Сколько смен адреса позволить на одном предмете — с учётом размера пула."""
    if STEAM_LISTINGS_RETRY > 0:
        return STEAM_LISTINGS_RETRY
    return max(1, min(len(STEAM_POOL), STEAM_RETRY_HARD_CAP))

# На сколько откладывать адрес, получивший 429 на листингах. Коротко: адреса
# резидентные и ротируемые (проверено /proxycheck), поэтому длинный кулдаун
# бьёт по своим — банится IP, а откладывается логин, за которым в следующий
# раз будет уже другой адрес.
LISTINGS_PROXY_COOLDOWN = envcfg.env_int("LISTINGS_PROXY_COOLDOWN", 60)

# Куки реальной Steam-сессии — все опциональны, бот работает и без них
# (просто более анонимно и, судя по опыту, более подвержено рейт-лимитам).
# Достать: залогиниться в steamcommunity.com в браузере -> DevTools ->
# Application/Storage -> Cookies -> steamcommunity.com.
STEAM_LOGIN_SECURE = os.environ.get("STEAM_LOGIN_SECURE", "")
STEAM_SESSION_ID = os.environ.get("STEAM_SESSION_ID", "")
STEAM_BROWSER_ID = os.environ.get("STEAM_BROWSER_ID", "")


class SteamRateLimited(RuntimeError):
    """Steam ответил 429 либо мы сами на кулдауне после недавнего 429."""


# Кулдаун/счётчик 429 подряд — РАЗДЕЛЬНО по областям (scope), не один общий
# на весь процесс. Причина: 2026-08-14/15 дважды подряд (даже после подъёма
# паузы между запросами и часов отдыха) именно priceoverview/market-search
# (цена стикера, pricing.py) сразу ловил 429, тогда как /render/ (листинги,
# от которых зависит весь вотчлист/сканы) — ни разу. Похоже, у Steam это два
# независимых лимита, разной жёсткости. Раньше 429 на ЛЮБОМ из них ставил
# ОДИН общий кулдаун — бан на некритичной цене стикера останавливал заодно и
# критичный сбор листингов. Теперь у каждой области свой кулдаун:
#   "listings" — /render/ (steam_client.fetch_all_listings)
#   "pricing"  — priceoverview/market-search (pricing.py, только фоновый
#                prewarm.py их трогает — см. комментарий в pricing.py)
# throttle_steam_request() (пауза между запросами) — по-прежнему общий на обе
# области: пейсинг сам по себе не был причиной банов, разделять его незачем.
#
# cooldown_until — в epoch-секундах (time.time()), НЕ time.monotonic(): его
# значение сохраняется в постоянное хранилище (storage.py) и должно остаться
# осмысленным после рестарта процесса (Render передеплоивает бота на каждый
# git push, а monotonic() при рестарте обнуляется). Без этого при каждом
# рестарте бот "забывал" бы про ещё не снятый бан Steam, тут же пробовал
# снова и продлевал реальный бан. _last_request_at — просто пейсинг внутри
# одного запуска процесса, ему персистентность не нужна, оставляем monotonic.
_request_lock = asyncio.Lock()
_last_request_at = 0.0
# scope -> {"cooldown_until": float, "consecutive_429": int, "last_429_at": float}
_cooldowns: dict[str, dict] = {}

# Все области, которые ходят в Steam. Нужен явный список: при 429 в одной из них
# остальные надо придержать (Steam банит IP, а не эндпоинт — см. note_steam_429),
# а узнать о ещё не созданных состояниях из _cooldowns нельзя.
KNOWN_SCOPES = ("listings", "pricing", "inventory", "history", "history_auth", "history_api",
                "history_api_cf")

# Области, чей 429 НЕ придерживает остальные (см. _apply_collateral_cooldown).
#
# Общее правило — «бан у Steam по IP, а не по эндпоинту». Но два эндпоинта из
# него выпадают, и оба по одной причине: они режутся несопоставимо жёстче
# /render/, поэтому их 429 ничего не говорит о доступности листингов.
#
#   inventory — 429 прилетает даже на первом запросе за час с датацентрового
#               адреса.
#   pricing   — ровно то, ради чего области вообще разделили: 2026-08-14/15
#               priceoverview ловил 429 сразу, а /render/ в те же часы не
#               подводил ни разу. 2026-08-27 это повторилось буквально в одном
#               логе: все восемь проверок цены получили 429, а вотчлист в тот
#               же час спокойно собирал листинги с HTTP 200.
#
# Третья — страница предмета ради истории продаж (см. steam_history): history
# без логина и history_auth с куки аккаунта. Запрос справочный, и анонимно
# Steam режет его с первого же раза (2026-10-24/25) — останавливать из-за него
# вотчлист нельзя. Туда же history_api — та же история ручкой нового рынка,
# и history_api_cf — она же через Cloudflare Worker.
#
# Без исключения смысл разделения областей терялся: 429 на некритичной проверке
# цены останавливал бы на полчаса критичный сбор листингов — то есть ровно то,
# от чего разделение и спасало.
#
# Обратное направление сохраняется: 429 на листингах придержит и цены, и
# инвентарь, и историю — там посылка про общий бан по IP остаётся в силе.
COLLATERAL_EXEMPT_SCOPES = ("inventory", "pricing", "history", "history_auth", "history_api",
                            "history_api_cf")


def _cooldown_state(scope: str) -> dict:
    return _cooldowns.setdefault(
        scope, {"cooldown_until": 0.0, "consecutive_429": 0, "last_429_at": 0.0}
    )


# --- Диагностика рейт-лимита -------------------------------------------
# Кольцевой журнал моментов ВСЕХ запросов к Steam. Нужен, чтобы при 429 в лог
# попал не просто факт бана, а его "координаты": сколько запросов реально ушло
# за последнюю минуту / 5 / 15 / 60 мин и за сутки, отдельно по области и
# суммарно. Без этого каждый бан остаётся загадкой, а подбор паузы —
# угадыванием (чем мы и занимались 2026-08-14/15, меняя интервал 4 -> 12 -> 4
# по одиночным наблюдениям без данных). Лимиты Steam недокументированы и,
# судя по всему, не сводятся к "N секунд между запросами" — поэтому сначала
# собираем факты, потом решаем.
REQUEST_LOG_WINDOW_SECONDS = 24 * 60 * 60
_PERIODIC_STATS_EVERY = 200  # раз в столько запросов кидаем в лог текущий темп

_request_log: deque[tuple[float, str]] = deque()
_requests_since_stats = 0

_STAT_WINDOWS = (("1мин", 60), ("5мин", 300), ("15мин", 900), ("60мин", 3600), ("24ч", REQUEST_LOG_WINDOW_SECONDS))


# Сколько запросов ушло к Steam за всё время жизни процесса, по областям.
# Отдельно от _request_log: тот скользящий и обрезается по окну, а профайлеру
# нужна монотонная величина, которую можно снять до прогона и после и вычесть.
_request_totals: dict[str, int] = {}

# Сколько раз пришлось сменить адрес из-за 429 и повторить ту же страницу.
# Считается отдельно от запросов: такой повтор стоит вдвойне — и лишний запрос,
# и выбитый из пула на LISTINGS_PROXY_COOLDOWN адрес, из-за чего у оставшихся
# полос растёт нагрузка и вероятность следующего 429.
_retry_totals: dict[str, int] = {}


def request_totals() -> dict[str, int]:
    """Накопленное число запросов по областям. Только растёт, не обнуляется."""
    return dict(_request_totals)


def retry_totals() -> dict[str, int]:
    """Накопленное число повторов по причинам. Только растёт."""
    return dict(_retry_totals)


def note_retry(reason: str) -> None:
    _retry_totals[reason] = _retry_totals.get(reason, 0) + 1


def _record_steam_request(scope: str) -> None:
    global _requests_since_stats

    _request_totals[scope] = _request_totals.get(scope, 0) + 1

    now = time.time()
    _request_log.append((now, scope))
    cutoff = now - REQUEST_LOG_WINDOW_SECONDS
    while _request_log and _request_log[0][0] < cutoff:
        _request_log.popleft()

    _requests_since_stats += 1
    if _requests_since_stats >= _PERIODIC_STATS_EVERY:
        _requests_since_stats = 0
        log.info("Темп запросов к Steam: %s", _format_counts(request_counts()))


def request_counts(scope: str | None = None) -> dict[str, int]:
    """Сколько запросов ушло за скользящие окна — всего либо только по одной области."""
    now = time.time()
    return {
        label: sum(
            1 for ts, sc in _request_log if ts >= now - seconds and (scope is None or sc == scope)
        )
        for label, seconds in _STAT_WINDOWS
    }


def _format_counts(counts: dict[str, int]) -> str:
    return ", ".join(f"{label}={n}" for label, n in counts.items())


def _log_429_diagnostics(scope: str, headers: dict | None) -> None:
    """
    Полный слепок обстоятельств бана — то, ради чего заведён журнал запросов.
    Логируем и заголовки ответа: Steam может прислать Retry-After или что-то
    из X-RateLimit-*, и это единственный источник, где лимит назван явно.
    """
    state = _cooldown_state(scope)
    last_429 = state.get("last_429_at") or 0.0
    since_last = f"{(time.time() - last_429) / 60:.1f} мин назад" if last_429 else "впервые с рестарта"

    log.warning(
        "ДИАГНОСТИКА 429 [%s]: запросов этой области — %s | всех областей — %s | "
        "прошлый 429 в этой области: %s | текущая пауза между запросами: %.0f сек",
        scope,
        _format_counts(request_counts(scope)),
        _format_counts(request_counts()),
        since_last,
        MIN_REQUEST_INTERVAL,
    )

    if headers:
        retry_after = next((v for k, v in headers.items() if k.lower() == "retry-after"), None)
        if retry_after:
            log.warning("ДИАГНОСТИКА 429 [%s]: Steam прислал Retry-After=%s", scope, retry_after)
        log.warning(
            "ДИАГНОСТИКА 429 [%s]: заголовки ответа: %s",
            scope, {k: v for k, v in headers.items()},
        )
    else:
        log.warning("ДИАГНОСТИКА 429 [%s]: заголовки ответа не переданы вызывающим кодом", scope)


def steam_cooldown_remaining(scope: str = "listings") -> float:
    """Сколько секунд ещё нельзя трогать Steam в этой области (0, если можно)."""
    return max(0.0, _cooldown_state(scope)["cooldown_until"] - time.time())


async def _persist_cooldown(scope: str) -> None:
    from storage import set_steam_cooldown  # локальный импорт — storage не обязателен для остального модуля

    state = _cooldown_state(scope)
    try:
        await set_steam_cooldown(scope, state["cooldown_until"], state["consecutive_429"])
    except Exception:
        log.exception("не смог сохранить кулдаун Steam (%s) в постоянное хранилище", scope)


async def load_persisted_cooldown() -> None:
    """
    Восстанавливает кулдаун/счётчик 429 подряд (по каждой области) после
    рестарта процесса. Вызывать один раз при старте бота, до первого
    обращения к Steam.
    """
    from storage import get_steam_cooldown, steam_cooldown_owner

    for scope in KNOWN_SCOPES:
        try:
            persisted = await get_steam_cooldown(scope)
        except Exception:
            log.exception("не смог загрузить сохранённый кулдаун Steam (%s)", scope)
            continue
        if not persisted:
            continue
        owner = steam_cooldown_owner()
        if persisted.get("owner") != owner:
            # Пауза чужого адреса (другой копии бота или старой записи без
            # метки) — нашему IP она ничего не говорит.
            if (persisted.get("cooldown_until") or 0) > time.time():
                log.info("Steam (%s): пауза в базе от копии %s — у этой копии (%s) другой "
                         "адрес, не наследую", scope, persisted.get("owner") or "без метки", owner)
            continue
        state = _cooldown_state(scope)
        state["cooldown_until"] = persisted.get("cooldown_until", 0.0)
        state["consecutive_429"] = persisted.get("consecutive_429", 0)
        remaining = steam_cooldown_remaining(scope)
        if remaining > 0:
            log.warning(
                "Восстановлен кулдаун Steam (%s) после рестарта процесса: ещё %.0f мин (%s-й 429 подряд)",
                scope, remaining / 60, state["consecutive_429"],
            )


async def reset_cooldown(scope: str) -> float:
    """
    Снять кулдаун области вручную и обнулить её счётчик 429 подряд.
    Возвращает, сколько оставалось до снятия (0 — кулдауна не было).

    Зачем ручка. Кулдаун при повторных 429 растёт до шести часов и переживает
    передеплой, так что без неё проверка правки упирается не в результат
    правки, а в ожидание таймера, который к ней отношения не имеет. Ровно в это
    и упёрлись 2026-08-27: залп запросов загнал pricing на 360 минут, залп
    починили, а проверить починку стало нечем — /arbreset снимал только кулдаун
    CSFloat и до областей Steam не дотягивался.
    """
    state = _cooldown_state(scope)
    remaining = steam_cooldown_remaining(scope)
    state["cooldown_until"] = 0.0
    state["consecutive_429"] = 0
    await _persist_cooldown(scope)
    log.info("Steam (%s): кулдаун сброшен вручную (оставалось %.0f мин)", scope, remaining / 60)
    return remaining


async def note_steam_429(
    scope: str = "listings", headers: dict | None = None, *, escalate: bool = True,
    via_proxy: bool = False, base: float | None = None,
) -> float:
    """
    Зафиксировать 429 в указанной области. Возвращает длину кулдауна для неё.
    headers — заголовки ответа Steam, попадают в диагностический слепок.

    ВАЖНО про области: разделение на "listings" и "pricing" — НАША выдумка,
    Steam её не соблюдает. Он банит IP целиком, независимо от того, на какой
    эндпоинт пришёл запрос. Раньше кулдаун ставился только своей области, и
    это было видно в логах как абсурд: prewarm заваливал pricing, Steam банил
    IP, а вотчлист следом делал СВОЙ ПЕРВЫЙ запрос за весь процесс и мгновенно
    получал 429 — диагностика показывала "запросов этой области 24ч=1". То есть
    listings не заработал бан, а унаследовал чужой, но всё равно наращивал себе
    счётчик и удваивал кулдаун, а сама попытка ещё и продлевала реальный бан.

    Поэтому остальным областям ставится "сопутствующий" кулдаун — базовый
    COOLDOWN_AFTER_429_SECONDS, БЕЗ роста и БЕЗ увеличения их счётчика: они ни
    в чём не виноваты, наказывать их эскалацией не за что, но и лезть на
    забаненный IP им нельзя.
    """
    state = _cooldown_state(scope)

    # 429 пришёл через ПРОКСИ — это отказ чужому адресу (у ротируемого прокси
    # он новый на каждый запрос), а не бан нашего. Наш прямой адрес он не
    # характеризует: лестницу пауз не наращиваем и остальные области не
    # придерживаем. 2026-12-20 один 429 через прокси на листингах остановил на
    # полчаса цены, инвентарь и историю, а одиночный 429 priceoverview через
    # прокси стал «третьим подряд» и дал паузу 120 мин.
    if via_proxy:
        escalate = False

    # Эскалация — не чаще раза в ESCALATION_DEBOUNCE_SECONDS.
    #
    # Удвоение рассчитано на «инцидент раз в час»: словили бан, отдохнули,
    # словили снова — значит пауза мала, удваиваем. Но 2026-08-27 в область
    # pricing прилетело ВОСЕМЬ 429 за десять секунд (по одному на каждого
    # кандидата арбитража, у которого кончились маршруты), счётчик прыгнул с 8
    # до 16, и кулдаун улетел в потолок — шесть часов, заодно похоронив prewarm.
    # Это был один инцидент, а не восемь: наказывать за него восьмикратной
    # эскалацией бессмысленно.
    #
    # Кулдаун при этом ставится в любом случае — гасится только РОСТ.
    # escalate=False — когда до Steam мы вообще не дошли и он ничего не
    # отвечал. Так бывает, если запрос не пропустил ПРОКСИ-СЕРВИС (403 на
    # CONNECT): пауза нужна, а наращивать счётчик не за что — это ровно та же
    # ошибка, что описана выше про чужой бан, только источник другой. Без
    # этого флага каждая попытка прогона при сломанном прокси-аккаунте
    # увеличивала счётчик, и кулдаун за несколько заходов уезжал в потолок:
    # человек ждал часами, а пауза росла быстрее, чем он ждал.
    since_last = time.time() - state["last_429_at"]
    burst = state["last_429_at"] > 0 and since_last < ESCALATION_DEBOUNCE_SECONDS
    quiet = time.time() - state["cooldown_until"]
    if (not burst and state["cooldown_until"] > 0
            and quiet > ESCALATION_FORGET_SECONDS and state["consecutive_429"]):
        log.info(
            "Steam (%s): с конца прошлого кулдауна %.0f ч без 429 — счётчик %s "
            "подряд обнуляю", scope, quiet / 3600, state["consecutive_429"],
        )
        state["consecutive_429"] = 0
    if not burst and escalate:
        state["consecutive_429"] += 1
    # max(1, ...) обязателен. Счётчик бывает нулевым — после ручного /reset или
    # когда залп подряд идущих 429 подавил рост, — и тогда 2 ** (0 - 1) даёт
    # одну вторую, то есть базовый кулдаун УПОЛОВИНИВАЛСЯ ровно в тот момент,
    # когда бан у Steam точно есть. В логе 20:47:12 это выглядело как «вернул
    # 429 (0-й подряд)» и пауза 15 минут вместо тридцати.
    steps = max(1, state["consecutive_429"])
    base = base or COOLDOWN_AFTER_429_SECONDS
    seconds = min(base * (2 ** (steps - 1)), COOLDOWN_MAX_SECONDS)
    log.warning(
        "Steam (%s) вернул 429 (%s-й подряд%s) — кулдаун на %.0f мин для этой области",
        scope, steps,
        f", залп: {since_last:.0f} с с прошлого, эскалацию не наращиваю" if burst else "",
        seconds / 60,
    )
    # Слепок снимаем ДО обновления last_429_at, чтобы в нём было видно, сколько
    # времени прошло с ПРОШЛОГО бана, а не ноль.
    _log_429_diagnostics(scope, headers)

    state["cooldown_until"] = max(state["cooldown_until"], time.time() + seconds)
    state["last_429_at"] = time.time()
    await _persist_cooldown(scope)

    if via_proxy:
        log.info("Steam (%s): 429 был через прокси — остальные области не придерживаю", scope)
    else:
        await _apply_collateral_cooldown(scope, base)
    return seconds


async def _apply_collateral_cooldown(banned_scope: str, seconds: float) -> None:
    """
    Придержать остальные области после 429 — бан у Steam по IP, а не по эндпоинту.
    Счётчик 429 подряд им НЕ трогаем: он отражает "сколько раз эта область
    провинилась", а она не провинилась.

    Исключение — COLLATERAL_EXEMPT_SCOPES: у /inventory/ лимит настолько
    жёстче остальных, что его 429 ничего не говорит про доступность прочих
    эндпоинтов, и тормозить из-за него весь бот неправильно.
    """
    if banned_scope in COLLATERAL_EXEMPT_SCOPES:
        log.info(
            "Steam: 429 в области %s остальных не придерживает — у этого эндпоинта "
            "свой, гораздо более жёсткий лимит",
            banned_scope,
        )
        return

    until = time.time() + seconds
    for other in KNOWN_SCOPES:
        if other == banned_scope:
            continue
        other_state = _cooldown_state(other)
        if other_state["cooldown_until"] >= until:
            continue  # там уже стоит кулдаун подлиннее — не укорачиваем
        other_state["cooldown_until"] = until
        log.warning(
            "Steam: область %s придержана на %.0f мин заодно с %s — бан у Steam по IP, "
            "а не по эндпоинту",
            other, seconds / 60, banned_scope,
        )
        await _persist_cooldown(other)


async def note_steam_ok(scope: str = "listings") -> None:
    """Успешный ответ в указанной области — сбрасываем счётчик 429 подряд для неё."""
    state = _cooldown_state(scope)
    if state["consecutive_429"] != 0:
        state["consecutive_429"] = 0
        await _persist_cooldown(scope)


def listings_doubtful() -> bool:
    """Последний прямой запрос лотов закончился отказом, успешного после него не было."""
    return _cooldown_state("listings")["consecutive_429"] > 0


def blocking_cooldown(scope: str = "listings") -> float:
    """
    Сколько ещё ждать, если ждать действительно нужно. 0 — можно работать.

    Отличается от steam_cooldown_remaining тем, что учитывает пул: кулдаун
    ставится на ПРЯМОЙ адрес, а при свободном прокси запрос уйдёт с него, и
    отменять из-за этого весь прогон незачем.

    Без этой разницы получалась нелепость: мы научили скан переходить на прокси
    при 429, но проверка стояла ДО запроса и отменяла прогон целиком — бот
    писал «Steam на кулдауне, прогоны будут пропускаться», имея наготове семь
    рабочих адресов.
    """
    remaining = steam_cooldown_remaining(scope)
    if remaining <= 0:
        return 0.0
    if STEAM_POOL.trusted():
        return 0.0
    return remaining


def raise_if_cooling_down(scope: str = "listings") -> None:
    remaining = blocking_cooldown(scope)
    if remaining > 0:
        raise SteamRateLimited(
            f"Steam недавно ответил 429 (это временный бан IP, который продлевается "
            f"от новых попыток), поэтому запросы к нему приостановлены ещё на "
            f"{remaining / 60:.0f} мин. Попробуй после этого."
        )


class _LaneGate:
    """
    Замок полосы с приоритетом: ждущие с приоритетом проходят раньше
    остальных, внутри одного приоритета — по очереди прихода.

    Зачем. Обычный asyncio.Lock — строгая очередь. Без прокси полоса одна, и
    /scanall (сотни предметов, ~40 минут) держал в ней своих воркеров: любая
    команда, которой нужен Steam, вставала за ними в хвост. Теперь запрос
    команды, которую человек запустил и ждёт, идёт следующим. Паузу между
    запросами это не сокращает: Steam видит те же 4 секунды, меняется только
    порядок.
    """

    def __init__(self) -> None:
        self._busy = False
        self._waiters: list = []  # куча (приоритет, номер, future)
        self._seq = 0

    def locked(self) -> bool:
        return self._busy

    async def acquire(self, rank: int) -> None:
        if not self._busy and not self._waiters:
            self._busy = True
            return
        fut = asyncio.get_running_loop().create_future()
        self._seq += 1
        heapq.heappush(self._waiters, (rank, self._seq, fut))
        try:
            await fut
        except asyncio.CancelledError:
            # Отменили уже после того, как замок нам передали, — отдаём дальше.
            # Отменённый до передачи future release() пропустит сам.
            if fut.done() and not fut.cancelled():
                self.release()
            raise

    def release(self) -> None:
        while self._waiters:
            _, _, fut = heapq.heappop(self._waiters)
            if not fut.done():
                fut.set_result(None)  # замок переходит к нему, _busy остаётся
                return
        self._busy = False


# Приоритет запросов текущей задачи: True — команда, которую человек ждёт.
# Задаётся обёрткой обработчиков в bot.py; фоновые джобы и /scanall идут без
# него. Каждый апдейт Telegram — своя задача, так что значение не протекает.
_steam_priority: contextvars.ContextVar[bool] = contextvars.ContextVar(
    "steam_priority", default=False,
)


def set_steam_priority(enabled: bool) -> contextvars.Token:
    """Включить/выключить приоритет для текущей задачи (и создаваемых из неё)."""
    return _steam_priority.set(enabled)


def reset_steam_priority(token: contextvars.Token) -> None:
    _steam_priority.reset(token)


_lane_locks: dict[str, _LaneGate] = {}
_lane_last: dict[str, float] = {}

# Сколько секунд суммарно простояли в паузе троттлинга с прошлого замера.
# Нужно, чтобы в итогах прогона отличать «ждали Steam по нашему же расписанию»
# от «Steam долго отвечал» — без этого разделения непонятно, что оптимизировать.
_throttle_wait_seconds = 0.0

# И отдельно — сколько простояли в ОЧЕРЕДИ на лок полосы, ещё не начав отсчёт
# паузы. Это не то же самое: пауза лечится расписанием, очередь — числом полос.
_lock_wait_seconds = 0.0

# Сколько запросов ушло по каждой полосе. Нужно, чтобы отчёт показывал полосы
# РЕАЛЬНО задействованные, а не размер пула: на счастливом пути всё идёт
# прямым адресом, и «48 адресов» в отчёте означало ровно одну работающую полосу.
_lane_requests: dict[str, int] = {}


def take_throttle_wait() -> float:
    """Суммарная пауза троттлинга с прошлого вызова, в секундах (счётчик обнуляется)."""
    global _throttle_wait_seconds
    value = _throttle_wait_seconds
    _throttle_wait_seconds = 0.0
    return value


def take_lock_wait() -> float:
    """Суммарное ожидание лока полосы с прошлого вызова (счётчик обнуляется)."""
    global _lock_wait_seconds
    value = _lock_wait_seconds
    _lock_wait_seconds = 0.0
    return value


def lane_totals() -> dict[str, int]:
    """Накопленное число запросов по полосам. Только растёт."""
    return dict(_lane_requests)


async def throttle_steam_request(
    scope: str = "listings", lane: str = "", interval: float | None = None
) -> None:
    """
    Держит паузу MIN_REQUEST_INTERVAL между запросами к Steam и попутно
    отмечает запрос в журнале (см. _record_steam_request) — через эту функцию
    проходит КАЖДЫЙ запрос к Steam, так что журнал полон по построению и не
    зависит от того, не забыл ли вызывающий код что-то учесть.

    lane — по какому исходящему адресу считать паузу. Пусто (по умолчанию) —
    общая очередь на весь процесс, как было всегда.

    Зачем разделять: Steam банит ПО АДРЕСУ, а не по аккаунту в целом. Пока
    очередь была одна на процесс, пул прокси не давал никакого выигрыша в
    скорости — сколько бы адресов ни было, запросы всё равно выстраивались
    друг за другом по 4 секунды. С поадресной паузой N адресов дают N полос.

    ВАЖНО для конвейера (bot._run_watchlist_scan): пауза отсчитывается от
    момента ОТПРАВКИ предыдущего запроса, а не от получения ответа — отметка
    _lane_last ставится здесь, до того как вызывающий код уйдёт в session.get.
    Поэтому несколько предметов можно обрабатывать параллельно, и Steam всё
    равно увидит ровно один запрос в interval секунд: лишние просто подождут
    на этом локе. Параллельность убирает простой (разбор ответа, походы в
    Upstash), но НЕ повышает нагрузку на Steam.
    """
    global _last_request_at, _throttle_wait_seconds, _lock_wait_seconds
    lock = _lane_locks.get(lane)
    if lock is None:
        lock = _lane_locks[lane] = _LaneGate()

    # Ожидание САМОГО лока меряем отдельно от паузы. Разница принципиальная:
    # пауза — это наше расписание, а очередь на локе — это «полос меньше, чем
    # воркеров». Пока их складывали, очередь на локе попадала в графу «сеть», и
    # отчёт показывал 11.8 секунды сетевой задержки там, где большую часть
    # составляло стояние за другими воркерами на одной полосе.
    waiting_since = time.monotonic()
    await lock.acquire(0 if _steam_priority.get() else 1)
    try:
        _lock_wait_seconds += time.monotonic() - waiting_since
        gap = MIN_REQUEST_INTERVAL if interval is None else interval
        wait = gap - (time.monotonic() - _lane_last.get(lane, 0.0))
        if wait > 0:
            _throttle_wait_seconds += wait
            await asyncio.sleep(wait)
        now = time.monotonic()
        _lane_last[lane] = now
        _lane_requests[lane] = _lane_requests.get(lane, 0) + 1
        if not lane:
            _last_request_at = now
        _record_steam_request(scope)
    finally:
        lock.release()


def set_login(login_secure: str, session_id: str) -> None:
    """Подставить куку входа на ходу (steam_login.py: вход по QR и продление)."""
    global STEAM_LOGIN_SECURE, STEAM_SESSION_ID
    STEAM_LOGIN_SECURE = login_secure
    STEAM_SESSION_ID = session_id


def login_expires_at() -> float | None:
    """До какого момента действует STEAM_LOGIN_SECURE; None — куки нет или срок не прочитан."""
    try:
        token = urllib.parse.unquote(STEAM_LOGIN_SECURE).split("||", 1)[1]
        body = token.split(".")[1]
        return float(json.loads(base64.urlsafe_b64decode(body + "=" * (-len(body) % 4)))["exp"])
    except (IndexError, ValueError, KeyError, TypeError):
        return None


def login_active() -> bool:
    """Кука входа задана и не просрочена (нечитаемый срок считаем годным)."""
    if not STEAM_LOGIN_SECURE:
        return False
    expires = login_expires_at()
    return expires is None or expires > time.time()


def login_status() -> str:
    if not STEAM_LOGIN_SECURE:
        return "куки аккаунта Steam нет"
    expires = login_expires_at()
    if expires is None:
        return "кука аккаунта Steam задана, но срок в ней не читается — проверь, что она скопирована целиком"
    left = (expires - time.time()) / 3600
    return f"кука аккаунта Steam действует ещё {left:.0f} ч" if left > 0 else "кука аккаунта Steam просрочена, её пора обновить"


def steam_cookie_header() -> str:
    """
    Собирает Cookie-заголовок для запросов к Steam.

    bMarketOptOut=1 — не секретная, не привязанная к аккаунту кука "выход из
    бета-теста торговой площадки" (проверено вручную: без неё легаси-эндпоинт
    /render/ отдаёт HTML новой торговой площадки вместо JSON, даже у анонимной
    сессии без логина). Шлём её всегда, безусловно.
    """
    parts = ["bMarketOptOut=1"]
    if login_active():
        parts.append(f"steamLoginSecure={STEAM_LOGIN_SECURE}")
    if STEAM_SESSION_ID:
        parts.append(f"sessionid={STEAM_SESSION_ID}")
    if STEAM_BROWSER_ID:
        parts.append(f"browserid={STEAM_BROWSER_ID}")
    return "; ".join(parts)


@dataclass
class Listing:
    price: float
    stickers: list[str] = field(default_factory=list)  # человекочитаемые имена стикеров
    inspect_link: str | None = None  # steam://...csgo_econ_action_preview... — конкретно этот экземпляр
    # Износ каждой наклейки (0 — целая, 1 — стёрта) в порядке stickers — из
    # inspect-ссылки, локально (cs_inspect.sticker_wears). None — неизвестен:
    # старая ссылка или число наклеек в ней не сошлось со страницей.
    sticker_wear: list[float] | None = None
    listing_id: str | None = None  # номер лота на маркете
    # Цена как пришла: в сотых долях валюты Steam (price — всегда доллары).
    native_cents: int = 0
    currency: int = 1


def market_hash_name_from_url(url: str) -> str:
    """
    Из ссылки на лот/список лотов вида
    https://steamcommunity.com/market/listings/730/AK-47%20%7C%20Slate%20%28Field-Tested%29
    достаём market_hash_name в исходном (не url-encoded) виде.
    """
    parsed = urllib.parse.urlparse(url)
    parts = parsed.path.rstrip("/").split("/")
    # .../market/listings/730/<n>
    name_encoded = parts[-1]
    return urllib.parse.unquote(name_encoded)


def render_url(market_hash_name: str, start: int) -> str:
    encoded = urllib.parse.quote(market_hash_name, safe="")
    return (
        f"https://steamcommunity.com/market/listings/{APP_ID}/{encoded}/render/"
        f"?query=&start={start}&count={RENDER_COUNT}&country=US&language=english&currency=1"
    )


def listings_api_url(market_hash_name: str, start: int) -> str:
    """
    Запрос порции лотов, которым пользуется сама страница нового маркета. Логин и
    куки не нужны. disableGrouping обязателен: без него Steam ждёт вместо
    названия код группы и отвечает пустым списком (проверено 2026-12-28).
    """
    query = [{
        "appid": APP_ID, "strItemName": market_hash_name, "start": start,
        "disableGrouping": True, "filters": {}, "accessoryFilters": {}, "propertyFilters": {},
    }]
    return _market_query_url("actions", "QueryListingsForItem", query)


def _market_query_url(path: str, method: str, args: list) -> str:
    packed = urllib.parse.quote(json.dumps(args, ensure_ascii=False, separators=(",", ":")), safe="")
    return f"https://steamcommunity.com/market/{path}?q={method}&qp={packed}"


# Так страница помечает свои запросы данных; без пометки отвечает так же.
# User-Agent — настоящая подпись нашей библиотеки, не «Mozilla/5.0»: на неё и на
# подпись браузера ручка лотов и истории сразу отвечает 429, хотя с того же адреса
# тот же запрос с подписью aiohttp проходит (проверено по кругу 2026-12-28).
MARKET_UA = aiohttp.http.SERVER_SOFTWARE
_MARKET_HEADERS = {
    "User-Agent": MARKET_UA, "x-valve-request-type": "queryAction", "Accept": "application/json",
}


def _build_request(steam_url: str) -> tuple[str, dict | None]:
    """
    Если задан STEAM_PROXY_URL — идём в Steam через Cloudflare Worker (не
    забаненный IP), передавая настоящий steam_url как query-параметр.
    Иначе (по умолчанию) — прямой запрос, как раньше.
    render_url() всегда возвращает исходную steam-ссылку — она же уходит в
    сообщения бота (open in browser и т.п.), прокси используется только
    для самого HTTP-запроса.

    ВАЖНО: steam_url НЕ кодируем вручную (urllib.parse.quote) — если
    передать его как уже закодированную строку внутри итогового URL,
    aiohttp/yarl при парсинге этой строки ЗАНОВО кодирует query-часть,
    что даёт двойное кодирование (%20 -> %2520 и т.п.) и ломает прокси.
    Вместо этого отдаём steam_url отдельным параметром через params= —
    так aiohttp кодирует его ровно один раз, корректно.
    """
    if not STEAM_PROXY_URL:
        # encoded=True — иначе yarl "нормализует" уже закодированный путь и
        # раскодирует %28/%29 обратно в (), т.е. в Steam уйдёт не байт-в-байт
        # тот же путь, что открывает браузер.
        return yarl.URL(steam_url, encoded=True), None
    return f"{STEAM_PROXY_URL}/proxy", {"url": steam_url}


# Регэксп ищет цену первого блока (это как раз "их" цена продажи с учётом комиссии)
PRICE_RE = re.compile(r'\$([\d,]+\.\d+)')

# Стикеры зашиты в src картинки: .../stickers/<collection>/<code>.<hash>.png
STICKER_RE = re.compile(r'stickers/([^/]+)/([a-zA-Z0-9_\-]+)\.[a-f0-9]{20,}\.png')

# Инспект-ссылка конкретного экземпляра предмета (float/паттерн/стикеры именно
# этого лота). Это НЕ ссылка на покупку — Steam не даёт публичных ссылок на
# покупку конкретного лота — но это единственный способ однозначно привязать
# ссылку к конкретному офферу, а не к предмету вообще.
INSPECT_RE = re.compile(r'''href=["'](steam://[^"']*csgo_econ_action_preview[^"']*)["']''')


def _sticker_code_to_display(collection: str, code: str) -> str:
    """
    Грубое человекочитаемое представление кода стикера для дальнейшего поиска цены.
    Это НЕ точное имя в Steam Market (Steam использует "Sticker | Name (Finish) | Event"),
    поэтому в pricing.py делаем поиск по нескольким вариантам названия.
    Здесь просто нормализуем то, что можем достать из имени файла.
    """
    return f"{collection}:{code}"


def item_page_url(market_hash_name: str) -> str:
    """Обычная (не /render/) страница предмета на Steam Market."""
    return f"https://steamcommunity.com/market/listings/{APP_ID}/{urllib.parse.quote(market_hash_name, safe='')}"


_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/128.0.0.0 Safari/537.36"
)
_UA_HINTS = {
    "sec-ch-ua": '"Chromium";v="128", "Not;A=Brand";v="24", "Google Chrome";v="128"',
    "sec-ch-ua-mobile": "?0",
    "sec-ch-ua-platform": '"Windows"',
}


# Просить ли лоты со входом в аккаунт. Меняет probe_listings: со входом и без
# него Steam может считать лимит отдельно. По умолчанию без входа: 2026-12-28 со
# входом был отказ, а через час без входа лоты пошли.
listings_login = False
PROBE_PAUSE_SECONDS = 45 * 60


async def probe_listings(market_hash_name: str, login: bool) -> bool:
    """
    Один прямой запрос лотов во время паузы: отпустил ли Steam. Открылось — пауза
    снимается, и дальше лоты просим тем же способом. Отказ — ждём следующей пробы.
    """
    global listings_login
    headers = {**_MARKET_HEADERS, "Cookie": steam_cookie_header()} if login else _MARKET_HEADERS
    url, params = _build_request(listings_api_url(market_hash_name, 0))
    await throttle_steam_request(scope="listings", lane="")
    try:
        async with get_session().get(
            url, params=params, headers=headers, timeout=aiohttp.ClientTimeout(total=20),
        ) as resp:
            status = resp.status
            await resp.read()
    except (aiohttp.ClientError, TimeoutError) as e:
        log.info("проба лотов: %s", type(e).__name__)
        return False
    log.info("проба лотов %s: HTTP %d", "со входом" if login else "без входа", status)
    if status != 200:
        if status == 429:
            # До следующей пробы молчим: иначе через минуты кончалась пауза и
            # скан спрашивал ещё раз (2026-12-29: отказы в 16:36 и в 16:42).
            state = _cooldown_state("listings")
            state["cooldown_until"] = max(state["cooldown_until"], time.time() + PROBE_PAUSE_SECONDS)
            await _persist_cooldown("listings")
        return False
    listings_login = login
    steam_pace.note_ok()
    await reset_cooldown("listings")
    return True


async def fetch_all_listings(
    market_hash_name: str,
    max_listings: int | None = DEFAULT_MAX_LISTINGS,
    request_interval: float | None = None,
    *,
    start_at: int = 0,
    on_page=None,
) -> list[Listing]:
    """
    Тянем порции лотов предмета (QueryListingsForItem нового маркета): цена,
    наклейки, их износ, инспект-ссылка.

    start_at — с какого по счёту лота начать; max_listings — сколько лотов взять.
    on_page(новые лоты, есть ли ещё, строк в порции) — вызывается после каждой порции: если
    следующая упадёт, вызывающий уже знает, что успели посмотреть.

    Steam отдаёт лоты отсортированными от дешёвых к дорогим, поэтому первые
    max_listings уже покрывают все реалистичные офферы — дальше идут лоты
    дороже, которые почти никогда не выгодны. max_listings=None — собрать
    вообще всё (может быть много страниц на популярных предметах).
    """
    listings: list[Listing] = []
    seen_ids: set[str] = set()

    raise_if_cooling_down()
    await steam_fx.ensure_rates()

    # Сессия общая на процесс (см. http_session), своя тут больше не поднимается.
    # Раньше на каждый предмет заводилось новое TCP+TLS соединение к
    # steamcommunity.com — два лишних round-trip'а перед каждым запросом, и
    # так 110 раз за прогон. Теперь соединение переиспользуется.
    session = get_session()
    # Прогревочного захода на страницу предмета здесь больше нет: он был
    # добавлен под гипотезу "первый запрос холодной сессии отдаёт HTML",
    # которая не подтвердилась (настоящей причиной был bMarketOptOut=1).
    # А лишний запрос на каждый предмет — прямой путь к 429.
    # route = None означает прямой запрос с адреса Render. На прокси
    # переходим ТОЛЬКО после 429 — прямой маршрут бесплатен, и тратить
    # платный трафик, пока он работает, незачем.
    # Если прямой адрес уже на кулдауне — начинаем сразу с прокси, а не
    # пробуем его «на всякий случай». Каждый такой запрос гарантированно
    # получит 429 и ПРОДЛИТ реальный бан, то есть навредит дважды: и время
    # потеряем, и выход из бана отодвинем.
    route = None
    if steam_cooldown_remaining("listings") > 0:
        route = STEAM_POOL.next()
        if route:
            log.info(
                "fetch_all_listings: прямой адрес на кулдауне — начинаю сразу с %s",
                mask_proxy(route),
            )
    attempts_left = listings_retry_budget()
    # Был ли в этом вызове НАСТОЯЩИЙ отказ Steam. Нужен для честного текста в
    # конце: если на прокси мы ушли из-за 429, винить в провале одни прокси —
    # значит скрыть первопричину. Именно на этом человек и споткнулся: бот
    # писал «Steam тут ни при чём» через четыре секунды после его 429.
    steam_refused = steam_cooldown_remaining("listings") > 0
    # Поставили ли уже паузу прямому адресу в этом вызове (см. ветку 429).
    direct_noted = False
    start = start_at
    more = True
    while more and (max_listings is None or start - start_at < max_listings):
        final_url, params = _build_request(listings_api_url(market_hash_name, start))
        # Куки аккаунта — только с прямого адреса: один логин, гуляющий по адресам
        # прокси, выглядит как кража сессии.
        headers = _MARKET_HEADERS
        if route is None and listings_login and login_active():
            headers = {**headers, "Cookie": steam_cookie_header()}

        await throttle_steam_request(scope="listings", lane=route or "", interval=request_interval)

        # Пока мы стояли в очереди на паузу, СОСЕДНИЙ воркер мог получить 429 и
        # поставить кулдаун. Проверка в начале fetch_all_listings этого уже не
        # ловит: четыре воркера уходят в сеть одновременно, первый получает
        # бан, а остальные три успели пройти проверку до него.
        #
        # В проде 20:47:12-20:47:24 это выглядело так: четыре 429 подряд по
        # одному и тому же прямому адресу за двенадцать секунд. Каждый из них
        # продлевал НАСТОЯЩИЙ бан у Steam и заново придерживал области pricing
        # и inventory — то есть три запроса из четырёх были чистым вредом.
        if route is None and steam_cooldown_remaining("listings") > 0 and attempts_left > 0:
            alt = STEAM_POOL.next()
            if alt:
                attempts_left -= 1
                route = alt
                log.info(
                    "fetch_all_listings: пока ждали паузу, прямой адрес забанили — "
                    "ухожу на %s, не добивая его", mask_proxy(alt),
                )
                continue
            steam_refused = True
            raise SteamRateLimited(
                f"Прямой адрес забанен соседним запросом, пока этот ждал паузу, "
                f"а свободных прокси нет ({STEAM_POOL.describe()}). "
                f"Повторно бить в забаненный адрес не буду — это продлевает бан."
            )

        resp_ctx = session.get(final_url, params=params, headers=headers, proxy=route)
        try:
            resp = await resp_ctx.__aenter__()
        except aiohttp.ClientError as e:
            # Прокси не смог даже соединиться (или сам отверг CONNECT — вот
            # ровно так и выглядел разбор 2026-08-22: ClientHttpProxyError 403
            # от flameproxies, когда протухли/заблокировали разом ВСЕ его
            # сессии). Это НЕ ответ Steam, а поломка транспорта, но раньше сюда
            # не было отдельной ветки — исключение улетало наверх, ловилось
            # общим except Exception в _watchlist_scan_item, и предмет просто
            # тихо пропускался. Из-за этого следующий предмет каждый раз
            # начинал заново с прямого адреса, СНОВА ловил 429 у Steam и
            # СНОВА продлевал реальный бан — а формального SteamRateLimited
            # (и связанного с ним кулдауна) никогда не возникало, потому что
            # STEAM_POOL.next() исправно находил "свободный" (на деле мёртвый)
            # прокси и код был уверен, что альтернативы ещё остались.
            #
            # Теперь ведём себя как при 429: пробуем следующий адрес, а если
            # адресов не осталось — сдаёмся организованно.
            if route:
                status = getattr(e, "status", None)
                if status == 403:
                    # 403 — это отказ авторизации самого прокси-сервиса
                    # (просрочка/бан аккаунта), а не разовая сетевая заминка.
                    # Повторные попытки на этот же адрес ничего не изменят.
                    #
                    # А если весь пул — это один шлюз под разными логинами
                    # (сессионные прокси: IP выбирается токеном внутри логина),
                    # то не изменят и попытки на СОСЕДНИХ адресах: дверь одна,
                    # учётная запись одна, отказ общий. Проверено на живом
                    # логе — 47 адресов, хост во всех один. Раньше бот честно
                    # перебирал десяток логинов на этой двери, тратил минуты и
                    # писал «37 свободных из 47», что читалось как «есть ещё
                    # рабочие запасные». Их не было.
                    # Откладываем ЭТОТ логин и идём к следующему. На весь пул
                    # машем рукой только когда подряд отказали несколько
                    # разных логинов — см. ProxyPool.note_gateway_refusal.
                    STEAM_POOL.note_gateway_refusal(
                        route, LISTINGS_PROXY_COOLDOWN, f"HTTP 403: {scrub(str(e))}"
                    )
                else:
                    STEAM_POOL.mark_exhausted(route, LISTINGS_PROXY_COOLDOWN, f"ошибка соединения: {e}")
            note_retry("транспорт")
            next_route = STEAM_POOL.next() if attempts_left > 0 else None
            if next_route:
                attempts_left -= 1
                log.warning(
                    "fetch_all_listings: маршрут %s не работает (%s) — перехожу на %s "
                    "и повторяю ту же страницу",
                    mask_proxy(route) if route else "прямой", e, mask_proxy(next_route),
                )
                route = next_route
                continue

            # Кончился БЮДЖЕТ ПОПЫТОК на этом предмете, а свободные адреса
            # остались — прогон останавливать не за что.
            #
            # Бюджет ограничен STEAM_RETRY_HARD_CAP (10), а логинов бывает под
            # сотню. На проде 2026-09-14 это выглядело так: «Пул: 85 свободных
            # из 96» и прогон оборван — то есть попробовали одиннадцать адресов
            # из девяноста шести и сдались за всех. Ровно эту развилку мы уже
            # развели в ветке 429; здесь, в ветке отказа ПРОКСИ, её забыли.
            #
            # Исключение намеренно не SteamRateLimited: оно останавливает весь
            # прогон (см. bot._watchlist_scan_item), а нам нужно уронить только
            # этот предмет. Следующий начнёт со своим свежим бюджетом.
            free_now = STEAM_POOL.available()
            if free_now:
                raise RuntimeError(
                    f"Прокси-сервис отказал на всех {listings_retry_budget()} "
                    f"маршрутах, отведённых этому предмету ({scrub(str(e))}). "
                    f"Свободных логинов ещё {len(free_now)} — прогон не останавливаю, "
                    f"следующий предмет пойдёт как обычно."
                )

            # Сюда попадаем, когда запрос не пропустил ПРОКСИ-СЕРВИС.
            #
            # Кулдаун на область Steam здесь НЕ ставится, и это принципиально.
            # Ставить его — значит замкнуть круг, что и происходило:
            #
            #   1. прокси отдают 403 -> ставим кулдаун на listings
            #   2. следующий прогон видит кулдаун и по правилу «прямой адрес
            #      забанен» СРАЗУ уходит на прокси, не пробуя прямой вовсе
            #   3. прокси снова 403 -> снова кулдаун -> на пункт 1
            #
            # Прямой адрес при этом мог быть давно свободен: бан ему записали
            # МЫ САМИ по чужой вине. Человек ждал часами, а бот честно ни разу
            # не проверял, прошло ли.
            #
            # Теперь состояние Steam не трогаем. Прогон останавливается (идти
            # больше некуда), но следующий начнётся с ПРЯМОГО адреса. Если он
            # и правда забанен — потратим на нём один запрос и снова уйдём на
            # прокси; один запрос раз в интервал автоскана бан не продлевает,
            # а вот бесконечный круг не давал работать вообще.
            # Порядок событий важнее ярлыка «виноваты прокси». Если 429 от
            # Steam был, он и есть первопричина: на прокси мы ушли именно
            # из-за него, а они лишь не смогли подстраховать.
            cooldown = steam_cooldown_remaining("listings")
            if steam_refused:
                head = (
                    "⛔ Оба маршрута закрыты.\n"
                    "1) Steam ответил 429 на ПРЯМОЙ адрес — это первопричина.\n"
                    f"2) Запасной путь через прокси не сработал: {scrub(str(e))}"
                )
                tail = (
                    f"Прямой адрес на кулдауне ещё {cooldown / 60:.0f} мин, "
                    f"следующий прогон пойдёт через прокси."
                    if cooldown > 0
                    else "Следующий прогон снова начнёт с прямого адреса."
                )
            else:
                head = (
                    f"Запрос не пропустил прокси-сервис (не Steam): {scrub(str(e))}"
                )
                tail = (
                    "Steam в кулдаун не отправляю: он в этом прогоне не отказывал. "
                    "Следующий прогон снова начнёт с прямого адреса."
                )
            raise SteamRateLimited(
                f"{head}\n"
                f"Пул: {STEAM_POOL.failure_hint()}.\n"
                f"Отказ прокси — на стороне провайдера: кончился трафик, превышен "
                f"лимит одновременных сессий, истекла сессия или сменились "
                f"логин/пароль. Проверь /proxycheck и личный кабинет.\n"
                f"{tail}"
            )

        # Дальше — та же логика, что раньше жила под "async with session.get(...)
        # as resp:". Теперь вход в контекст-менеджер и обработку ошибки
        # соединения пришлось развести руками (чтобы поймать именно сбой
        # СОЕДИНЕНИЯ, а не ответ Steam), поэтому выход из него — тоже руками,
        # но так же надёжно: finally срабатывает и на "continue" (смена
        # маршрута), и на "raise" (сдаёмся), и при обычном успехе.
        try:
            if resp.status == 429:
                # Повторять с ТОГО ЖЕ адреса нельзя: у Steam 429 — это
                # временный бан IP, который каждая новая попытка продлевает.
                # А вот сменить адрес — можно и нужно: бан поадресный, и на
                # другом IP лимит свой.
                #
                # Раньше этой ветки не было вовсе: 429 обрывал весь скан и
                # ставил кулдаун на 30 минут с удвоением до шести часов,
                # хотя в пуле стояли свободные адреса.
                note_retry("429")
                steam_refused = True
                if route:
                    STEAM_POOL.mark_exhausted(route, LISTINGS_PROXY_COOLDOWN, "Steam 429")
                elif not direct_noted:
                    # Прямой адрес забанен — ставим ему паузу сразу, даже если
                    # уходим на прокси. Без неё следующий предмет снова
                    # начинал с прямого, ловил 429 и продлевал бан.
                    direct_noted = True
                    # Лоты только что шли — это лимит на число запросов, он
                    # отпускает за минуты. Не шли — ждём дольше и по нарастающей.
                    base = steam_pace.note_refused(first=not listings_doubtful())
                    await note_steam_429(scope="listings", headers=dict(resp.headers), base=base)
                next_route = STEAM_POOL.next() if attempts_left > 0 else None
                if next_route:
                    attempts_left -= 1
                    log.warning(
                        "fetch_all_listings: 429 с маршрута %s — перехожу на %s "
                        "и повторяю ту же страницу",
                        mask_proxy(route) if route else "прямого",
                        mask_proxy(next_route),
                    )
                    route = next_route
                    continue

                # Отсюда два разных выхода, и путать их дорого.
                #
                # Кончился ПУЛ — забанены все адреса, какие у нас есть, идти
                # больше некуда, и кулдаун области честен.
                #
                # Кончился БЮДЖЕТ ПОПЫТОК на одном предмете, а свободные адреса
                # остались — совсем другое дело. Бюджет ограничен
                # STEAM_RETRY_HARD_CAP (по умолчанию 10), а адресов в пуле
                # бывает под полсотни. То есть после десяти смен маршрута на
                # ОДНОМ упрямом предмете мы отправляли на кулдаун всю область,
                # имея наготове три десятка рабочих адресов, да ещё и писали в
                # сообщении «свободных прокси нет». Один предмет останавливал
                # прогон на полчаса, а при повторах кулдаун рос до шести часов.
                #
                # Теперь в этом случае падает только предмет: исключение
                # НЕ SteamRateLimited, поэтому прогон не прерывается (см.
                # bot._watchlist_scan_item), и следующий предмет начинает со
                # своим свежим бюджетом.
                #
                # Само по себе это не превращается в долбёжку забаненного
                # Steam: каждый получивший 429 адрес откладывается на
                # LISTINGS_PROXY_COOLDOWN, так что если банят подряд всех,
                # свободные кончатся сами и кулдаун поставится первой веткой.
                free = STEAM_POOL.available()
                if free:
                    note_retry("бюджет попыток")
                    raise RuntimeError(
                        f"Steam ответил 429 на всех маршрутах, отведённых этому предмету "
                        f"(бюджет {listings_retry_budget()}). Свободные адреса ещё есть "
                        f"({free}) — область на кулдаун не отправляю, следующий предмет "
                        f"пойдёт как обычно."
                    )

                if direct_noted:
                    seconds = steam_cooldown_remaining("listings")
                else:
                    seconds = await note_steam_429(
                        scope="listings", headers=dict(resp.headers), via_proxy=bool(route),
                    )
                raise SteamRateLimited(
                    f"Steam ответил 429 (Too Many Requests) — это временный бан IP, "
                    f"который продлевается от новых попыток, поэтому не ретраю. "
                    f"Свободных прокси нет ({STEAM_POOL.describe()}). "
                    f"Запросы к Steam приостановлены на {seconds / 60:.0f} мин."
                )
            if resp.status < 400:
                # Счётчик 429 — про ПРЯМОЙ адрес: успех через прокси о нём
                # ничего не говорит, а ошибка сервера — тем более не успех.
                if route is None:
                    steam_pace.note_ok()
                    await note_steam_ok()
                STEAM_POOL.mark_ok(route)
            resp.raise_for_status()

            text = await resp.text()
        except aiohttp.ClientPayloadError as e:
            # Тело ответа оборвалось на середине: заголовки пришли, HTTP 200
            # получен, Content-Length пообещал N байт, а соединение закрылось
            # на M < N. В проде 2026-09-13 так падали 12 предметов из 635 —
            # «received 15746 of 49948 bytes» и подобное.
            #
            # Это поломка транспорта, а не отказ Steam: он уже ответил, и
            # ответил успешно. Повторять такое нужно обязательно, и раньше это
            # не работало по чисто структурной причине: соединение ловилось
            # своим except выше, а ЧТЕНИЕ ТЕЛА оказалось за пределами всей
            # логики повторов — исключение улетало мимо неё прямо в общий
            # обработчик предмета, и предмет просто выпадал из прогона.
            #
            # Адрес меняем, но сбойным НЕ помечаем. Обрыв на ротируемом шлюзе —
            # обычное дело: адрес за логином меняется раз в десять минут, и
            # длинный ответ может попасть ровно на смену. Выбивать за это
            # рабочий прокси из пула значит лечить чужую болезнь.
            note_retry("обрыв тела")
            if attempts_left <= 0:
                raise
            attempts_left -= 1
            route = STEAM_POOL.next() or route
            log.warning(
                "fetch_all_listings: ответ по %r оборвался (%s) — повторяю ту же "
                "страницу через %s",
                market_hash_name, e,
                mask_proxy(route) if route else "прямой адрес",
            )
            continue
        finally:
            await resp_ctx.__aexit__(None, None, None)

        page, more, rows = parse_listings_page(text)
        size = _note_traffic(text, bool(route))
        log.info(
            "лоты: %s с %d-го — %d шт., дальше %s, ≈%.0f КБ, %s",
            market_hash_name, start, rows, "есть" if more else "нет", size / 1024,
            "через прокси" if route else
            "напрямую, с кукой" if listings_login and login_active() else "напрямую",
        )
        fresh = [l for l in page if l.listing_id not in seen_ids]
        seen_ids.update(l.listing_id for l in page)
        listings.extend(fresh)
        if on_page is not None:
            on_page(fresh, more, rows)
        if not rows:
            break
        start += rows
        # паузы между порциями держит throttle_steam_request() выше

    return listings


# Сколько лотов пришло, по маршрутам, байт. Оценка: Steam отдаёт ответ сжатым, а
# aiohttp показывает уже распакованный, поэтому сжимаем сами и меряем результат.
_traffic = {"direct": 0, "proxy": 0}


def _note_traffic(text: str, via_proxy: bool) -> int:
    size = len(zlib.compress(text.encode("utf-8"), 6))
    _traffic["proxy" if via_proxy else "direct"] += size
    return size


def traffic_totals() -> dict[str, int]:
    """Накопленный трафик запросов лотов (сжатый, оценка). Только растёт."""
    return dict(_traffic)


# Коды свойств лота в новом маркете (проверено на живом ответе 2026-12-28).
_PROP_INSPECT_HEX = 6
_PROP_STICKER_WEAR = 4
_STICKER_PREFIX = "Sticker | "


class SteamBusy(RuntimeError):
    """Код 10: Steam не успел собрать порцию. Сразу после этого она обычно уже готова."""


def parse_listings_page(text: str) -> tuple[list[Listing], bool, int]:
    """(лоты порции, есть ли следующие, сколько строк прислал Steam). Ошибка Steam или валюта без курса — исключение."""
    global _parse_sample
    try:
        data = json.loads(text)["data"]
        code = data["eResult"]
    except (ValueError, KeyError, TypeError):
        raise RuntimeError(
            f"Steam ответил на запрос лотов не тем, что ждали. Начало ответа: {scrub(text[:200])!r}"
        ) from None
    if code != 1:
        # 10 — Steam занят (Busy): бывает разово, добор в конце прогона повторит.
        raise (SteamBusy if code == 10 else RuntimeError)(
            f"Steam не отдал лоты: код {code} (временный сбой площадки)")
    rows = data.get("listings") or []
    _parse_totals["blocks"] += len(rows)
    out: list[Listing] = []
    for row in rows:
        try:
            if not row.get("unPrice") or (row.get("asset") or {}).get("amount") == 0:
                continue  # уже продан
            out.append(_parse_listing_row(row))
        except (KeyError, TypeError, ValueError, AttributeError) as e:
            if _parse_sample is None:
                _parse_sample = scrub(json.dumps(row, ensure_ascii=False)[:400])
                log.warning("разбор лотов: строка не разобрана (%s: %s). Образец: %s",
                            type(e).__name__, e, _parse_sample)
    _parse_totals["listings"] += len(out)
    _parse_totals["with_stickers"] += sum(1 for l in out if l.stickers)
    return out, bool(data.get("more")), len(rows)


def _parse_listing_row(row: dict) -> Listing:
    asset = row.get("asset") or {}
    description = row.get("description") or {}
    stickers, wear = [], []
    for part in asset.get("asset_accessories") or []:
        name = (part.get("description") or {}).get("market_hash_name") or ""
        if not name.startswith(_STICKER_PREFIX):
            continue  # брелок
        stickers.append(name)
        wear.append(next((
            float(p["float_value"]) for p in part.get("parent_relationship_properties") or []
            if p.get("propertyid") == _PROP_STICKER_WEAR and p.get("float_value") is not None
        ), None))

    # Ссылка приходит шаблоном: %propid:6% — место для свойства 6 (данные экземпляра).
    values = {p.get("propertyid"): p for p in asset.get("asset_properties") or []}
    link = next((a["link"] for a in description.get("actions") or []
                 if "csgo_econ_action_preview" in (a.get("link") or "")), None)
    if link:
        hex_value = (values.get(_PROP_INSPECT_HEX) or {}).get("string_value")
        link = link.replace("%listingid%", str(row["listingid"])).replace(
            "%assetid%", str(asset.get("assetid") or asset.get("id") or ""))
        if hex_value:
            link = link.replace(f"%propid:{_PROP_INSPECT_HEX}%", hex_value)

    if stickers and any(w is None for w in wear):
        wear = cs_inspect.sticker_wears(link)
        if wear is not None and len(wear) != len(stickers):
            wear = None
    cents, currency = int(row["unPrice"]) + int(row.get("unFee") or 0), int(row["eCurrency"])
    return Listing(
        price=round(steam_fx.to_usd(cents, currency), 2), native_cents=cents, currency=currency,
        stickers=stickers, inspect_link=link, sticker_wear=wear if stickers else None,
        listing_id=str(row["listingid"]),
    )


# --- Стакан ---------------------------------------------------------------

class OrderBook(NamedTuple):
    # Цены — в сотых долях валюты currency, как прислал Steam (см. steam_fx).
    sell: list[tuple[int, int]]  # (цена, лотов), от дешёвых
    buy: list[tuple[int, int]]   # (цена, заявок), от дорогих
    currency: int = 1


BOOK_REQUEST_INTERVAL = envcfg.env_float("BOOK_REQUEST_INTERVAL", 0.17)
BOOK_COOLDOWN_SECONDS = 10 * 60
_book_blocked_until = 0.0
_BOOK_LANE = "стакан"


def book_cooldown_remaining() -> float:
    return max(0.0, _book_blocked_until - time.time())


async def fetch_order_book(market_hash_name: str) -> OrderBook:
    """
    Стакан предмета — напрямую, без прокси. Лимит у него свой, намного мягче, чем у
    лотов (2026-12-28: 60 подряд за 10 секунд, работает и во время бана на лотах),
    поэтому и пауза после 429 своя: чужие области она не трогает.
    """
    global _book_blocked_until
    if book_cooldown_remaining() > 0:
        raise SteamRateLimited(
            f"Steam ответил 429 на запрос стакана — пауза ещё {book_cooldown_remaining() / 60:.0f} мин."
        )
    await steam_fx.ensure_rates()
    await throttle_steam_request(scope="book", lane=_BOOK_LANE, interval=BOOK_REQUEST_INTERVAL)
    final_url, params = _build_request(_market_query_url("orderbook", "Load", [APP_ID, market_hash_name]))
    async with get_session().get(
        final_url, params=params, headers=_MARKET_HEADERS, timeout=aiohttp.ClientTimeout(total=20),
    ) as resp:
        if resp.status == 429:
            _book_blocked_until = time.time() + BOOK_COOLDOWN_SECONDS
            log.warning("стакан: Steam ответил 429 — пауза %d мин", BOOK_COOLDOWN_SECONDS // 60)
            raise SteamRateLimited(
                f"Steam ответил 429 на запрос стакана — пауза {BOOK_COOLDOWN_SECONDS // 60} мин."
            )
        resp.raise_for_status()
        text = await resp.text()
    return parse_order_book(text)


def parse_order_book(text: str) -> OrderBook:
    try:
        answer = json.loads(text)["data"]
        book = answer["data"] if answer.get("success") else None
        currency = book["eCurrency"]
        sell, buy = book["rgCompactSellOrders"], book["rgCompactBuyOrders"]
    except (ValueError, KeyError, TypeError, AttributeError):
        raise RuntimeError(
            f"Steam не отдал стакан. Начало ответа: {scrub(text[:200])!r}") from None
    return OrderBook(
        sell=sorted(zip(sell[::2], sell[1::2])),
        buy=sorted(zip(buy[::2], buy[1::2]), reverse=True),
        currency=currency,
    )


# Что разбор увидел за прогон. Считаем здесь, потому что это единственное
# место, где сырой HTML вообще существует.
#
# Зачем счётчики. Разбор устроен как «не совпало — молча пропускаем строку»
# (continue ниже), и это правильно для одного битого лота. Но если Steam
# поменяет разметку, ровно так же молча выпадут ВСЕ лоты: прогон отчитается
# «проверено 619 предметов», ошибок не будет ни одной, находок тоже. Отличить
# такое от спокойного рынка по логу было нельзя — ни одной строки о том,
# сколько лотов разобрано, в нём не появлялось.
_parse_totals = {"blocks": 0, "listings": 0, "with_stickers": 0, "empty_pages": 0}
# Образец блока, который не удалось разобрать. Нужен один на процесс: по нему
# видно НАСТОЯЩУЮ разметку Steam, а не наши догадки о ней.
_parse_sample: str | None = None


def parse_totals() -> dict[str, int]:
    """Сколько строк листингов увидел разбор и сколько из них понял."""
    return dict(_parse_totals)


def parse_sample() -> str | None:
    """Кусок строки листинга, которую разбор не понял. None — таких не было."""
    return _parse_sample


def _parse_listings_html(html: str) -> list[Listing]:
    """
    results_html — это HTML-фрагмент со всеми строками таблицы листингов.
    Режем по границам строк и вытаскиваем цену + стикеры каждой отдельно,
    чтобы стикеры одного лота не утекали в соседний.
    """
    global _parse_sample
    blocks = re.split(r'class="market_listing_row market_recent_listing_row', html)[1:]
    _parse_totals["blocks"] += len(blocks)
    if html and not blocks:
        # Ответ есть, а строк в нём разбор не видит: либо предмет и правда без
        # лотов, либо изменился класс строки. Первое частое, второе смертельно,
        # различаются они только по длине ответа.
        _parse_totals["empty_pages"] += 1
        if len(html) > 2000 and _parse_sample is None:
            _parse_sample = scrub(html[:400])
            log.warning(
                "разбор листингов: в ответе %d символов, а ни одной строки лота не "
                "найдено — похоже, Steam сменил разметку. Образец: %s",
                len(html), _parse_sample,
            )
    out = []
    for block in blocks:
        # обрезаем на случай хвостового мусора/следующего листинга
        cut = len(block)
        for marker in ('"assets":{', '"listinginfo":{'):
            idx = block.find(marker)
            if idx != -1:
                cut = min(cut, idx)
        b = block[:cut]

        price_m = PRICE_RE.search(b)
        if not price_m:
            # Цену не нашли. Чаще всего это чужая валюта: PRICE_RE ищет доллар,
            # а через резидентный прокси Steam иногда отдаёт цены в валюте
            # выхода, несмотря на currency=1 в запросе. Тогда молча выпадает
            # ВЕСЬ предмет, и снаружи это выглядит как «лотов нет».
            if _parse_sample is None:
                _parse_sample = scrub(b[:400])
                log.warning(
                    "разбор листингов: в строке лота нет цены в долларах. "
                    "Если это повторяется — проверь, не отдаёт ли Steam чужую "
                    "валюту. Образец: %s",
                    _parse_sample,
                )
            continue
        price = float(price_m.group(1).replace(",", ""))

        stickers = [
            _sticker_code_to_display(coll, code)
            for coll, code in STICKER_RE.findall(b)
        ][:5]  # максимум 5 слотов на оружии

        inspect_m = INSPECT_RE.search(b)
        inspect_link = inspect_m.group(1) if inspect_m else None

        wear = cs_inspect.sticker_wears(inspect_link) if stickers else None
        if wear is not None and len(wear) != len(stickers):
            # По порядку их не сопоставить — честнее «неизвестно», чем чужой износ.
            wear = None
        out.append(Listing(price=price, stickers=stickers, inspect_link=inspect_link,
                           sticker_wear=wear))
        if stickers:
            _parse_totals["with_stickers"] += 1

    _parse_totals["listings"] += len(out)
    return out

