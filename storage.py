"""
Хранилище цен стикеров: Upstash Redis через REST API как основное
хранилище, локальный JSON-файл — fallback, если Redis не настроен
или временно недоступен. Тот же паттерн, что уже используется в
GiftSatteliteAdapter (Upstash + локальный fallback).

На Render (без платного постоянного диска) файловая система эфемерна и
обнуляется при каждом деплое/рестарте — поэтому цены стикеров нужно
держать во внешнем хранилище (Upstash free tier с запасом хватает под
такой объём: пара тысяч ключей-строк).

Настройка (переменные окружения на Render):
    UPSTASH_REDIS_REST_URL="https://xxx.upstash.io"
    UPSTASH_REDIS_REST_TOKEN="..."

Если их нет — бот не падает, просто работает через локальный JSON-файл
(годится для локального запуска/разработки, но на Render не переживёт
редеплой).
"""

import copy
import json
import os
import secrets
import time
import zlib
import logging
from pathlib import Path
from typing import Optional

import aiohttp

from http_session import get_session

log = logging.getLogger("steam_bot.storage")

REDIS_URL = os.environ.get("UPSTASH_REDIS_REST_URL")
REDIS_TOKEN = os.environ.get("UPSTASH_REDIS_REST_TOKEN")
REDIS_ENABLED = bool(REDIS_URL and REDIS_TOKEN)

LOCAL_FALLBACK_PATH = Path(__file__).parent / "sticker_prices_local.json"
KEY_PREFIX = "stickerprice:"
INDEX_KEY = "stickerprice_index"  # Redis SET со всеми известными ключами — нужен для prewarm

# Ключи, которые этот процесс уже заносил в индекс.
#
# Upstash тарифицирует КОМАНДЫ, а не походы: пайплайн из ста команд стоит сто
# запросов. А индекс — множество, и повторный SADD того же ключа не меняет
# ничего, только тратит команду. При записи цен стикеров SADD шёл на КАЖДЫЙ
# ключ рядом с SET, то есть ровно удваивал расход на самом частом пути бота.
#
# 2026-09-19 месячный лимит бесплатного тарифа (500 000) выбрало досуха, и
# хранилище начало отказывать всем подряд — включая чтение вотчлиста, отчего
# сканы молча шли по огрызку списка.
#
# Память процесса тут достаточна: потеря набора при рестарте стоит одного
# лишнего SADD на ключ, а не потери данных. Индекс нужен только prewarm'у.
_indexed_keys: set[str] = set()


def _local_load() -> dict:
    if LOCAL_FALLBACK_PATH.exists():
        try:
            return json.loads(LOCAL_FALLBACK_PATH.read_text(encoding="utf-8"))
        except Exception:
            return {}
    return {}


def _local_save(data: dict) -> None:
    LOCAL_FALLBACK_PATH.write_text(json.dumps(data, ensure_ascii=False), encoding="utf-8")


# Сколько HTTP-походов в Upstash сделал процесс. Монотонный: профайлер
# снимает его до прогона и после и берёт разность. Считаем именно ПОХОДЫ, а не
# команды — pipeline из ста команд это один поход и одна задержка сети, и
# смешивать их значило бы мерить не то, что стоит времени.
_redis_calls = 0

# А ВОТ ЭТО — то, что тарифицирует Upstash: КОМАНДЫ, а не походы.
#
# Два счётчика намеренно. Походы отвечают на вопрос «сколько времени ушло на
# сеть» (пайплайн из ста команд — одна задержка), команды — на вопрос «сколько
# стоило» (тот же пайплайн — сто запросов по счёту Upstash). Пока считали
# только походы, расход был не виден вовсе: 2026-09-19 месячный лимит
# бесплатного тарифа (500 000) выбрало досуха, и первым признаком стал отказ
# читать вотчлист. Никакого предупреждения до этого не было.
_redis_commands = 0
_redis_started_at = time.time()

# Как часто писать в лог накопленный расход. Раз в пять тысяч команд: при
# лимите в полмиллиона это сотня строк за месяц — не шум, но и не проспишь.
_USAGE_LOG_EVERY = 5000
_FREE_TIER_MONTHLY = 500_000


def redis_call_total() -> int:
    """Накопленное число HTTP-запросов к Upstash. Только растёт."""
    return _redis_calls


def redis_command_total() -> int:
    """Накопленное число КОМАНД — именно их считает тариф Upstash."""
    return _redis_commands


def redis_usage_note() -> str:
    """Расход и прогноз на месяц одной строкой — для /status и лога."""
    hours = max((time.time() - _redis_started_at) / 3600, 1 / 60)
    per_hour = _redis_commands / hours
    per_month = per_hour * 24 * 30
    share = per_month / _FREE_TIER_MONTHLY * 100
    return (
        f"{_redis_commands} команд за {hours:.1f} ч "
        f"({per_hour:.0f}/час) -> около {per_month / 1000:.0f} тыс. в месяц, "
        f"это {share:.0f}% бесплатного лимита"
    )


def _note_commands(n: int) -> None:
    """Учесть n команд и, если пора, показать расход в логе."""
    global _redis_commands
    before = _redis_commands
    _redis_commands += n
    if before // _USAGE_LOG_EVERY != _redis_commands // _USAGE_LOG_EVERY:
        log.info("upstash: расход — %s", redis_usage_note())


async def _redis_cmd(*args):
    """
    Одна команда Upstash REST. Бросает исключение при ошибке — вызывающий код ловит и падает на fallback.

    Сессия общая на процесс (см. http_session): раньше здесь открывалась новая
    на каждую команду, то есть полный TLS-хендшейк перед каждым GET/SET.
    """
    global _redis_calls
    _redis_calls += 1
    _note_commands(1)
    session = get_session()
    async with session.post(
        REDIS_URL,
        headers={"Authorization": f"Bearer {REDIS_TOKEN}"},
        json=list(args),
        timeout=aiohttp.ClientTimeout(total=10),
    ) as resp:
        data = await resp.json()
        if "error" in data:
            raise RuntimeError(data["error"])
        return data.get("result")


async def get_price(key: str) -> Optional[dict]:
    """Возвращает {'matched_name':..., 'price':..., 'updated_at':...} или None, если записи нет."""
    if REDIS_ENABLED:
        try:
            raw = await _redis_cmd("GET", KEY_PREFIX + key)
            return json.loads(raw) if raw else None
        except Exception:
            pass  # Upstash недоступен — работаем через локальный файл как fallback

    return _local_load().get(key)


async def set_price(key: str, matched_name: Optional[str], price: float, ttl_seconds: int) -> None:
    entry = {"matched_name": matched_name, "price": price, "updated_at": time.time()}
    value = json.dumps(entry, ensure_ascii=False)

    if REDIS_ENABLED:
        try:
            await _redis_cmd("SET", KEY_PREFIX + key, value, "EX", str(ttl_seconds))
            if key not in _indexed_keys:
                await _redis_cmd("SADD", INDEX_KEY, key)
                _indexed_keys.add(key)
            return
        except Exception:
            pass  # тоже падаем на локальный файл, чтобы данные не потерялись

    data = _local_load()
    data[key] = entry
    _local_save(data)


async def _redis_pipeline(commands: list[list]) -> list:
    """Несколько команд Upstash REST одним HTTP-запросом. Возвращает список {'result':...}/{'error':...} по порядку команд."""
    global _redis_calls
    _redis_calls += 1
    # Пайплайн — один поход, но СТОЛЬКО ЖЕ команд, сколько в нём операций.
    _note_commands(len(commands))
    session = get_session()
    async with session.post(
        f"{REDIS_URL}/pipeline",
        headers={"Authorization": f"Bearer {REDIS_TOKEN}"},
        json=commands,
        timeout=aiohttp.ClientTimeout(total=15),
    ) as resp:
        return await resp.json()


async def get_prices_batch(keys: list[str]) -> dict[str, Optional[dict]]:
    """
    То же самое, что get_price(), но сразу для нескольких ключей одним
    запросом (Redis MGET) вместо отдельного HTTP-соединения на каждый —
    на десятках стикеров с одного лота такое батчирование убирает
    заметную паузу при проверке кэша.
    """
    if not keys:
        return {}

    if REDIS_ENABLED:
        try:
            full_keys = [KEY_PREFIX + k for k in keys]
            raws = await _redis_cmd("MGET", *full_keys)
            return {key: (json.loads(raw) if raw else None) for key, raw in zip(keys, raws)}
        except Exception:
            pass  # Upstash недоступен — работаем через локальный файл как fallback

    local = _local_load()
    return {key: local.get(key) for key in keys}


async def set_prices_batch(entries: list[tuple[str, Optional[str], float, int]]) -> None:
    """
    То же самое, что set_price(), но сразу для нескольких ключей одним
    pipeline-запросом вместо SET+SADD по одному на каждый ключ.
    entries: (key, matched_name, price, ttl_seconds).
    """
    if not entries:
        return

    if REDIS_ENABLED:
        try:
            commands = []
            fresh_index: list[str] = []
            for key, matched_name, price, ttl_seconds in entries:
                value = json.dumps(
                    {"matched_name": matched_name, "price": price, "updated_at": time.time()},
                    ensure_ascii=False,
                )
                commands.append(["SET", KEY_PREFIX + key, value, "EX", str(ttl_seconds)])
                if key not in _indexed_keys:
                    commands.append(["SADD", INDEX_KEY, key])
                    fresh_index.append(key)
            results = await _redis_pipeline(commands)
            if any(isinstance(r, dict) and "error" in r for r in results):
                raise RuntimeError(f"pipeline вернул ошибку хотя бы по одной команде: {results}")
            # Помечаем только ПОСЛЕ успеха: упади пайплайн, ключ должен попасть
            # в индекс со следующей попытки, а не потеряться для prewarm.
            _indexed_keys.update(fresh_index)
            return
        except Exception:
            pass  # тоже падаем на локальный файл, чтобы данные не потерялись

    data = _local_load()
    for key, matched_name, price, ttl_seconds in entries:
        data[key] = {"matched_name": matched_name, "price": price, "updated_at": time.time()}
    _local_save(data)


async def all_known_keys() -> list[str]:
    """Все ключи стикеров, которые бот когда-либо оценивал — нужно для фонового prewarm."""
    if REDIS_ENABLED:
        try:
            result = await _redis_cmd("SMEMBERS", INDEX_KEY)
            # Раз уж прочитали весь индекс — запоминаем, что в нём есть, и
            # больше не шлём SADD по этим ключам.
            _indexed_keys.update(result or [])
            return result or []
        except Exception:
            pass

    return list(_local_load().keys())


# ---------------------------------------------------------------------------
# Дефолты /setdefaults по chat_id. Раньше жили только в памяти процесса и
# слетали на каждом рестарте/редеплое бота — теперь через то же хранилище,
# что и цены стикеров, переживают рестарты.
# ---------------------------------------------------------------------------

DEFAULTS_KEY_PREFIX = "chatdefaults:"
LOCAL_DEFAULTS_PATH = Path(__file__).parent / "chat_defaults_local.json"


def _local_defaults_load() -> dict:
    if LOCAL_DEFAULTS_PATH.exists():
        try:
            return json.loads(LOCAL_DEFAULTS_PATH.read_text(encoding="utf-8"))
        except Exception:
            return {}
    return {}


def _local_defaults_save(data: dict) -> None:
    LOCAL_DEFAULTS_PATH.write_text(json.dumps(data, ensure_ascii=False), encoding="utf-8")


# Чаты, чьи настройки в последний раз прочитать из Upstash не вышло.
#
# Блок настроек один на чат, и каждый сеттер работает так: прочитать блок,
# поменять одно поле, записать блок целиком. Когда чтение падало, оно молча
# отдавало локальную копию — на Render это почти всегда пустой словарь, — и
# следом запись уносила в Upstash блок из ОДНОГО поля, стирая все остальные
# пороги чата. Ровно так однажды уже пропадал вотчлист (см.
# _degraded_watchlists). /orders пишет сюда метку обхода каталога на каждом
# прогоне, так что одного сбоя чтения хватило бы, чтобы обнулить всё.
_degraded_settings: set[int] = set()
# Последний блок настроек чата, удачно прочитанный из Upstash или записанный
# в него. Выручает при кратком сбое Upstash (см. _get_chat_settings).
_settings_memo: dict[int, dict] = {}


async def _get_chat_settings(chat_id: int) -> dict:
    """
    Все настройки чата разом (мин$ стикеров, макс наценка, наценка для
    стрик-лотов, фильтр цены лота) — один JSON-блок на chat_id, чтобы не
    плодить отдельные Redis-ключи под каждую новую настройку.
    """
    if REDIS_ENABLED:
        try:
            raw = await _redis_cmd("GET", DEFAULTS_KEY_PREFIX + str(chat_id))
            _degraded_settings.discard(chat_id)
            settings = json.loads(raw) if raw else {}
            _settings_memo[chat_id] = copy.deepcopy(settings)
            return settings
        except Exception:
            _degraded_settings.add(chat_id)
            memo = _settings_memo.get(chat_id)
            if memo is not None:
                # Последний удачно прочитанный блок — а не локальный файл,
                # который на Render пуст. С пустыми настройками автосканы
                # читали «интервал не задан» и больше не перепланировались.
                log.warning(
                    "настройки чата %s: Upstash не ответил — беру последние "
                    "прочитанные из памяти, запись заблокирована", chat_id, exc_info=True,
                )
                return copy.deepcopy(memo)
            log.warning(
                "настройки чата %s: Upstash не ответил — читаю локальную копию, "
                "запись поверх неё заблокирована", chat_id, exc_info=True,
            )

    return _local_defaults_load().get(str(chat_id), {})


async def get_all_chat_settings(chat_id: int) -> dict:
    """
    Весь блок настроек чата одним походом в хранилище.

    Нужно тем, кто иначе дёргает пять-шесть отдельных геттеров подряд
    (get_streak_markup, get_sticker_ratio, get_price_filter, ...). Каждый из них
    внутри вызывает _get_chat_settings, то есть отдельный HTTP-запрос в Upstash
    за одним и тем же JSON-блоком. На прогоне вотчлиста в 110 предметов это
    было 550 запросов вместо одного: настройки за время прогона не меняются.

    Разбирать результат удобно через ScanSettings в bot.py.
    """
    return await _get_chat_settings(chat_id)


async def _save_chat_settings(chat_id: int, settings: dict) -> None:
    if REDIS_ENABLED and chat_id in _degraded_settings:
        # Блок прочитан не из Upstash, а из локальной копии — записать его
        # значит стереть всё, чего в копии нет (см. _degraded_settings).
        raise RuntimeError(
            "не удалось прочитать настройки из хранилища — сохранять поверх "
            "неполной копии не буду, иначе сотрутся остальные пороги. "
            "Попробуй ещё раз через минуту."
        )
    value = json.dumps(settings, ensure_ascii=False)

    if REDIS_ENABLED:
        try:
            # без TTL — это осознанная настройка пользователя, не кэш
            await _redis_cmd("SET", DEFAULTS_KEY_PREFIX + str(chat_id), value)
            _settings_memo[chat_id] = copy.deepcopy(settings)
            return
        except Exception:
            pass

    data = _local_defaults_load()
    data[str(chat_id)] = settings
    _local_defaults_save(data)


async def get_chat_defaults(chat_id: int) -> Optional[dict]:
    """Возвращает {'min_value':..., 'max_markup':...} (и что там ещё задано) или None, если /setdefaults ещё не вызывали."""
    settings = await _get_chat_settings(chat_id)
    return settings if "min_value" in settings else None


async def set_chat_defaults(chat_id: int, min_value: float, max_markup: float) -> None:
    settings = await _get_chat_settings(chat_id)
    settings["min_value"] = min_value
    settings["max_markup"] = max_markup
    await _save_chat_settings(chat_id, settings)


async def get_watch_gap(chat_id: int) -> Optional[float]:
    """
    Пауза в минутах между концом одного прогона автоскана и началом следующего.
    None — не задана, действует значение по умолчанию из кода.
    """
    return (await _get_chat_settings(chat_id)).get("watch_gap")


async def set_watch_gap(chat_id: int, minutes: Optional[float]) -> None:
    settings = await _get_chat_settings(chat_id)
    settings["watch_gap"] = minutes
    await _save_chat_settings(chat_id, settings)


async def get_sticker_ratio(chat_id: int) -> Optional[float]:
    """
    Во сколько раз сумма наклеек должна перекрывать цену голого скина.
    None — порог не задан, лоты по этому признаку не отсеиваются.
    """
    return (await _get_chat_settings(chat_id)).get("sticker_ratio")


async def set_sticker_ratio(chat_id: int, ratio: Optional[float]) -> None:
    settings = await _get_chat_settings(chat_id)
    settings["sticker_ratio"] = ratio
    await _save_chat_settings(chat_id, settings)


async def get_streak_markup(chat_id: int) -> Optional[float]:
    """Отдельный порог наценки (%) для стрик-лотов (4-5 подряд одинаковых стикеров), либо None, если не задан."""
    return (await _get_chat_settings(chat_id)).get("streak_markup")


async def set_streak_markup(chat_id: int, pct: float) -> None:
    settings = await _get_chat_settings(chat_id)
    settings["streak_markup"] = pct
    await _save_chat_settings(chat_id, settings)


async def get_price_filter(chat_id: int) -> tuple[Optional[float], Optional[float]]:
    """(мин, макс) цена лота (с учётом стикеров) — любой из них может быть None, если не задан."""
    settings = await _get_chat_settings(chat_id)
    return settings.get("min_price"), settings.get("max_price")


async def set_price_filter(chat_id: int, min_price: Optional[float], max_price: Optional[float]) -> None:
    settings = await _get_chat_settings(chat_id)
    settings["min_price"] = min_price
    settings["max_price"] = max_price
    await _save_chat_settings(chat_id, settings)


async def get_float_filter(chat_id: int) -> tuple[Optional[float], Optional[float]]:
    """
    (низкий_порог, высокий_порог) для охоты за редким флоатом — лот интересен,
    если флоат <= низкий_порог (топ для FN) ИЛИ >= высокий_порог (топ для BS).
    Оба None, если фильтр не задан (/setfloatfilter ещё не вызывали или выключен).

    Это ВНУТРЕННИЕ границы диапазонов. Внешние (нижняя у FN, верхняя у BS)
    лежат отдельно — см. get_float_ranges; здесь они не нужны, потому что
    большинству мест хватает ответа «фильтр вообще задан или нет».
    """
    settings = await _get_chat_settings(chat_id)
    return settings.get("float_low_max"), settings.get("float_high_min")


async def get_float_ranges(
    chat_id: int,
) -> tuple[Optional[float], Optional[float], Optional[float], Optional[float]]:
    """
    Полные диапазоны охоты: (fn_от, fn_до, bs_от, bs_до).

    fn_до и bs_от — те же значения, что отдаёт get_float_filter; fn_от и bs_до
    появились позже и потому хранятся отдельными ключами, а не переписыванием
    формата. У кого их нет, тот получает None — это читается как «граница
    открыта», то есть ровно прежнее поведение: FN от нуля, BS до единицы.
    Молчаливой миграции старых настроек не требуется.
    """
    s = await _get_chat_settings(chat_id)
    return (
        s.get("float_low_min"), s.get("float_low_max"),
        s.get("float_high_min"), s.get("float_high_max"),
    )


async def set_float_ranges(
    chat_id: int,
    fn_from: Optional[float], fn_to: Optional[float],
    bs_from: Optional[float], bs_to: Optional[float],
) -> None:
    settings = await _get_chat_settings(chat_id)
    settings["float_low_min"] = fn_from
    settings["float_low_max"] = fn_to
    settings["float_high_min"] = bs_from
    settings["float_high_max"] = bs_to
    await _save_chat_settings(chat_id, settings)


async def set_float_filter(chat_id: int, low_max: Optional[float], high_min: Optional[float]) -> None:
    """
    Задать только внутренние границы, внешние — открыть.

    Две цифры означают «FN от нуля до low_max, BS от high_min до единицы»,
    поэтому ранее заданные внешние границы здесь именно сбрасываются, а не
    сохраняются: иначе после /setfloatfilter 0.01 0.99 продолжал бы молча
    действовать чей-то старый нижний порог FN, и отбор шёл бы не по тому, что
    человек только что написал.
    """
    await set_float_ranges(chat_id, None, low_max, high_min, None)


async def get_float_markup(chat_id: int) -> Optional[float]:
    """
    Макс. наценка (%) над самым дешёвым лотом предмета, при которой флоат-находка
    (см. get_float_filter) всё ещё считается недооценённой, а не просто дорогим
    лотом с честной ценой за редкость. None — без ограничения по цене.
    """
    return (await _get_chat_settings(chat_id)).get("float_markup_pct")


async def set_float_markup(chat_id: int, pct: Optional[float]) -> None:
    settings = await _get_chat_settings(chat_id)
    settings["float_markup_pct"] = pct
    await _save_chat_settings(chat_id, settings)


# --- Кросс-маркет арбитраж (CSFloat против Steam) ---------------------------
# Все настройки в том же блоке настроек чата. По умолчанию всё None —
# то есть арбитраж выключен и бот ведёт себя ровно как раньше.

async def get_arb_settings(chat_id: int) -> dict:
    """
    {'min_discount': %, 'min_price': $, 'max_price': $, 'min_volume': шт,
     'sticker_markup': %, 'interval': мин} — любое поле может быть None.
    min_discount = None означает, что арбитраж выключен целиком.
    interval = None означает «интервал не задан руками», и тогда действует
    ARB_INTERVAL_MINUTES из окружения.
    """
    s = await _get_chat_settings(chat_id)
    return {
        "min_discount": s.get("arb_min_discount"),
        "min_price": s.get("arb_min_price"),
        "max_price": s.get("arb_max_price"),
        "min_volume": s.get("arb_min_volume"),
        "sticker_markup": s.get("arb_sticker_markup"),
        "interval": s.get("arb_interval"),
    }


async def set_arb_setting(chat_id: int, key: str, value) -> None:
    """key — одно из: min_discount, min_price, max_price, min_volume, sticker_markup, interval."""
    allowed = {"min_discount", "min_price", "max_price", "min_volume", "sticker_markup", "interval"}
    if key not in allowed:
        raise ValueError(f"неизвестная настройка арбитража: {key}")
    settings = await _get_chat_settings(chat_id)
    settings[f"arb_{key}"] = value
    await _save_chat_settings(chat_id, settings)


# --- Слежение за инвентарём -------------------------------------------------
#
# steamid и порог живут в общем блоке настроек чата (там же, где /setdefaults),
# а вот СНИМОК ЦЕН — отдельным ключом на чат. Причина простая: снимок это сотни
# записей, которые переписываются на каждом прогоне, и держать их в одном JSON
# с настройками значило бы гонять весь блок туда-обратно ради одной галочки.
INV_BASELINE_KEY_PREFIX = "invbaseline:"
LOCAL_INV_BASELINE_PATH = Path(__file__).parent / "inventory_baseline_local.json"


def _local_baseline_load() -> dict:
    if LOCAL_INV_BASELINE_PATH.exists():
        try:
            return json.loads(LOCAL_INV_BASELINE_PATH.read_text(encoding="utf-8"))
        except Exception:
            return {}
    return {}


def _local_baseline_save(data: dict) -> None:
    LOCAL_INV_BASELINE_PATH.write_text(json.dumps(data, ensure_ascii=False), encoding="utf-8")


async def get_inventory_steamid(chat_id: int) -> Optional[str]:
    """steamid64 привязанного аккаунта, либо None, если /inv ещё не звали."""
    return (await _get_chat_settings(chat_id)).get("inventory_steamid")


async def set_inventory_steamid(chat_id: int, steamid: Optional[str]) -> None:
    settings = await _get_chat_settings(chat_id)
    settings["inventory_steamid"] = steamid
    await _save_chat_settings(chat_id, settings)


async def get_inventory_growth(chat_id: int) -> Optional[float]:
    """Порог роста в процентах, при котором слать уведомление. None — слежение выключено."""
    return (await _get_chat_settings(chat_id)).get("inventory_growth_pct")


async def set_inventory_growth(chat_id: int, pct: Optional[float]) -> None:
    settings = await _get_chat_settings(chat_id)
    settings["inventory_growth_pct"] = pct
    await _save_chat_settings(chat_id, settings)


async def get_inventory_baseline(chat_id: int) -> dict[str, float]:
    """market_hash_name -> цена, от которой считается рост."""
    key = f"{INV_BASELINE_KEY_PREFIX}{chat_id}"
    if REDIS_ENABLED:
        try:
            raw = await _redis_cmd("GET", key)
            return json.loads(raw) if raw else {}
        except Exception:
            log.warning("get_inventory_baseline: Upstash недоступен, читаю локальный файл", exc_info=True)
    return _local_baseline_load().get(str(chat_id), {})


async def save_inventory_baseline(chat_id: int, baseline: dict[str, float]) -> None:
    key = f"{INV_BASELINE_KEY_PREFIX}{chat_id}"
    value = json.dumps(baseline, ensure_ascii=False)
    if REDIS_ENABLED:
        try:
            # Без TTL: это точка отсчёта пользователя, а не кэш. Протухнув, она
            # молча превратила бы «вырос на 20%» в «вырос с нуля».
            await _redis_cmd("SET", key, value)
            return
        except Exception:
            log.warning("save_inventory_baseline: Upstash недоступен, пишу в локальный файл", exc_info=True)
    data = _local_baseline_load()
    data[str(chat_id)] = baseline
    _local_baseline_save(data)


# --- Прокси, добавленные через Telegram -------------------------------------
#
# Живут в хранилище, а не в переменных окружения, чтобы добавлять их на ходу и
# не передеплоивать сервис ради каждого нового адреса. Список из переменной
# окружения при этом никуда не девается — пул складывает оба.
EXTRA_PROXIES_KEY = "extra_proxies"
LOCAL_PROXIES_PATH = Path(__file__).parent / "extra_proxies_local.json"


async def get_extra_proxies() -> list[str]:
    if REDIS_ENABLED:
        try:
            raw = await _redis_cmd("GET", EXTRA_PROXIES_KEY)
            return json.loads(raw) if raw else []
        except Exception:
            pass
    if LOCAL_PROXIES_PATH.exists():
        try:
            return json.loads(LOCAL_PROXIES_PATH.read_text(encoding="utf-8"))
        except Exception:
            return []
    return []


async def save_extra_proxies(proxies: list[str]) -> None:
    value = json.dumps(proxies, ensure_ascii=False)
    if REDIS_ENABLED:
        try:
            await _redis_cmd("SET", EXTRA_PROXIES_KEY, value)
            return
        except Exception:
            pass
    try:
        LOCAL_PROXIES_PATH.write_text(value, encoding="utf-8")
    except Exception:
        log.exception("не смог сохранить список прокси")


# --- Кэш живых цен Steam ----------------------------------------------------
#
# Зачем отдельно от кэша стикеров: здесь хранится ещё и объём продаж, а он для
# арбитража не менее важен, чем цена — предмет, который не продаётся, нельзя
# перепродать ни за какую цену.
#
# Зачем вообще: priceoverview лимитирован жёстко, и проверять каждого кандидата
# живым запросом оказалось нерабочей схемой. На проде автоскан каждые 10 минут
# выжигал все адреса пула, после чего вторая половина бота приходила к пустому
# пулу и молчала. Кандидаты при этом повторяются от прогона к прогону, так что
# кэш убирает основную массу запросов.
STEAM_PRICE_KEY_PREFIX = "steamprice:"
STEAM_PRICE_TTL_SECONDS = 12 * 60 * 60

# Отдельный, куда более короткий срок для записей БЕЗ объёма продаж.
#
# Такая запись — след недоступности priceoverview: цена в ней есть (взята
# запасным путём из листингов), а ликвидности нет. Пролежав двенадцать часов,
# она переживает выздоровление эндпоинта и продолжает отвечать «продаж: ?»
# ещё полсуток после того, как узнать объём стало можно. Ровно это и
# наблюдалось: живой прокси уже работал, свежий запрос возвращал объём 41, а
# соседние предметы отвечали из кэша вопросительными знаками.
STEAM_PRICE_NO_VOLUME_TTL_SECONDS = 30 * 60
LOCAL_STEAM_PRICES_PATH = Path(__file__).parent / "steam_prices_local.json"


def _local_steam_prices_load() -> dict:
    if not LOCAL_STEAM_PRICES_PATH.exists():
        return {}
    try:
        return json.loads(LOCAL_STEAM_PRICES_PATH.read_text(encoding="utf-8"))
    except Exception:
        return {}


async def get_steam_prices_batch(names: list[str]) -> dict[str, dict]:
    """Кэшированные цены Steam: имя -> {'price', 'volume'}. Отсутствующие просто не попадают в результат."""
    if not names:
        return {}

    if REDIS_ENABLED:
        try:
            raw = await _redis_cmd("MGET", *[STEAM_PRICE_KEY_PREFIX + n for n in names])
            out = {}
            for name, value in zip(names, raw or []):
                if value:
                    try:
                        out[name] = json.loads(value)
                    except Exception:
                        pass
            return out
        except Exception:
            pass

    data = _local_steam_prices_load()
    now = time.time()
    out = {}
    for name in names:
        entry = data.get(name)
        if not entry:
            continue
        ttl = (
            STEAM_PRICE_TTL_SECONDS if entry.get("volume") is not None
            else STEAM_PRICE_NO_VOLUME_TTL_SECONDS
        )
        if (now - entry.get("updated_at", 0)) < ttl:
            out[name] = entry
    return out


async def get_steam_price_entry(name: str) -> dict | None:
    """Одна запись из кэша цен Steam целиком. None — записи нет."""
    if REDIS_ENABLED:
        try:
            raw = await _redis_cmd("GET", STEAM_PRICE_KEY_PREFIX + name)
            return json.loads(raw) if raw else None
        except Exception:
            pass
    entry = _local_steam_prices_load().get(name)
    return entry if isinstance(entry, dict) else None


async def set_steam_price(
    name: str, price: float, volume: int | None, median: float | None = None,
) -> None:
    """
    price — самая низкая ЗАЯВКА в стакане (сколько заплатишь прямо сейчас).
    median — медиана СОСТОЯВШИХСЯ продаж за сутки (почём реально уходило).

    Медиану храним отдельно и не путаем с ценой: это разные величины, и
    сравнивать их между собой нельзя. Заявка систематически ниже медианы
    сделок на ширину стакана — замер на двадцати предметах дал отношение 1.13
    (см. RATIO_EXPLAINABLE_BIAS в bot.py). Пока медианы здесь не было,
    /dips сравнивал заявку со средней за 30 дней и выдавал эти 13% спреда за
    просадку — на каждом предмете, даром.
    """
    now = time.time()
    entry = {"price": price, "volume": volume, "volume_at": now,
             "median": median, "updated_at": now}

    # ОБЪЁМ НЕ СТИРАЕМ НЕИЗВЕСТНОСТЬЮ.
    #
    # volume=None здесь не значит «продаж нет» — значит «спросить не вышло»:
    # цену взяли запасным путём из листингов, а priceoverview был недоступен
    # (кулдаун, 429, мёртвый прокси). Раньше такая запись затирала прежде
    # измеренный объём, и недоступность источника превращала УЖЕ ИЗВЕСТНОЕ
    # число в незнание. Дальше /orders отказывал «объём продаж неизвестен» по
    # предмету, объём которого мы отлично знали час назад.
    #
    # Теперь последнее измеренное значение переносится вперёд вместе с
    # моментом замера (volume_at). Возраст виден потребителю — пусть сам
    # решает, годится ли ему суточный объём вчерашней свежести; выбрасывать
    # его за него мы права не имеем.
    if volume is None:
        previous = await get_steam_price_entry(name)
        carried = previous.get("volume") if previous else None
        if carried is not None:
            entry["volume"] = carried
            entry["volume_at"] = previous.get("volume_at", previous.get("updated_at", 0))

    # Срок жизни считаем по СВЕЖЕМУ замеру, а не по перенесённому значению:
    # запись без нового объёма остаётся неполной, сколько бы старых чисел мы
    # в неё ни положили, и перезапросить её стоит скоро.
    ttl = (
        STEAM_PRICE_TTL_SECONDS if volume is not None
        else STEAM_PRICE_NO_VOLUME_TTL_SECONDS
    )
    if REDIS_ENABLED:
        try:
            await _redis_cmd(
                "SET", STEAM_PRICE_KEY_PREFIX + name,
                json.dumps(entry), "EX", str(ttl),
            )
            return
        except Exception:
            pass

    data = _local_steam_prices_load()
    data[name] = entry
    try:
        LOCAL_STEAM_PRICES_PATH.write_text(json.dumps(data, ensure_ascii=False), encoding="utf-8")
    except Exception:
        log.exception("не смог сохранить локальный кэш цен Steam")


async def get_market_settings(chat_id: int) -> dict:
    """
    Настройки сравнения с площадками (/markets).

    Значение None означает «не задано», и тогда действует значение по
    умолчанию из кода — так настройка отличается от осознанно выставленного
    нуля, что для порогов важно.
    """
    s = await _get_chat_settings(chat_id)
    return {
        "min_discount": s.get("mk_min_discount"),
        "max_discount": s.get("mk_max_discount"),
        "min_price": s.get("mk_min_price"),
        "min_profit": s.get("mk_min_profit"),
        "min_volume": s.get("mk_min_volume"),
        # Сколько экземпляров предмета выставлено на площадке. Ограничение
        # СВЕРХУ: сотни лотов означают ходовой товар, где разрыв цен обычно
        # либо дефект данных, либо исчезнет раньше, чем до него дойдут руки.
        "max_count": s.get("mk_max_count"),
        # Пауза между автоматическими прогонами /markets в минутах.
        # None — автопрогона нет, команда работает только вручную.
        "interval": s.get("mk_interval"),
    }


async def set_market_setting(chat_id: int, key: str, value) -> None:
    """key — одно из: min_discount, max_discount, min_price, min_profit, min_volume, max_count, interval."""
    allowed = {
        "min_discount", "max_discount", "min_price", "min_profit", "min_volume",
        "max_count", "interval",
    }
    if key not in allowed:
        raise ValueError(f"неизвестная настройка площадок: {key}")
    settings = await _get_chat_settings(chat_id)
    settings[f"mk_{key}"] = value
    await _save_chat_settings(chat_id, settings)


async def get_dips_settings(chat_id: int) -> dict:
    """
    Настройки поиска просадок.

    min_drop — просадка от месячной нормы, %
    interval — автопрогон, мин
    min_volume — минимум продаж, ШТУК В НЕДЕЛЮ (0 — фильтр выключен)
    min_price / max_price — диапазон цены предмета

    None в любом поле — не задано, действует значение по умолчанию из кода.
    Отдельно про min_volume: там None и 0 значат РАЗНОЕ. None — «не трогали,
    работает умолчание», 0 — «человек сознательно выключил фильтр». Свести их
    в одно значение нельзя: выключить фильтр стало бы невозможно.
    """
    s = await _get_chat_settings(chat_id)
    return {
        "min_drop": s.get("dip_min_drop"),
        "interval": s.get("dip_interval"),
        "min_volume": s.get("dip_min_volume"),
        "min_price": s.get("dip_min_price"),
        "max_price": s.get("dip_max_price"),
    }


async def set_dips_setting(chat_id: int, key: str, value) -> None:
    """key — одно из: min_drop, interval, min_volume, min_price, max_price."""
    allowed = {"min_drop", "interval", "min_volume", "min_price", "max_price"}
    if key not in allowed:
        raise ValueError(f"неизвестная настройка просадок: {key}")
    settings = await _get_chat_settings(chat_id)
    settings[f"dip_{key}"] = value
    await _save_chat_settings(chat_id, settings)


async def get_order_settings(chat_id: int) -> dict:
    """
    Настройки ордеров на покупку CSFloat.

    min_profit — целевая прибыль после комиссии Steam, %
    min_week_volume — минимум продаж в Steam, ШТУК В НЕДЕЛЮ
    min_price / max_price — диапазон цены предмета, $

    Ликвидность именно недельная, а не суточная: в /dips она такая же, и
    держать в двух командах разные единицы — верный способ однажды сравнить
    одно с другим. Внутрь планировщика число уезжает как есть.

    max_price работает ещё и потолком на один ордер: дороже верхней границы
    диапазона бот не предложит при всём желании.

    None в любом поле — не задано, действует умолчание из buy_orders.
    """
    s = await _get_chat_settings(chat_id)
    return {
        "min_profit": s.get("ord_min_profit"),
        "min_week_volume": s.get("ord_min_week_volume"),
        "min_price": s.get("ord_min_price"),
        "max_price": s.get("ord_max_price"),
        # Докуда дошёл обход каталога — см. bot._order_candidates_from_catalog.
        # Один прогон проверяет живьём лишь несколько десятков предметов, а в
        # ценовой полосе их тысячи; без метки каждый прогон разбирал бы одну и
        # ту же верхушку, и остальная полоса не проверялась бы никогда.
        "catalog_cursor": s.get("ord_catalog_cursor") or 0,
        # Настоящие ордера (см. order_desk): сколько всего денег бот держит в
        # своих ордерах, сколько ордеров разом и как часто их подправлять.
        # auto_minutes: None — по умолчанию, 0 — автоподдержка выключена.
        "budget": s.get("ord_budget"),
        "max_count": s.get("ord_max_count"),
        "auto_minutes": s.get("ord_auto_minutes"),
        # Разброс цены за месяц, % (см. pricing.SteamPrice.month_spread_pct).
        "max_month_spread": s.get("ord_max_month_spread"),
        # Сколько часов цена Steam считается свежей при постановке ордеров
        # (см. bot._orders_fresh_seconds). None — умолчание, полчаса.
        "fresh_hours": s.get("ord_fresh_hours"),
    }


async def set_order_setting(chat_id: int, key: str, value) -> None:
    """
    key — одно из: min_profit, min_week_volume, min_price, max_price,
    catalog_cursor, budget, max_count, auto_minutes, max_month_spread,
    fresh_hours.
    """
    allowed = {
        "min_profit", "min_week_volume", "min_price", "max_price",
        "catalog_cursor", "budget", "max_count", "auto_minutes",
        "max_month_spread", "fresh_hours",
    }
    if key not in allowed:
        raise ValueError(f"неизвестная настройка ордеров: {key}")
    settings = await _get_chat_settings(chat_id)
    settings[f"ord_{key}"] = value
    await _save_chat_settings(chat_id, settings)


# ---------------------------------------------------------------------------
# Ордера на покупку, поставленные ботом
#
# Источник правды о самих ордерах — CSFloat (/me/buy-orders): ордер мог
# исполниться, его могли снять на сайте. Здесь хранится только то, чего
# CSFloat не знает: какие из ордеров поставил БОТ (их он вправе
# переставлять и снимать, ручные — нет), до какой цены его можно поднимать и
# откуда он взялся.
# ---------------------------------------------------------------------------

BOT_ORDERS_KEY_PREFIX = "botorders:"
LOCAL_BOT_ORDERS_PATH = Path(__file__).parent / "bot_orders_local.json"


class StorageUnavailable(RuntimeError):
    """Хранилище не ответило, и подменить его ответ пустотой нельзя."""


def _local_bot_orders_load() -> dict:
    if LOCAL_BOT_ORDERS_PATH.exists():
        try:
            return json.loads(LOCAL_BOT_ORDERS_PATH.read_text(encoding="utf-8"))
        except Exception:
            return {}
    return {}


async def get_bot_orders(chat_id: int) -> dict[str, dict]:
    """
    Ордера, поставленные ботом: {id ордера на CSFloat: запись}.

    Сбой чтения — исключение StorageUnavailable, а НЕ пустой словарь. Пустой
    реестр значит «бот ничего не ставил», и с таким ответом постановка решила
    бы, что бюджет свободен, а поддержка — что ордера бросать некому. Урок
    тот же, что с вотчлистом: молча подменённый ответ хранилища однажды уже
    стёр данные.
    """
    if REDIS_ENABLED:
        try:
            raw = await _redis_cmd("GET", BOT_ORDERS_KEY_PREFIX + str(chat_id))
        except Exception as e:
            raise StorageUnavailable(f"хранилище не ответило: {e}") from None
        if not raw:
            return {}
        data = json.loads(raw)
        return data if isinstance(data, dict) else {}
    return _local_bot_orders_load().get(str(chat_id), {})


# ---------------------------------------------------------------------------
# Замок на все копии бота разом
#
# asyncio.Lock держит только свой процесс. А копий бывает несколько: Render
# при каждом деплое несколько секунд держит старую и новую вместе, а
# 2026-10-24 в логах нашлись три разных сервиса с одним ботом. Для ордеров
# это опасно по-настоящему: две копии, переставляющие один ордер разом, —
# это два новых ордера на одни деньги. Поэтому всё, что меняет ордера, берёт
# ещё и этот замок — один на всех, в Upstash.
# ---------------------------------------------------------------------------

LOCK_KEY_PREFIX = "lock:"

# Снять замок, только если он всё ещё наш: чужой (наш истёк, его взяла
# другая копия) трогать нельзя. Одной командой, чтобы между проверкой и
# удалением никто не вклинился.
_RELEASE_SCRIPT = (
    "if redis.call('get', KEYS[1]) == ARGV[1] then "
    "return redis.call('del', KEYS[1]) else return 0 end"
)


async def acquire_lock(name: str, ttl_seconds: int) -> str | None:
    """
    Взять замок. Возвращает метку владельца или None — замок у другой копии.

    Без Upstash замок только локальный: хранилища, общего для копий, нет, а
    копия с локальным файлом одна. Сбой Upstash — StorageUnavailable: не
    знать, свободно ли, хуже, чем знать, что занято.
    """
    token = secrets.token_hex(8)
    if not REDIS_ENABLED:
        return token
    try:
        result = await _redis_cmd(
            "SET", LOCK_KEY_PREFIX + name, token, "NX", "PX", str(int(ttl_seconds * 1000)),
        )
    except Exception as e:
        raise StorageUnavailable(f"замок не взят — хранилище не ответило: {e}") from None
    return token if result == "OK" else None


async def release_lock(name: str, token: str) -> None:
    """Отпустить свой замок. Не вышло — истечёт сам по сроку."""
    if not REDIS_ENABLED:
        return
    try:
        await _redis_cmd("EVAL", _RELEASE_SCRIPT, "1", LOCK_KEY_PREFIX + name, token)
    except Exception:
        log.warning("замок %s не отпущен — истечёт сам", name, exc_info=True)


async def save_bot_orders(chat_id: int, orders: dict[str, dict]) -> None:
    """Записать реестр целиком. Сбой — StorageUnavailable, вызывающий сообщает."""
    value = json.dumps(orders, ensure_ascii=False)
    if REDIS_ENABLED:
        try:
            await _redis_cmd("SET", BOT_ORDERS_KEY_PREFIX + str(chat_id), value)
            return
        except Exception as e:
            raise StorageUnavailable(f"хранилище не приняло запись: {e}") from None
    data = _local_bot_orders_load()
    if orders:
        data[str(chat_id)] = orders
    else:
        data.pop(str(chat_id), None)
    LOCAL_BOT_ORDERS_PATH.write_text(json.dumps(data, ensure_ascii=False), encoding="utf-8")


# ---------------------------------------------------------------------------
# История цен: накопленный минимум и активность по каждому предмету.
#
# Хранится ШАРДАМИ, а не одним ключом. Записей около тридцати тысяч, и целиком
# они дают пару мегабайт — больше, чем разумно класть в одно значение Upstash.
# Шард выбирается по хэшу имени, поэтому предмет всегда попадает в тот же
# кусок, и сливать их между собой не нужно.
# ---------------------------------------------------------------------------

PRICE_HISTORY_KEY_PREFIX = "pricehist:"
PRICE_HISTORY_SHARDS = 8
LOCAL_PRICE_HISTORY_PATH = Path(__file__).parent / "price_history_local.json"


def _history_shard(name: str) -> int:
    """
    Номер шарда по имени предмета.

    Берём встроенный hash? Нет: он рандомизируется между запусками процесса
    (PYTHONHASHSEED), и после каждого рестарта предмет уезжал бы в другой
    шард, теряя накопленное. Нужна устойчивая функция.
    """
    return zlib.crc32(name.encode("utf-8")) % PRICE_HISTORY_SHARDS


async def get_price_history() -> dict:
    """Вся накопленная история: market_hash_name -> компактный список полей."""
    if REDIS_ENABLED:
        try:
            keys = [f"{PRICE_HISTORY_KEY_PREFIX}{i}" for i in range(PRICE_HISTORY_SHARDS)]
            raws = await _redis_cmd("MGET", *keys)
            out = {}
            for raw in raws or []:
                if raw:
                    try:
                        out.update(json.loads(raw))
                    except Exception:
                        log.warning("история цен: шард не разобрался, пропускаю")
            return out
        except Exception:
            log.warning("история цен: Upstash недоступен, читаю локальный файл")

    if LOCAL_PRICE_HISTORY_PATH.exists():
        try:
            return json.loads(LOCAL_PRICE_HISTORY_PATH.read_text(encoding="utf-8"))
        except Exception:
            return {}
    return {}


async def save_price_history(history: dict) -> bool:
    """
    Записать историю. True — сохранено в Upstash (переживёт передеплой).

    Возвращаем именно этот факт, а не «получилось ли вообще»: локальный файл
    на Render эфемерен, и сохранение в него означает, что накопленное умрёт на
    следующем деплое. Вызывающий должен иметь возможность об этом сказать.
    """
    if REDIS_ENABLED:
        try:
            shards: list[dict] = [{} for _ in range(PRICE_HISTORY_SHARDS)]
            for name, row in history.items():
                shards[_history_shard(name)][name] = row
            commands = [
                ["SET", f"{PRICE_HISTORY_KEY_PREFIX}{i}",
                 json.dumps(shard, ensure_ascii=False, separators=(",", ":"))]
                for i, shard in enumerate(shards)
            ]
            results = await _redis_pipeline(commands)
            if any(isinstance(r, dict) and "error" in r for r in results):
                raise RuntimeError(f"pipeline вернул ошибку: {results}")
            return True
        except Exception:
            log.exception("история цен: не удалось записать в Upstash")

    try:
        LOCAL_PRICE_HISTORY_PATH.write_text(
            json.dumps(history, ensure_ascii=False, separators=(",", ":")),
            encoding="utf-8",
        )
    except Exception:
        log.exception("история цен: не удалось записать локальный файл")
    return False


# ---------------------------------------------------------------------------
# Снимок цен Steam (см. steam_snapshot): самый дешёвый лот по каждому скину.
#
# Пятнадцать тысяч цен — около мегабайта JSON, больше, чем стоит класть в одно
# значение Upstash, поэтому те же восемь шардов, что у истории цен. Метка
# (время сбора, сколько цен) лежит отдельно: по ней бот за одну команду
# понимает, сменился ли снимок, и не перечитывает мегабайт на каждом /orders.
# ---------------------------------------------------------------------------

STEAM_SNAPSHOT_KEY_PREFIX = "steamsnap:"
STEAM_SNAPSHOT_META_KEY = "steamsnap:meta"
LOCAL_STEAM_SNAPSHOT_PATH = Path(__file__).parent / "steam_snapshot_local.json"


def _local_snapshot_load() -> dict:
    if LOCAL_STEAM_SNAPSHOT_PATH.exists():
        try:
            return json.loads(LOCAL_STEAM_SNAPSHOT_PATH.read_text(encoding="utf-8"))
        except Exception:
            return {}
    return {}


async def save_steam_snapshot(meta: dict, prices: dict[str, list]) -> None:
    """
    Записать снимок. Сбой — StorageUnavailable: человек прислал файл и должен
    узнать, что он не сохранился, а не обнаружить это через сутки.

    Метка пишется ПОСЛЕДНЕЙ: пока шарды не записаны все, читатели видят
    прежнюю метку и держат прежний снимок, а не смесь двух.
    """
    if REDIS_ENABLED:
        shards: list[dict] = [{} for _ in range(PRICE_HISTORY_SHARDS)]
        for name, row in prices.items():
            shards[_history_shard(name)][name] = row
        try:
            for i, shard in enumerate(shards):
                await _redis_cmd(
                    "SET", f"{STEAM_SNAPSHOT_KEY_PREFIX}{i}",
                    json.dumps(shard, ensure_ascii=False, separators=(",", ":")),
                )
            await _redis_cmd("SET", STEAM_SNAPSHOT_META_KEY, json.dumps(meta))
        except Exception as e:
            raise StorageUnavailable(f"снимок цен не записан: {e}") from None
        return
    LOCAL_STEAM_SNAPSHOT_PATH.write_text(
        json.dumps({"meta": meta, "prices": prices}, ensure_ascii=False,
                   separators=(",", ":")),
        encoding="utf-8",
    )


async def has_chat_data() -> bool:
    """Есть ли в базе данные хоть одного чата: настройки, ордера или вотчлист."""
    if not REDIS_ENABLED:
        return False
    for prefix in (DEFAULTS_KEY_PREFIX, BOT_ORDERS_KEY_PREFIX, WATCHLIST_KEY_PREFIX):
        if await _redis_cmd("KEYS", prefix + "*"):
            return True
    return False


async def restore_keys(entries: dict) -> int:
    """
    Записать ключи из резервной копии (rdb_restore.parse): {ключ: (тип,
    значение, срок в мс или None)}. По команде на строку, по две на
    множество/хэш/список. Истёкшие пропускаются. Возвращает число записанных.
    """
    if not REDIS_ENABLED:
        raise StorageUnavailable("Upstash не подключён — восстанавливать некуда")
    now_ms = time.time() * 1000
    written = 0
    dec = lambda b: b.decode("utf-8")
    for key, (kind, value, expire_ms) in entries.items():
        if expire_ms is not None and expire_ms <= now_ms:
            continue
        k = dec(key)
        ttl = ["PX", str(int(expire_ms - now_ms))] if expire_ms is not None else []
        if kind == "string":
            await _redis_cmd("SET", k, dec(value), *ttl)
        else:
            await _redis_cmd("DEL", k)
            if kind == "set":
                await _redis_cmd("SADD", k, *[dec(m) for m in value])
            elif kind == "hash":
                await _redis_cmd("HSET", k, *[dec(x) for kv in value.items() for x in kv])
            elif kind == "list":
                await _redis_cmd("RPUSH", k, *[dec(x) for x in value])
            else:
                continue
            if ttl:
                await _redis_cmd("PEXPIRE", k, ttl[1])
        written += 1
    return written


async def get_steam_snapshot_meta() -> dict | None:
    """Метка снимка: время сбора и число цен. Сбой Upstash — исключение наружу."""
    if REDIS_ENABLED:
        raw = await _redis_cmd("GET", STEAM_SNAPSHOT_META_KEY)
        return json.loads(raw) if raw else None
    return _local_snapshot_load().get("meta")


async def get_steam_snapshot() -> tuple[dict, dict[str, list]] | None:
    """Снимок целиком: (метка, {имя: [цена в центах, лотов]}). None — его нет."""
    if REDIS_ENABLED:
        keys = [STEAM_SNAPSHOT_META_KEY] + [
            f"{STEAM_SNAPSHOT_KEY_PREFIX}{i}" for i in range(PRICE_HISTORY_SHARDS)
        ]
        raw = await _redis_cmd("MGET", *keys)
        if not raw or not raw[0]:
            return None
        prices: dict[str, list] = {}
        for part in raw[1:]:
            if part:
                prices.update(json.loads(part))
        return json.loads(raw[0]), prices
    data = _local_snapshot_load()
    if not data.get("meta"):
        return None
    return data["meta"], data.get("prices", {})


def settings_degraded(chat_id: int) -> bool:
    """Последнее чтение настроек чата сорвалось и отдало запасную копию."""
    return REDIS_ENABLED and chat_id in _degraded_settings


async def all_chat_ids_with_settings(*, strict: bool = False) -> list[int]:
    """
    Чаты, у которых вообще есть сохранённые настройки — нужно, чтобы понять,
    кому слать арбитраж (он не привязан к вотчлисту: сканируется весь рынок).
    """
    if REDIS_ENABLED:
        try:
            keys = await _redis_cmd("KEYS", DEFAULTS_KEY_PREFIX + "*")
            out = []
            for k in keys or []:
                raw_id = k.split(":", 1)[-1]
                try:
                    out.append(int(raw_id))
                except ValueError:
                    continue
            return out
        except Exception:
            # strict — для восстановления джоб на старте: пустой локальный файл
            # там неотличим от «чатов нет», и все автоджобы молча пропадали бы.
            if strict:
                raise
    return [int(x) for x in _local_defaults_load().keys() if str(x).lstrip("-").isdigit()]


# ---------------------------------------------------------------------------
# Вотчлист /watchadd: список предметов на автоскан по расписанию + интервал,
# по chat_id. Тот же паттерн хранения (Upstash + локальный fallback), что и
# остальное состояние — переживает рестарт/редеплой на Render.
# ---------------------------------------------------------------------------

WATCHLIST_KEY_PREFIX = "watchlist:"
WATCHLIST_CHATS_INDEX_KEY = "watchlist_chats_index"  # Redis SET всех chat_id с вотчлистом — для восстановления джобов после рестарта
LOCAL_WATCHLIST_PATH = Path(__file__).parent / "watchlist_local.json"


def _local_watchlist_load() -> dict:
    if LOCAL_WATCHLIST_PATH.exists():
        try:
            return json.loads(LOCAL_WATCHLIST_PATH.read_text(encoding="utf-8"))
        except Exception:
            return {}
    return {}


def _local_watchlist_save(data: dict) -> None:
    LOCAL_WATCHLIST_PATH.write_text(json.dumps(data, ensure_ascii=False), encoding="utf-8")


# Записи вотчлиста, прочитанные НЕ из Upstash, а с локального запасного пути.
#
# Хранятся по id объекта словаря: нужно отличить «это настоящие данные» от
# «это то, что удалось наскрести», причём отличить уже после возврата.
_degraded_watchlists: set[int] = set()


async def _get_watchlist_entry(chat_id: int) -> dict:
    """
    Запись вотчлиста чата. При сбое Upstash отдаёт локальную копию — и
    ПОМЕЧАЕТ её как неполноценную.

    Зачем пометка. Прежде сбой чтения глотался молча (`except: pass`), и
    вызывающий не мог отличить настоящий список от того, что осталось в файле
    контейнера. Файл этот живёт до ближайшего передеплоя и легко бывает
    устаревшим или обрезанным.

    Во что это обошлось 2026-09-19. /scanall прочитал список ДВАЖДЫ: команда
    для сообщения «начинаю скан 635 предмет(ов)», и сам прогон — для плана.
    Второе чтение сорвалось, молча вернуло локальную копию, и бот отсканировал
    114 предметов вместо 635, отчитавшись «Готово» без единой ошибки. Со
    стороны неотличимо от честно проверенного списка.

    Вторая беда опаснее первой и до сих пор просто не выстрелила:
    _save_watchlist_entry берёт за основу эту же запись. Сорвись чтение перед
    добавлением предмета — и в Upstash уехал бы обрезанный список, то есть
    сбой сети СТИРАЛ БЫ вотчлист. Поэтому запись, добытая запасным путём,
    теперь помечена, и писать поверх неё нельзя.
    """
    if REDIS_ENABLED:
        try:
            raw = await _redis_cmd("GET", WATCHLIST_KEY_PREFIX + str(chat_id))
            return json.loads(raw) if raw else {}
        except Exception:
            log.warning(
                "вотчлист chat_id=%s: Upstash не ответил, беру локальную копию. "
                "Она может быть устаревшей или неполной",
                chat_id, exc_info=True,
            )
    entry = _local_watchlist_load().get(str(chat_id), {})
    if REDIS_ENABLED:
        _degraded_watchlists.add(id(entry))
    return entry


def watchlist_entry_is_degraded(entry: dict) -> bool:
    """Досталась ли эта запись запасным путём, а не из Upstash."""
    return id(entry) in _degraded_watchlists


async def _save_watchlist_entry(chat_id: int, **updates) -> None:
    """
    Обновляет только переданные поля записи, остальные сохраняет как были.
    Раньше запись собиралась заново из фиксированного набора полей, и каждое
    новое поле приходилось протаскивать через все вызовы — легко было случайно
    затереть соседнее. Теперь достаточно передать то, что меняется.
    """
    entry = await _get_watchlist_entry(chat_id)
    if watchlist_entry_is_degraded(entry):
        # Записывать поверх недочитанного — значит стереть настоящий список.
        # Лучше отказать в изменении: предмет можно добавить ещё раз, а
        # потерянные шестьсот восстанавливать неоткуда.
        raise RuntimeError(
            "не удалось прочитать вотчлист из Upstash — изменение отменено, "
            "чтобы не затереть список неполной копией. Попробуй ещё раз"
        )
    entry.update(updates)
    value = json.dumps(entry, ensure_ascii=False)

    if REDIS_ENABLED:
        try:
            await _redis_cmd("SET", WATCHLIST_KEY_PREFIX + str(chat_id), value)
            await _redis_cmd("SADD", WATCHLIST_CHATS_INDEX_KEY, str(chat_id))
            return
        except Exception:
            pass  # тоже падаем на локальный файл, чтобы данные не потерялись

    data = _local_watchlist_load()
    data[str(chat_id)] = entry
    _local_watchlist_save(data)


async def get_watchlist_bundle(chat_id: int) -> dict:
    """
    Все три списка чата ОДНИМ чтением: обычный, флоат и приоритетный.

    Зачем отдельная функция. get_watchlist, get_float_watchlist и
    get_hot_watchlist делают КАЖДЫЙ свой поход в Upstash за одной и той же
    записью. В /scanall их шесть на команду (три в обработчике, три в
    прогоне), и любой может молча выродиться в локальную копию.

    Ровно это и случилось 2026-09-19. Список в Upstash был цел — 635
    предметов, — а одна команда показала три разных числа:

        объявлено 635 ... но подсказки про /hot нет   -> hot прочитался пустым
        план на 114, ошибок ноль                      -> items выродились
        следующий запуск объявил 580, подсказка есть  -> выродилось другое

    Ни одно из чисел не было враньём по отдельности: просто каждое пришло из
    своего похода, а походы независимы. Одно чтение убирает расхождение по
    построению, а не по удаче, и заодно экономит пять запросов из шести.
    """
    entry = await _get_watchlist_entry(chat_id)
    return {
        "items": entry.get("items", []),
        "float_items": entry.get("float_items", []),
        "hot_items": entry.get("hot_items", []),
        "paused": bool(entry.get("paused")),
        # Досталась ли запись запасным путём. Вызывающий решает, можно ли ей
        # пользоваться: для скана неполный список хуже, чем никакого.
        "degraded": watchlist_entry_is_degraded(entry),
    }


async def get_watchlist(chat_id: int) -> list[str]:
    """Список предметов (market_hash_name) в вотчлисте чата — охота по стикерам."""
    return (await _get_watchlist_entry(chat_id)).get("items", [])


async def set_watchlist(chat_id: int, items: list[str]) -> None:
    await _save_watchlist_entry(chat_id, items=items)


async def get_float_watchlist(chat_id: int) -> list[str]:
    """
    Отдельный список предметов под охоту за редким флоатом (/floatadd).
    Намеренно не смешан с обычным вотчлистом: флоат интересен на конкретных
    скинах, а гонять его по всему списку — лишняя работа и лишний шум.
    """
    return (await _get_watchlist_entry(chat_id)).get("float_items", [])


async def set_float_watchlist(chat_id: int, items: list[str]) -> None:
    await _save_watchlist_entry(chat_id, float_items=items)


async def get_hot_watchlist(chat_id: int) -> list[str]:
    """
    Приоритетные предметы: их сканируем КАЖДЫЙ цикл, остальные — по кругу.

    Живёт в той же записи, что вотчлист и список флоата, а не отдельным ключом:
    все три читаются в начале каждого прогона, и разносить их по ключам значило
    бы три похода в Upstash вместо одного.
    """
    return (await _get_watchlist_entry(chat_id)).get("hot_items", [])


async def set_hot_watchlist(chat_id: int, items: list[str]) -> None:
    await _save_watchlist_entry(chat_id, hot_items=items)


async def get_rotation(chat_id: int) -> tuple[int, Optional[int]]:
    """
    (позиция курсора по «остальным», сколько их брать за цикл).

    Курсор переживает перезапуск намеренно: иначе после каждого передеплоя
    Render круг начинался бы заново с первого предмета, и хвост списка не
    проверялся бы никогда.
    """
    entry = await _get_watchlist_entry(chat_id)
    return int(entry.get("cold_cursor", 0)), entry.get("cold_per_cycle")


async def set_rotation_cursor(chat_id: int, cursor: int) -> None:
    await _save_watchlist_entry(chat_id, cold_cursor=int(cursor))


async def set_cold_per_cycle(chat_id: int, value: Optional[int]) -> None:
    await _save_watchlist_entry(chat_id, cold_per_cycle=value)


async def get_watch_paused(chat_id: int) -> bool:
    """Приостановлен ли автоскан вотчлиста (/watchpause). Сам список при этом сохраняется."""
    return bool((await _get_watchlist_entry(chat_id)).get("paused"))


async def set_watch_paused(chat_id: int, paused: bool) -> None:
    await _save_watchlist_entry(chat_id, paused=paused)


async def all_watchlist_chat_ids(*, strict: bool = False) -> list[int]:
    """Все chat_id, у которых когда-либо был непустой вотчлист — для восстановления джобов после рестарта бота."""
    if REDIS_ENABLED:
        try:
            result = await _redis_cmd("SMEMBERS", WATCHLIST_CHATS_INDEX_KEY)
            return [int(x) for x in (result or [])]
        except Exception:
            if strict:
                raise
    return [int(x) for x in _local_watchlist_load().keys()]


# ---------------------------------------------------------------------------
# Дедупликация офферов автоскана вотчлиста: не слать один и тот же лот
# повторно в один чат, если его уже присылали в пределах TTL.
#
# Срок хранения разный и это намеренно. Конкретный экземпляр предмета на Steam
# Market никуда не девается неделями: его переставляют в цене, снимают и
# выставляют заново, и каждый раз это тот же самый скин с тем же флоатом и теми
# же наклейками — присылать его снова нечего. Поэтому у находок вотчлиста
# WATCH_OFFER_TTL_SECONDS = 7 дней.
#
# А вот у площадок, просадок и арбитража в ключ входит цена: повторное
# уведомление там приходит только когда предмет реально подешевел, и это
# новость, а не повтор. Им длинный срок не нужен, у них остаётся 5 часов.
# Отдельно стоят «предупреждения» (инвентарь закрыт, CSFloat блокирует IP) —
# им длинный срок прямо вреден: неделю молчать о том, что функция не работает,
# нельзя.
# ---------------------------------------------------------------------------

SENT_OFFER_KEY_PREFIX = "sentoffer:"
SENT_OFFER_TTL_SECONDS = 5 * 60 * 60  # 5 часов
WATCH_OFFER_TTL_SECONDS = 7 * 24 * 60 * 60  # 7 дней
LOCAL_SENT_OFFERS_PATH = Path(__file__).parent / "sent_offers_local.json"


def _local_sent_offers_load() -> dict:
    if LOCAL_SENT_OFFERS_PATH.exists():
        try:
            return json.loads(LOCAL_SENT_OFFERS_PATH.read_text(encoding="utf-8"))
        except Exception:
            return {}
    return {}


def _local_sent_offers_save(data: dict) -> None:
    # Храним МОМЕНТ ИСТЕЧЕНИЯ, а не момент отправки: у разных ключей теперь
    # разный TTL, и по одному только времени отправки прочитать срок уже нельзя.
    #
    # Заодно выкидываем протухшее. Без этого файл рос бы вечно: раньше срок был
    # один и короткий, и на это можно было закрыть глаза, с недельным — уже нет.
    now = time.time()
    alive = {k: v for k, v in data.items() if v > now}
    LOCAL_SENT_OFFERS_PATH.write_text(json.dumps(alive, ensure_ascii=False), encoding="utf-8")


async def was_offer_sent_recently(chat_id: int, offer_key: str) -> bool:
    """True, если этот же оффер уже отправляли в этот чат и запись ещё не истекла."""
    full_key = f"{SENT_OFFER_KEY_PREFIX}{chat_id}:{offer_key}"

    if REDIS_ENABLED:
        try:
            return bool(await _redis_cmd("EXISTS", full_key))
        except Exception:
            pass

    expires_at = _local_sent_offers_load().get(full_key)
    return expires_at is not None and expires_at > time.time()


async def filter_new_offers(chat_id: int, offer_keys: list[str]) -> list[bool]:
    """
    Пачкой: для каждого ключа True, если такой оффер этому чату ещё НЕ слали.

    Порядок ответа совпадает с порядком offer_keys. Смысл ровно тот же, что у
    was_offer_sent_recently (только с обратным знаком), но одним запросом на
    весь лот вместо одного запроса на каждый оффер.
    """
    if not offer_keys:
        return []

    full_keys = [f"{SENT_OFFER_KEY_PREFIX}{chat_id}:{k}" for k in offer_keys]

    if REDIS_ENABLED:
        try:
            results = await _redis_pipeline([["EXISTS", k] for k in full_keys])
            if len(results) != len(full_keys):
                raise RuntimeError(f"pipeline вернул {len(results)} ответов на {len(full_keys)} команд")
            out = []
            for entry in results:
                if isinstance(entry, dict) and "error" in entry:
                    raise RuntimeError(f"pipeline вернул ошибку: {entry['error']}")
                exists = entry.get("result") if isinstance(entry, dict) else entry
                out.append(not bool(exists))
            return out
        except Exception:
            log.warning("filter_new_offers: Upstash недоступен, проверяю по локальному файлу", exc_info=True)

    data = _local_sent_offers_load()
    now = time.time()
    return [not (data.get(k) is not None and data[k] > now) for k in full_keys]


async def mark_offers_sent(
    chat_id: int, offer_keys: list[str], ttl: int = SENT_OFFER_TTL_SECONDS,
) -> None:
    """
    Пачкой: отметить сразу несколько офферов отправленными (один pipeline вместо SET на каждый).

    ttl — на сколько секунд замолчать по этим ключам. Находкам вотчлиста
    передают WATCH_OFFER_TTL_SECONDS (неделя), остальным подходит умолчание.
    """
    if not offer_keys:
        return

    full_keys = [f"{SENT_OFFER_KEY_PREFIX}{chat_id}:{k}" for k in offer_keys]

    if REDIS_ENABLED:
        try:
            results = await _redis_pipeline(
                [["SET", k, "1", "EX", str(ttl)] for k in full_keys]
            )
            if any(isinstance(r, dict) and "error" in r for r in results):
                raise RuntimeError(f"pipeline вернул ошибку хотя бы по одной команде: {results}")
            return
        except Exception:
            log.warning("mark_offers_sent: Upstash недоступен, пишу в локальный файл", exc_info=True)

    data = _local_sent_offers_load()
    expires_at = time.time() + ttl
    for k in full_keys:
        data[k] = expires_at
    _local_sent_offers_save(data)


async def mark_offer_sent(
    chat_id: int, offer_key: str, ttl: int = SENT_OFFER_TTL_SECONDS,
) -> None:
    full_key = f"{SENT_OFFER_KEY_PREFIX}{chat_id}:{offer_key}"

    if REDIS_ENABLED:
        try:
            await _redis_cmd("SET", full_key, "1", "EX", str(ttl))
            return
        except Exception:
            pass

    data = _local_sent_offers_load()
    data[full_key] = time.time() + ttl
    _local_sent_offers_save(data)


# ---------------------------------------------------------------------------
# Кулдаун Steam после 429 (см. steam_client.py), отдельно по областям —
# "listings" (/render/, вотчлист/сканы) и "pricing" (priceoverview/
# market-search, цена стикера) — у Steam это независимые лимиты, бан в одной
# не должен блокировать другую. Раньше жил только в переменных процесса — на
# каждом рестарте/редеплое Render бот "забывал" про ещё не снятый бан и тут
# же пробовал снова, получал новый 429 и тем самым продлевал реальный бан на
# стороне Steam. Храним по тому же паттерну, что и остальное состояние,
# чтобы кулдаун переживал рестарт процесса.
# ---------------------------------------------------------------------------

STEAM_COOLDOWN_KEY_PREFIX = "steam_cooldown:"
LOCAL_PRICE_RULER_PATH = Path(__file__).parent / "price_ruler_local.json"
PRICE_RULER_KEY = "price_ruler"


async def get_price_ruler() -> dict:
    """{источник: [отношения оценки к реальной цене]} — см. price_ruler.py."""
    if REDIS_ENABLED:
        try:
            raw = await _redis_cmd("GET", PRICE_RULER_KEY)
            return json.loads(raw) if raw else {}
        except Exception:
            pass
    if LOCAL_PRICE_RULER_PATH.exists():
        try:
            return json.loads(LOCAL_PRICE_RULER_PATH.read_text(encoding="utf-8"))
        except Exception:
            return {}
    return {}


async def set_price_ruler(samples: dict) -> None:
    value = json.dumps(samples, ensure_ascii=False)
    if REDIS_ENABLED:
        try:
            await _redis_cmd("SET", PRICE_RULER_KEY, value)
            return
        except Exception:
            pass
    LOCAL_PRICE_RULER_PATH.write_text(value, encoding="utf-8")


LOCAL_STEAM_COOLDOWN_PATH = Path(__file__).parent / "steam_cooldown_local.json"


def _local_steam_cooldown_load() -> dict:
    if LOCAL_STEAM_COOLDOWN_PATH.exists():
        try:
            return json.loads(LOCAL_STEAM_COOLDOWN_PATH.read_text(encoding="utf-8"))
        except Exception:
            return {}
    return {}


def _local_steam_cooldown_save(data: dict) -> None:
    LOCAL_STEAM_COOLDOWN_PATH.write_text(json.dumps(data, ensure_ascii=False), encoding="utf-8")


async def get_steam_cooldown(scope: str) -> Optional[dict]:
    """{'cooldown_until': epoch-секунды (time.time()), 'consecutive_429': int} либо None."""
    if REDIS_ENABLED:
        try:
            raw = await _redis_cmd("GET", STEAM_COOLDOWN_KEY_PREFIX + scope)
            return json.loads(raw) if raw else None
        except Exception:
            pass

    return _local_steam_cooldown_load().get(scope)


def steam_cooldown_owner() -> str:
    """
    Чей адрес заработал паузу Steam: метка копии (LOG_COPY_TAG на VPS, хост
    Render). Пауза — свойство IP, и копия на другом адресе её не наследует:
    2026-12-20 бот на VPS поднял из базы паузы адреса Render и первые 40 минут
    не трогал Steam, который новому адресу отвечал 200.
    """
    copy = os.environ.get("LOG_COPY_TAG", "").strip()
    if not copy:
        url = os.environ.get("RENDER_EXTERNAL_URL", "")
        copy = url.split("//", 1)[-1].split(".", 1)[0]
    return copy or "local"


async def set_steam_cooldown(scope: str, cooldown_until: float, consecutive_429: int) -> None:
    value = json.dumps(
        {"cooldown_until": cooldown_until, "consecutive_429": consecutive_429,
         "owner": steam_cooldown_owner()}, ensure_ascii=False
    )

    if REDIS_ENABLED:
        try:
            await _redis_cmd("SET", STEAM_COOLDOWN_KEY_PREFIX + scope, value)
            return
        except Exception:
            pass

    data = _local_steam_cooldown_load()
    data[scope] = json.loads(value)
    _local_steam_cooldown_save(data)

