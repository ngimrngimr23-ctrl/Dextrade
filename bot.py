"""
Telegram-бот.

Поверхность команд устроена так: ДЕЙСТВИЯ — командами, ПОРОГИ — кнопками.

    /start     меню: сканы, списки, состояние, пороги, прокси
    /scanall   прогнать оба списка прямо сейчас
    /scan      разовая проверка одного предмета
    /watch     вотчлист по стикерам: показать, добавить, убрать, пауза
    /float     охота за флоатом: список + «/float чек» по конкретному скину
    /setarb    арбитраж CSFloat: порог, интервал, сброс кулдауна
    /arbnow    проверить арбитраж немедленно
    /markets   сравнить Steam со сторонними площадками
    /inv       инвентарь: оценить и следить за ростом цен
    /proxyadd  добавить прокси без передеплоя
    /help      справочник (собирается из реестра COMMANDS, не пишется руками)

Разделение не косметическое. Действие ты знаешь заранее, и напечатать его
быстрее, чем открыть меню; порог трогают раз в месяц, у него числовой
параметр, и синтаксис к следующему разу забывается. Живой пример: /setdefaults
5 7 задавала «минимум наклеек $5» и «доплата не выше 7% их стоимости», причём
второе число регулярно читали как «лот дороже голого скина на 7%» — разные
вещи, разница в деньгах кратная. Кнопка с подписью и примером в долларах эту
ошибку делает невозможной.

Старые имена (watchadd, floatlist, setdefaults, arbreset и ещё два десятка)
работают как прежде — они перечислены в COMMANDS и просто убраны из меню
Telegram.

Резервный ручной путь, если Steam не отвечает (например, IP на кулдауне
после 429): /scanfile <ссылка> — бот пришлёт ссылку на JSON, его надо
сохранить в браузере (Ctrl+S) и прислать файлом. Файл можно слать и без
команды.

Запуск:
    export TG_BOT_TOKEN=твой_токен_от_BotFather
    pip install -r requirements.txt
    python bot.py
"""

import asyncio
import csv
import datetime as dt
from collections import Counter
import functools
import hashlib
import html as html_module
import io
import json
import logging
import math
import envcfg
import buy_orders
import price_ruler
import os
import re
import secrets
import statistics
import tempfile
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import NamedTuple
from urllib.parse import quote

import aiohttp
from telegram import BotCommand, InlineKeyboardButton, InlineKeyboardMarkup, InputMediaPhoto, Update
from telegram.error import Conflict, RetryAfter, TelegramError, TimedOut
from telegram.ext import (
    Application,
    CallbackQueryHandler,
    CommandHandler,
    ContextTypes,
    MessageHandler,
    filters,
)

from steam_client import (
    MANUAL_REQUEST_INTERVAL,
    reset_steam_priority,
    set_steam_priority,
    MIN_REQUEST_INTERVAL,
    fetch_all_listings,
    fetch_order_book,
    login_status as steam_login_status,
    login_active as steam_login_active,
    traffic_totals as steam_traffic_totals,
    market_hash_name_from_url,
    render_url,
    _parse_listings_html,
    RENDER_COUNT,
    STEAM_PROXY_URL,
    SteamRateLimited,
    steam_cooldown_remaining,
    blocking_cooldown,
    load_persisted_cooldown,
    take_throttle_wait,
    take_lock_wait,
    lane_totals as steam_lane_totals,
    parse_totals as steam_parse_totals,
    parse_sample as steam_parse_sample,
    request_totals as steam_request_totals,
    retry_totals as steam_retry_totals,
    KNOWN_SCOPES as STEAM_SCOPES,
    reset_cooldown as steam_reset_cooldown,
)
from csgo_api import search_items as search_csgo_items
from http_session import close_session as close_http_session
from inventory import InventoryError, fetch_inventory, resolve_steamid
from pricing import (
    get_sticker_prices,
    ingest_manual_prices,
    clear_manual_prices,
    manual_prices_count,
    get_csgotrader_price_details,
    get_steam_market_price_retrying,
    STEAM_POOL,
)
import analyzer
import market_watch
import steam_client
import steam_fx
import steam_login
import steam_pace
from analyzer import (
    find_offers, find_float_offers, find_arbitrage_offers,
    Offer, STREAK_THRESHOLD, STEAM_FEE_MULTIPLIER,
)
from cs_inspect import decode_inspect_link
from prewarm import prewarm_loop
from storage import (
    get_chat_defaults,
    set_chat_defaults,
    get_streak_markup,
    get_sticker_ratio,
    set_sticker_ratio,
    get_watch_gap,
    set_watch_gap,
    set_streak_markup,
    get_price_filter,
    set_price_filter,
    get_float_filter,
    set_float_filter,
    get_float_ranges,
    set_float_ranges,
    get_float_markup,
    set_float_markup,
    get_watchlist,
    set_watchlist,
    get_float_watchlist,
    get_hot_watchlist,
    set_hot_watchlist,
    set_rotation_cursor,
    set_float_watchlist,
    get_watch_paused,
    set_watch_paused,
    all_watchlist_chat_ids,
    was_offer_sent_recently,
    filter_new_offers,
    mark_offers_sent,
    get_all_chat_settings,
    SENT_OFFER_TTL_SECONDS,
    WATCH_OFFER_TTL_SECONDS,
    get_market_settings,
    set_market_setting,
    get_dips_settings,
    get_order_settings,
    set_order_setting,
    get_bot_orders,
    StorageUnavailable,
    get_steam_price_entry,
    get_watchlist_bundle,
    set_dips_setting,
    get_price_history,
    redis_call_total,
    save_price_history,
    get_steam_prices_batch,
    set_steam_price,
    get_extra_proxies,
    save_extra_proxies,
    get_inventory_steamid,
    set_inventory_steamid,
    get_inventory_growth,
    set_inventory_growth,
    get_inventory_baseline,
    save_inventory_baseline,
    mark_offer_sent,
    get_arb_settings,
    set_arb_setting,
    all_chat_ids_with_settings,
    settings_degraded,
)
import csfloat_client
import market_prices
import menu
import order_desk
import csfloat_prices
import steam_history
import steam_snapshot
import rdb_restore
import storage
import pricing
import dips
import price_history
import logsetup
import logship
import scan_digest
import scan_errors
import scan_profile
import proxy_pool
import sih_client
from csfloat_client import CSFloatError, CSFloatRateLimited

# Логи идут в три места сразу: stdout (панель Render, как было), файл с
# ротацией и кольцо в памяти. Ради /logs — чтобы разбор сбоя не начинался с
# ручного копирования из панели. Секреты вычищаются на выходе, см. logsetup.
logsetup.setup(logging.INFO)
log = logging.getLogger("steam_bot")

# Какая версия кода реально запущена. Render кладёт коммит в RENDER_GIT_COMMIT.
#
# Без этой строки «задеплоилось или нет» приходится выяснять окольно — по тому,
# печатает ли бот новый текст сообщения. Именно так и вышло 2026-09-08: коммит
# лежал в main, процесс перезапустился через минуту после пуша, а работал всё
# равно старый код, и понять это удалось только по фразе в чате. Одна строка в
# логе отвечает на вопрос сразу.
def _git_commit() -> str:
    """Коммит из самой папки с кодом — на VPS (deploy/), где RENDER_GIT_COMMIT нет."""
    try:
        import subprocess
        out = subprocess.run(
            ["git", "-C", os.path.dirname(os.path.abspath(__file__)), "rev-parse", "--short=7", "HEAD"],
            capture_output=True, text=True, timeout=5,
        )
        return out.stdout.strip()
    except Exception:
        return ""


DEPLOYED_COMMIT = (os.environ.get("RENDER_GIT_COMMIT", "")[:7] or _git_commit()
                   or "неизвестно")
DEPLOYED_BRANCH = os.environ.get("RENDER_GIT_BRANCH", "") or ("main" if not os.environ.get("RENDER") else "")


def deployed_version() -> str:
    return DEPLOYED_COMMIT + (f" ({DEPLOYED_BRANCH})" if DEPLOYED_BRANCH else "")

# httpx на INFO печатает полный URL каждого запроса к Telegram, а токен бота —
# часть этого URL. То есть весь лог Render, включая любой кусок, отправленный
# в переписку или в тикет, содержит рабочий токен. Полезного в этих строках
# ничего: успешный sendMessage и так виден по результату, а ошибки PTB
# логирует сам.
logging.getLogger("httpx").setLevel(logging.WARNING)
logging.getLogger("httpcore").setLevel(logging.WARNING)

# Состояние активных /scanfile-сессий по chat_id. В памяти процесса —
# сессия живёт, пока бот не перезапустится; для одного скана этого достаточно,
# долговременно ничего хранить тут не нужно.
_file_sessions: dict[int, dict] = {}

# Дефолты мин$ стикеров / макс% наценки по chat_id, задаются командой /setdefaults.
# Хранятся в storage.py (Upstash + локальный fallback — тот же паттерн, что и
# цены стикеров), поэтому переживают рестарт/редеплой бота, в отличие от
# обычного dict в памяти процесса.
DEFAULT_MIN_VALUE = 5.0
DEFAULT_MAX_MARKUP = 7.0

# /setfloatfilter: сколько лотов на предмет проверяем на флоат. Декодирование
# теперь полностью локальное (см. cs_inspect.py, PR с фиксом masked-формата) —
# лишних запросов не стоит, поэтому смысла ограничиваться дешёвыми лотами нет:
# берём все 100 (это и есть максимум, который Steam вообще отдаёт за раз).
FLOAT_CHECK_TOP_N = 100

# Сколько предметов вотчлиста обрабатывать одновременно.
#
# Это НЕ разрешение слать в Steam чаще: темп запросов держит троттлинг в
# steam_client, и он один на весь процесс. Смысл в другом — убрать простой.
# Раньше цикл был строго последовательным: пауза 4 с, запрос, ответ, разбор,
# шесть походов в Upstash, и только потом следующий предмет. Обязательными
# были только 4 секунды, остальные 2-3 добавлялись сверху. Теперь пока по
# одному предмету идёт разбор, запрос по следующему уже отправлен.
#
# Четырёх полос хватает с запасом: на паузе в 2 секунды и ~3 секундах работы
# на предмет очередь заполняется двумя-тремя, четвёртая — про запас на случай
# медленного ответа Steam.
SCAN_CONCURRENCY = envcfg.env_int("SCAN_CONCURRENCY", 4)

# /proxycheck: сколько адресов проверять одновременно и до скольких печатать
# построчный список. Ограничения нужны только для больших пулов — само
# количество прокси ничем не ограничено.
PROXYCHECK_CONCURRENCY = envcfg.env_int("PROXYCHECK_CONCURRENCY", 10)
PROXYCHECK_DETAIL_LIMIT = envcfg.env_int("PROXYCHECK_DETAIL_LIMIT", 20)

# /floatcheck: с какой разницы медиан считать, что за флоат реально доплачивают.
# Ниже этого — шум выборки: на проде AWP | Black Nile (FN) с флоатом 0.00585
# стоил на 0.8% дороже обычного, и называть это наценкой было бы враньём.
FLOATCHECK_MEANINGFUL_PREMIUM_PCT = envcfg.env_float("FLOATCHECK_MEANINGFUL_PREMIUM_PCT", 10)

# Ожидание выбора варианта после неоднозначного поиска по названию (несколько
# степеней износа и т.п.) — chat_id -> {"results": [...], "min_value":..., "max_markup":...}
_pending_search: dict[int, dict] = {}

# chat_id -> True, пока активен режим "жду прайс-лист стикеров" (включается
# командой /pricefile). Следующие документы от этого chat_id идут в
# ingest_manual_prices, а не в обычный парсинг листингов, пока не пришлют
# /scan или /scanfile (это выключает режим автоматически).
_pricefile_mode: set[int] = set()

# Вотчлист /watchadd: список предметов сканируется по расписанию джобой
# watchlist_scan_job, результат шлётся в чат только если нашлись офферы
# (без "ничего не подошло" на каждый тик — иначе бот спамил бы постоянно).
# Интервал автоскана вотчлиста больше не настраивается вручную. Сам прогон
# списка уже безопасно троттлится изнутри (throttle_steam_request — пауза
# MIN_REQUEST_INTERVAL секунд между ЛЮБЫМИ двумя запросами к Steam, см.
# steam_client.py), поэтому не нужно ЕЩЁ РАЗ закладывать это же время в
# интервал между прогонами — только дублировало бы задержку. Следующий
# прогон стартует через фиксированную паузу WATCH_GAP_MINUTES ПОСЛЕ
# завершения предыдущего (см. _schedule_watchlist_job/watchlist_scan_job),
# так что полный цикл для большого списка и так растягивается за счёт
# того, что сам прогон дольше — отдельно множить паузу на число предметов
# не нужно.
WATCH_GAP_MINUTES = 2.0  # пауза между концом одного прогона и началом следующего
WATCHLIST_JOB_PREFIX = "watchlist_scan_"
WATCHLIST_ITEM_DELAY_SECONDS = 3  # пауза между предметами внутри одного тика, чтобы не долбить Steam пачкой сразу

# --- Кросс-маркет арбитраж (CSFloat против Steam) ---------------------------
# Отдельная джоба, не связанная с вотчлистом: сканируется весь рынок CSFloat
# подряд, а не заранее заданный список предметов — ошибки в цене обычно как
# раз там, где ты бы не догадался посмотреть. К Steam при этом не ходим вообще:
# цена Steam приходит внутри ответа CSFloat (см. csfloat_client.py).
ARB_JOB_PREFIX = "arb_scan_"
# Интервал автоскана. Считается от объёма прогона и бюджета прокси — см.
# ARB_TARGET_LISTINGS. При 10 000 лотов и 7 адресах меньше ~9 минут ставить
# нельзя: квота кончится на середине часа.
ARB_INTERVAL_MINUTES = envcfg.env_float("ARB_INTERVAL_MINUTES", 10)
# Сколько лотов просматривать за один прогон.
#
# 10 000 — это 200 запросов (потолок эндпоинта 50 лотов на страницу). Столько
# стало можно, потому что лимит CSFloat считается ПО АДРЕСУ: 200 запросов в час
# на каждый резидентный прокси.
#
# СЛЕДИ ЗА БЮДЖЕТОМ при изменении. Один прогон = target/50 запросов, и в час их
# уходит столько же, умноженное на 60/ARB_INTERVAL_MINUTES. Бюджет — 200 на
# каждый адрес в пуле. При 10 000 лотов и 7 адресах помещается 7 прогонов в
# час, то есть интервал не может быть меньше ~9 минут; при 5 минутах квота
# кончится на середине часа и остаток времени бот будет молчать.
ARB_TARGET_LISTINGS = envcfg.env_int("ARB_TARGET_LISTINGS", 1500)

# Запросы, которые автоскан арбитража НЕ тратит на широкий скан.
#
# Из них оплачивается вторая половина его работы: добор страницы по скидке
# (_add_top_discount_page) и проверка кандидатов. Плюс запас на ручные
# команды — /orders и /csfloatapi ходят в тот же ключ, и если автоскан
# выбирает окно досуха, им не остаётся ничего.
ARB_SCAN_RESERVE = envcfg.env_int("ARB_SCAN_RESERVE", 30)

# Ниже этого прогон бессмысленен: несколько страниц не дадут картины рынка,
# а запросы спишутся. Лучше пропустить круг и дождаться сброса окна.
ARB_SCAN_MIN_LISTINGS = envcfg.env_int("ARB_SCAN_MIN_LISTINGS", 250)

# Окно прайс-листа для ВТОРОГО мнения о цене. Только суточное, без отката на
# более старые: недельная и тем более месячная цена подтверждает не сегодняшнюю
# стоимость, а прошлую, и как проверка справки CSFloat не годится.
#
# На покрытие это больше не влияет: основной источник — reference.base_price,
# он есть у каждого лота. Отсутствие суточного окна означает лишь, что второго
# мнения по этому предмету нет.
ARB_PRICE_WINDOW = "last_24h"

# Чем сортировать выдачу CSFloat при скане.
#
# most_recent — свежевыставленные лоты. Так и надо, и вот почему.
#
# Сначала стояло highest_discount: казалось разумным просить у площадки сразу
# самое выгодное. На практике этот список почти не обновляется — за час в нём
# меняется 5-6 позиций, и скан раз за разом приносил одни и те же лоты. Причина
# простая: лот с настоящей скидкой живёт минуты, его выкупают. Значит всё, что
# ДОЛГО висит в топе по скидке, — это не выгода, а лоты, у которых сломан
# ориентир: справочная цена завышена, скидка бумажная. Сортировка по скидке
# гарантированно поднимает наверх именно их.
#
# Со свежими лотами наоборот: недооценённый лот попадает к нам в первые минуты
# после выставления, когда его ещё можно купить. Скидку считаем сами (см.
# _fill_steam_prices и find_arbitrage_offers), а не доверяем чужой сортировке.
ARB_SORT_BY = os.environ.get("ARB_SORT_BY", "most_recent")

# Сколько страниц выдачи «по скидке» добирать сверх широкого скана. См.
# _add_top_discount_page — там же основание, почему одна, а не сортировка целиком.
ARB_DISCOUNT_PAGES = envcfg.env_int("ARB_DISCOUNT_PAGES", 1)

# На сколько процентных пунктов ослабить порог на этапе ОТБОРА кандидатов.
#
# Порог у пользователя один, но применяется он дважды: к оценке (кого вообще
# рассматривать) и к живой цене Steam (кого слать). Ко второму претензий нет —
# там настоящее число. А первое даже после приведения к общей линейке остаётся
# оценкой с разбросом: замеры 2026-09-13 дали перекос от 1.00 до 1.46 при
# медиане 1.16, то есть по отдельному предмету поправка может как недотянуть,
# так и перетянуть.
#
# Если применять к оценке тот же порог, перетянутые кандидаты выпадают ДО
# проверки и шанса оправдаться не получают. На тех же пятнадцати замерах так
# терялся единственный по-настоящему годный лот: Nomad Knife с оценочными
# 35.6% при пороге 35% после поправки становился 25.3% и не доживал до
# проверки — хотя живая цена дала бы 35.7%.
#
# Поэтому отбор идёт с запасом, а решает по-прежнему проверка. Цена запаса
# невелика: лишние кандидаты не рассылаются, они лишь встают в очередь, из
# которой живые запросы забирают восемь штук по достоверности.
ARB_PREFILTER_MARGIN_PCT = envcfg.env_float("ARB_PREFILTER_MARGIN_PCT", 10.0)

# Максимальное расхождение между прайс-листом csgotrader и собственной
# справочной ценой CSFloat (reference.base_price), при котором цене ещё можно
# верить. Источники независимы, поэтому согласие — сильный довод, а расхождение
# вдвое означает, что один из них ошибается, и понять какой невозможно.
# 25% выбрано так, чтобы обычная разница в методике не мешала, а случай
# «$28.18 против $12» отсекался гарантированно.
ARB_SOURCE_GAP_PCT = 25.0

# Сколько кандидатов проверять живой ценой Steam за прогон.
#
# Раньше стояло 15 — под размер сообщения. Это была ошибка: отбор ранжирует
# кандидатов по ОЦЕНКЕ, а она может врать вдвое, поэтому кандидат под номером
# двадцать вполне мог оказаться лучшей находкой после проверки — и не
# проверялся никогда. Проверять надо всех кандидатов, а показывать лучших
# пятнадцать УЖЕ ПОСЛЕ проверки.
#
# Потолок всё равно нужен, потому что priceoverview отвечает по одному
# предмету, а Steam банит за темп. Восемьдесят при шести адресах — это меньше
# минуты, при одном адресе около пяти.
ARB_VERIFY_LIMIT = envcfg.env_int("ARB_VERIFY_LIMIT", 80)

# Сколько находок с площадок проверять живой ценой Steam за раз.
MARKETS_VERIFY_LIMIT = envcfg.env_int("MARKETS_VERIFY_LIMIT", 25)

# Потолок ЖИВЫХ запросов к Steam за один прогон — общий для обоих каналов.
#
# priceoverview лимитирован жёстко, и проверять каждого кандидата живьём
# оказалось нерабочей схемой: автоскан арбитража каждые 10 минут выжигал все
# адреса пула на полчаса, после чего /markets приходила к пустому пулу и
# молчала. Два канала дрались за один ресурс и проигрывали оба.
#
# Восемь запросов на прогон — это около 50 в час на весь бот, что Steam
# переносит спокойно. Остальное берётся из кэша, а он наполняется постепенно:
# кандидаты от прогона к прогону в основном одни и те же.
STEAM_LIVE_BUDGET = envcfg.env_int("STEAM_LIVE_BUDGET", 8)
# Сколько не перезапрашивать цену, у которой нет объёма продаж, если её
# только что спросили: объёма Steam не дал, и повтор вернёт то же самое.
# Сколько ждать pdftotext на присланном PDF, прежде чем сдаться.
PDFTOTEXT_TIMEOUT = envcfg.env_float("PDFTOTEXT_TIMEOUT", 60.0)
STEAM_VOLUME_RETRY_SECONDS = envcfg.env_int("STEAM_VOLUME_RETRY_SECONDS", 30 * 60)

# Минимум продаж в Steam за сутки, чтобы находка считалась реализуемой.
# Без этого «выгода» бумажная: предмет, который не продаётся, не перепродать
# ни за какую цену. Объёма продаж в прайс-листах нет вовсе — только у Steam.
MARKETS_MIN_VOLUME = envcfg.env_int("MARKETS_MIN_VOLUME", 5)

# Порог спреда по умолчанию, пока пользователь не задал свой через /setmarkets.
MARKETS_DEFAULT_DISCOUNT = envcfg.env_float("MARKETS_DEFAULT_DISCOUNT", 20)

# Пропускать ли StatTrak-предметы в сканах вотчлиста (/scanall и автоскан).
# Отключается переменной окружения без правки кода: SKIP_STATTRAK=0.
SKIP_STATTRAK = os.environ.get("SKIP_STATTRAK", "1") not in ("0", "false", "no", "")
_arb_running: set[int] = set()

# chat_id -> идёт прогон вотчлиста прямо сейчас — защита от наложения тиков,
# если сканирование всех предметов не укладывается в заданный интервал.
_watchlist_running: set[int] = set()
SCAN_RUNNING_TEXT = (
    "Скан уже идёт: открываю лоты по одному, чтобы Steam не закрыл доступ. "
    "Находки приходят сразу, запускать ничего не нужно.")

# То же для /markets и /dips. Раньше замков тут не было и они были не нужны:
# при max_concurrent_updates=1 два прогона физически не могли пойти
# одновременно — второй ждал в очереди апдейтов. С concurrent_updates(True)
# очередь пропала, и без замка «набрал команду, пока идёт автопрогон» дало бы
# два одновременных прохода по каталогу и двойной расход живых запросов к
# Steam на одно и то же.
_markets_running: set[int] = set()
_dips_running: set[int] = set()


async def _get_watch_interval(chat_id: int) -> float:
    saved = await get_watch_gap(chat_id)
    return saved if saved is not None else WATCH_GAP_MINUTES


def _schedule_watchlist_job(job_queue, chat_id: int, interval_minutes: float, delay_seconds: float | None = None) -> None:
    """
    Ставит СЛЕДУЮЩИЙ прогон вотчлиста одноразовой джобой (run_once), не
    периодической (run_repeating). watchlist_scan_job сам перепланирует
    следующий запуск через interval_minutes ПОСЛЕ своего завершения — так
    прогоны никогда не накладываются друг на друга, даже если сканирование
    всего списка не укладывается в заданный интервал (было видно в логах:
    "maximum number of running instances reached" на run_repeating).
    delay_seconds — необязательная задержка первого запуска, отличная от
    самого интервала (не используется сейчас, но на будущее).
    """
    for job in job_queue.get_jobs_by_name(f"{WATCHLIST_JOB_PREFIX}{chat_id}"):
        job.schedule_removal()
    job_queue.run_once(
        watchlist_scan_job,
        when=delay_seconds if delay_seconds is not None else interval_minutes * 60,
        data={"chat_id": chat_id},
        name=f"{WATCHLIST_JOB_PREFIX}{chat_id}",
    )


async def _get_defaults(chat_id: int) -> tuple[float, float]:
    d = await get_chat_defaults(chat_id)
    if d is None:
        return DEFAULT_MIN_VALUE, DEFAULT_MAX_MARKUP
    return d["min_value"], d["max_markup"]


class ScanSettings(NamedTuple):
    """
    Все настройки чата, которые нужны при отборе офферов, одним объектом.

    Зачем: раньше _compute_offers дёргала пять отдельных геттеров
    (get_streak_markup, get_sticker_ratio, get_price_filter, get_float_filter,
    get_float_markup), и каждый уходил в Upstash отдельным HTTP-запросом за
    ОДНИМ И ТЕМ ЖЕ JSON-блоком настроек. На прогоне вотчлиста в 110 предметов
    это 550 запросов на ровном месте, причём выстроенных в цепочку: пока идёт
    один, скан стоит.

    Настройки за время прогона не меняются, поэтому читаются один раз в начале
    (_load_scan_settings) и передаются вниз. Кто настройки не передал — прочтёт
    их сам, но всё равно одним запросом вместо пяти.
    """

    min_value: float
    max_markup: float
    streak_markup: float | None
    sticker_ratio: float | None
    min_price: float | None
    max_price: float | None
    float_low: float | None
    float_high: float | None
    float_markup: float | None
    # Внешние границы диапазонов: нижняя у FN, верхняя у BS. None — граница
    # открыта, то есть прежнее поведение (от нуля / до единицы).
    float_low_min: float | None = None
    float_high_max: float | None = None

    @classmethod
    def from_raw(cls, raw: dict) -> "ScanSettings":
        return cls(
            min_value=raw.get("min_value", DEFAULT_MIN_VALUE),
            max_markup=raw.get("max_markup", DEFAULT_MAX_MARKUP),
            streak_markup=raw.get("streak_markup"),
            sticker_ratio=raw.get("sticker_ratio"),
            min_price=raw.get("min_price"),
            max_price=raw.get("max_price"),
            float_low=raw.get("float_low_max"),
            float_high=raw.get("float_high_min"),
            float_markup=raw.get("float_markup_pct"),
            float_low_min=raw.get("float_low_min"),
            float_high_max=raw.get("float_high_max"),
        )


async def _load_scan_settings(chat_id: int) -> ScanSettings:
    """Один поход в хранилище за всем блоком настроек чата."""
    return ScanSettings.from_raw(await get_all_chat_settings(chat_id))


def _split_args(args: list[str]) -> tuple[str, float | None, float | None]:
    """
    Разбирает аргументы команды вида <ссылка_или_название> [мин$] [макс%].
    Название предмета может состоять из нескольких слов ("AK-47 | Slate"),
    поэтому отделяем от хвоста не больше двух чисел, а всё остальное
    считаем ссылкой/названием.
    """
    remaining = list(args)
    trailing: list[float] = []
    while remaining and len(trailing) < 2:
        try:
            trailing.insert(0, float(remaining[-1]))
            remaining.pop()
        except ValueError:
            break
    query_or_url = " ".join(remaining)
    min_value = trailing[0] if len(trailing) >= 1 else None
    max_markup = trailing[1] if len(trailing) >= 2 else None
    return query_or_url, min_value, max_markup


async def _resolve_market_hash_name(
    update: Update, raw: str, mode: str, min_value: float, max_markup: float
) -> str | None:
    """
    Если raw — ссылка на Steam Market, достаёт market_hash_name из неё напрямую.
    Если это текст (на английском — русской базы у ByMykel/CSGO-API нет) —
    ищет предмет по открытой базе ByMykel/CSGO-API (не через Steam, так что
    не подвержено блокировке датацентровых IP). При нескольких подходящих вариантах (разный износ
    и т.п.) присылает пронумерованный список, сохраняет ожидание выбора
    (mode/min/max) и возвращает None — выбор придёт следующим сообщением
    и обработается в handle_text_selection.
    Возвращает market_hash_name, если однозначно определился, иначе None.
    """
    if raw.startswith("http://") or raw.startswith("https://"):
        try:
            return market_hash_name_from_url(raw)
        except Exception:
            await update.message.reply_text(
                "Не смог разобрать ссылку. Дай ссылку вида .../market/listings/730/<предмет>"
            )
            return None

    try:
        results = await search_csgo_items(raw)
    except Exception as e:
        await update.message.reply_text(
            f"Не смог найти «{raw}» в базе предметов: {e}\n\n"
            f"Попробуй прислать прямую ссылку на предмет вместо названия."
        )
        return None

    if not results:
        await update.message.reply_text(
            f"Ничего не нашёл по «{raw}». Поиск по названию работает только "
            f"на английском (например AK-47 | Slate) — база на русском не "
            f"публикуется. Либо пришли ссылку на предмет напрямую."
        )
        return None

    if len(results) == 1:
        return results[0]["hash_name"]

    # несколько вариантов — просим выбрать номер, продолжим в handle_text_selection
    chat_id = update.effective_chat.id
    _pending_search[chat_id] = {
        "results": results,
        "mode": mode,
        "min_value": min_value,
        "max_markup": max_markup,
    }
    lines = [f"Нашёл несколько вариантов по «{raw}», ответь номером:\n"]
    for i, r in enumerate(results[:8], start=1):
        lines.append(f"{i}. {r['name']}")
    await update.message.reply_text("\n".join(lines))
    return None


async def _proceed_scan(update: Update, market_hash_name: str, min_value: float, max_markup: float):
    await update.message.reply_text(f"Тяну лоты по «{market_hash_name}»… это может занять пару минут.")
    try:
        listings = await fetch_all_listings(market_hash_name)
    except Exception as e:
        log.exception("fetch_all_listings failed")
        if STEAM_PROXY_URL:
            await update.message.reply_text(
                f"Не смог получить листинги через прокси: {e}\n\n"
                f"Проверь, что воркер {STEAM_PROXY_URL} жив и доступен."
            )
        else:
            await update.message.reply_text(
                f"Не смог получить листинги: {e}\n\n"
                f"Steam блокирует запросы бота (частая история для облачных IP) — "
                f"попробуй /scanfile вместо /scan, там ты сам качаешь JSON из браузера."
            )
        return
    await _run_analysis(update, listings, min_value, max_markup, market_hash_name)


async def _proceed_scanfile(update: Update, market_hash_name: str, min_value: float, max_markup: float):
    chat_id = update.effective_chat.id
    _file_sessions[chat_id] = {
        "market_hash_name": market_hash_name,
        "min_value": min_value,
        "max_markup": max_markup,
        "listings": [],
        "next_start": 0,
        "total_count": None,
    }
    first_url = render_url(market_hash_name, 0)
    second_url = render_url(market_hash_name, RENDER_COUNT)
    await update.message.reply_text(
        f"Ок, собираю «{market_hash_name}» по файлам.\n\n"
        f"Steam всегда отдаёт максимум {RENDER_COUNT} лотов за раз, даже если попросить "
        f"больше — так что вот сразу 2 страницы (первые {RENDER_COUNT * 2} лотов), "
        f"чтобы не бегать за каждой по одной:\n\n"
        f"1. Открой в браузере:\n{first_url}\n"
        f"2. Сохрани страницу как .json (Ctrl+S) или PDF\n"
        f"3. Пришли файл сюда — результат посчитаю сразу же\n\n"
        f"И вторая страница:\n{second_url}\n"
        f"(сохрани и пришли так же, можно сразу оба файла подряд)\n\n"
        f"Дальше можно прислать ещё страниц позже, когда будет время — "
        f"офферы каждый раз пересчитаются заново."
    )


async def handle_text_selection(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """
    Свободный текст: либо значение порога, которого ждёт меню, либо номер
    варианта после неоднозначного поиска по названию.

    Порядок важен. Ожидание порога проверяется первым: если чат ждёт число
    для настройки, трактовать это сообщение как номер предмета нельзя — оба
    ожидания выглядят одинаково («пришли число»), и перепутать их значит
    молча применить ввод не туда.
    """
    if await _handle_pending_setting(update, context):
        return
    if await _handle_pending_input(update, context):
        return

    chat_id = update.effective_chat.id
    pending = _pending_search.get(chat_id)
    if not pending:
        return  # нет ожидающего выбора — это просто обычное сообщение, игнорируем

    text = (update.message.text or "").strip()
    try:
        idx = int(text)
    except ValueError:
        await update.message.reply_text("Ответь номером варианта из списка выше.")
        return

    results = pending["results"]
    if not (1 <= idx <= len(results)):
        await update.message.reply_text(f"Номер должен быть от 1 до {len(results)}.")
        return

    del _pending_search[chat_id]
    market_hash_name = results[idx - 1]["hash_name"]
    min_value = pending["min_value"]
    max_markup = pending["max_markup"]

    # Разбор ПО ИМЕНИ режима, без ветки "всё остальное".
    #
    # Раньше здесь стояло `if mode == "scan" ... else scanfile`, и это была
    # мина: любой новый режим молча уезжал в ручной сбор файлов. На ней и
    # подорвался /floatcheck — пользователь выбирал номер варианта и получал
    # инструкцию «сохрани страницу как .json и пришли файл», не имевшую к
    # его команде никакого отношения.
    mode = pending["mode"]
    if mode == "scan":
        await _proceed_scan(update, market_hash_name, min_value, max_markup)
    elif mode == "scanfile":
        await _proceed_scanfile(update, market_hash_name, min_value, max_markup)
    elif mode == "floatcheck":
        await _proceed_floatcheck(update, market_hash_name, pending.get("float"))
    else:
        log.error("handle_text_selection: неизвестный режим %r — обработчик не найден", mode)
        await update.message.reply_text(
            f"Внутренняя ошибка: не знаю, что делать с режимом {mode!r}. "
            "Повтори команду заново."
        )


def _decode_floats(listings: list, limit: int | None = None) -> dict[str, float]:
    """
    Пытается раскодировать флоат ЛОКАЛЬНО (без единого сетевого запроса) —
    см. cs_inspect.py. С марта 2026 часть inspect-ссылок самодостаточна (флоат
    зашит в саму ссылку), часть ещё старого формата — для тех локально взять
    флоат неоткуда, просто пропускаем без похода куда-либо.
    limit=None — по всем переданным лотам (для уже отобранных офферов их
    единицы), иначе — только по первым limit самым дешёвым.

    Диагностика различает "нечего декодировать" (старый формат) и "декодер
    не справился" — раньше оба случая сливались в одно сообщение, из-за чего
    баг в самом декодере (пропущенное URL-декодирование) выглядел как
    "у Steam старый формат ссылок". Урок тот же, что с лимитами Steam:
    логировать факты, а не свою интерпретацию.
    """
    candidates = listings if limit is None else listings[:limit]
    to_check = [l for l in candidates if l.inspect_link]
    if not to_check:
        return {}

    result: dict[str, float] = {}
    reasons: dict[str, int] = {}
    sample_failed = None
    for listing in to_check:
        info, reason = decode_inspect_link(listing.inspect_link)
        reasons[reason] = reasons.get(reason, 0) + 1
        if info is not None:
            result[listing.inspect_link] = info["floatvalue"]
        elif sample_failed is None:
            # образец берём с ЛЮБОЙ неудачи, не только legacy — в прошлый раз
            # выборка только по legacy оставила нас без данных ровно тогда,
            # когда они были нужнее всего (все ошибки были decode_error)
            sample_failed = listing.inspect_link[:160]

    log.info(
        "cs_inspect: раскодировано %d из %d inspect-ссылок (по причинам: %s)",
        len(result), len(to_check), reasons,
    )
    if sample_failed and not result:
        log.info("cs_inspect: пример нераспознанной ссылки: %s", sample_failed)
    return result


async def _compute_offers(
    chat_id: int,
    listings,
    min_value: float,
    max_markup: float,
    *,
    check_stickers: bool = True,
    check_floats: bool = True,
    settings: ScanSettings | None = None,
    profile=None,
    floor_price: float | None = None,
):
    """
    Общая логика для /scan, /scanfile и автоскана вотчлиста: цены стикеров -> офферы.

    check_stickers / check_floats — что именно искать в этом предмете. Автоскан
    держит два независимых списка (обычный вотчлист /watchadd и список под охоту
    за флоатом /floatadd), поэтому для конкретного предмета может быть нужно
    только одно из двух. Ручные /scan и /scanfile считают всё — там пользователь
    сам назвал предмет, значит интересно и то, и другое.

    settings — уже прочитанные настройки чата. Прогон вотчлиста читает их один
    раз на весь список и передаёт сюда; кто не передал, прочтёт сам (см.
    ScanSettings — там же, зачем это вообще понадобилось).

    floor_price — цена голого скина, если listings начинаются не с самого дешёвого
    лота (автоскан открывает порции из середины списка).
    """
    if settings is None:
        settings = await _load_scan_settings(chat_id)
    streak_markup = settings.streak_markup
    sticker_ratio = settings.sticker_ratio
    min_price, max_price = settings.min_price, settings.max_price
    float_low, float_high = settings.float_low, settings.float_high
    float_markup = settings.float_markup

    # Ключи собираем множеством: один и тот же стикер на десяти лотах стоит
    # одного поиска цены, а не десяти.
    all_sticker_keys = {s for l in listings for s in l.stickers}
    with scan_profile.Phase(profile, "stickers"):
        sticker_prices = await get_sticker_prices(all_sticker_keys) if all_sticker_keys else {}

    # Флоат для ОХОТЫ (фильтр) считаем только когда фильтр задан и предмет за
    # этим следит — незачем декодировать все лоты, если результат никому не
    # нужен. А вот показать флоат на уже отобранных по стикерам офферах можно
    # всегда: декодирование локальное, сетевых запросов не делает, и офферов
    # обычно единицы.
    with scan_profile.Phase(profile, "analysis"):
        float_offers = []
        if check_floats and float_low is not None and float_high is not None and listings:
            top_floats = _decode_floats(listings, limit=FLOAT_CHECK_TOP_N)
            if top_floats:
                float_offers = find_float_offers(
                    listings, top_floats, float_low, float_high,
                    max_markup_pct=float_markup,
                    float_low_min=settings.float_low_min if settings.float_low_min is not None else 0.0,
                    float_high_max=settings.float_high_max if settings.float_high_max is not None else 1.0,
                    floor_price=floor_price,
                )
                # /setpricefilter — про любой оффер, не только стикерный: без этого
                # находки по флоату приходили и за $1800 при фильтре до $100.
                float_offers = [
                    o for o in float_offers
                    if (min_price is None or o.price >= min_price)
                    and (max_price is None or o.price <= max_price)
                ]

        offers = []
        if check_stickers:
            offers = find_offers(
                listings, sticker_prices, min_value, max_markup,
                streak_max_markup_pct=streak_markup, min_price=min_price, max_price=max_price,
                min_sticker_ratio=sticker_ratio, floor_price=floor_price,
            )
        if offers:
            matched_links = {o.inspect_link for o in offers if o.inspect_link}
            sticker_floats = _decode_floats([l for l in listings if l.inspect_link in matched_links])
            for offer in offers:
                if offer.inspect_link:
                    offer.float_value = sticker_floats.get(offer.inspect_link)

        # Лот мог подойти сразу по обоим критериям — показываем его один раз,
        # как стикерный оффер (там больше данных, и флоат теперь тоже виден).
        seen_links = {o.inspect_link for o in offers if o.inspect_link}
        float_offers = [o for o in float_offers if o.inspect_link not in seen_links]

    return offers + float_offers, sticker_prices


def _wear_tag(o, i: int) -> str:
    """« (затёрта 49%)» после цены наклейки; у целой — пусто."""
    wear = o.sticker_wear
    if not o.worn or i >= len(o.worn) or not o.worn[i] or wear is None:
        return ""
    return f" (затёрта {wear[i] * 100:.0f}%)"


def _format_offers_chunks(offers, sticker_prices, market_hash_name: str | None) -> list[str]:
    """Готовые куски текста (HTML) под лимит Telegram ~4096 символов — шлются по одному reply_text/send_message."""
    header = f"Найдено {len(offers)} офферов (цена голого скина ≈${offers[0].floor_price:.2f})"
    if market_hash_name:
        item_url = render_url(market_hash_name, 0).split("/render/")[0]
        header += f'\n<a href="{html_module.escape(item_url)}">Страница предмета на Steam Market</a>'
    header += (
        "\n\n<i>Инспект-ссылка открывает точно этот экземпляр предмета "
        "(float/паттерн/стикеры) в клиенте Steam — это не ссылка на покупку, "
        "прямых ссылок на конкретный лот Steam не даёт.</i>"
    )
    lines = [header]

    for o in offers[:20]:
        if o.found_by_float:
            # находка чисто по флоату — стикерная наценка тут не считалась вообще,
            # markup_pct — это наценка над самым дешёвым лотом предмета (см. /setfloatmarkup)
            markup_str = f" | наценка {o.markup_pct:.1f}%" if o.markup_pct != float("inf") else ""
            block = f"${o.price:.2f} | 🔍 редкий флоат {o.float_value:.5f}{markup_str}"
            if o.stickers:
                block += f"\n  <code>{html_module.escape(', '.join(o.stickers))}</code>"
        else:
            # все названия стикеров — в одном <code>, чтобы тап копировал их разом
            # (как раньше); цены стикеров — отдельной строкой ниже, вне <code>
            stickers_html = html_module.escape(", ".join(o.stickers))
            prices_str = ", ".join(
                f"${sticker_prices.get(s, 0.0):.2f}" + _wear_tag(o, i)
                for i, s in enumerate(o.stickers)
            )
            streak_tag = f" 🔥 стрик x{o.streak}" if o.streak >= STREAK_THRESHOLD else ""
            # флоат показываем справочно, если удалось раскодировать локально
            float_tag = f" | флоат {o.float_value:.5f}" if o.float_value is not None else ""
            if o.overpay < 0.005:
                extra = "самый дешёвый лот, доплаты за наклейки нет (наценка 0%)"
            else:
                extra = f"доплата за наклейки ${o.overpay:.2f} (наценка {o.markup_pct:.1f}%)"
            bare = o.price - o.overpay
            ratio = f" = {o.stickers_value / bare:.2f}× цены скина" if bare > 0 else ""
            block = (
                f"${o.price:.2f} | {extra} | "
                f"стикеры ≈${o.stickers_value:.2f}{ratio}{streak_tag}{float_tag}\n"
                f"  <code>{stickers_html}</code>\n"
                f"  цены: {prices_str}"
            )
            if any(o.worn):
                block += (f"\n  затёртые не в счёт (были бы ≈${o.worn_value:.2f}) — "
                          "стоимость и наценка по целым")
            elif o.sticker_wear is None:
                block += "\n  износ наклеек неизвестен (старая инспект-ссылка)"
        if o.inspect_link:
            block += f'\n  <a href="{html_module.escape(o.inspect_link)}">Инспект этого лота</a>'
        lines.append(block)

    # Telegram режет сообщения по ~4096 символов — шлём частями, если офферов много
    chunks = []
    chunk = ""
    for line in lines:
        candidate = (chunk + "\n\n" + line) if chunk else line
        if len(candidate) > 3800:
            chunks.append(chunk)
            chunk = line
        else:
            chunk = candidate
    if chunk:
        chunks.append(chunk)
    return chunks


async def _run_analysis(
    update: Update, listings, min_value: float, max_markup: float, market_hash_name: str | None = None
):
    await update.message.reply_text(f"Собрано {len(listings)} лотов. Смотрю цены на стикеры…")

    offers, sticker_prices = await _compute_offers(update.effective_chat.id, listings, min_value, max_markup)

    if not offers:
        await update.message.reply_text(
            f"Ничего не подошло под критерии (стикеры от ${min_value:.2f}, наценка ≤{max_markup:.0f}%)."
        )
        return

    for chunk in _format_offers_chunks(offers, sticker_prices, market_hash_name):
        await update.message.reply_text(chunk, parse_mode="HTML", disable_web_page_preview=True)


async def scan(update: Update, context: ContextTypes.DEFAULT_TYPE):
    args = context.args
    chat_id = update.effective_chat.id
    _pricefile_mode.discard(chat_id)
    def_min, def_max = await _get_defaults(chat_id)
    if not args:
        # Голый /scan раньше только печатал формат. Теперь он делает то, чего
        # не хватало: быстрый прогон ТОЛЬКО по приоритетным. Пара получается
        # естественная — /scan горячее, /scanall всё, — и старая форма
        # /scan <предмет> продолжает работать как раньше.
        return await _scan_hot(update, context, chat_id, def_min, def_max)

    query_or_url, parsed_min, parsed_max = _split_args(args)
    min_value = parsed_min if parsed_min is not None else def_min
    max_markup = parsed_max if parsed_max is not None else def_max

    market_hash_name = await _resolve_market_hash_name(update, query_or_url, "scanfile", min_value, max_markup)
    if market_hash_name is None:
        return  # либо ошибка уже сообщена, либо ждём выбора номера

    await _proceed_scanfile(update, market_hash_name, min_value, max_markup)


async def _scan_hot(update, context, chat_id: int, def_min: float, def_max: float) -> None:
    """Прогон только по приоритетному списку — то, что делает голый /scan."""
    hot = await get_hot_watchlist(chat_id)
    if not hot:
        await update.message.reply_text(
            f"Приоритетный список пуст — сканировать нечего.\n"
            f"Добавить: /hot <предмет1>, <предмет2>, ...\n"
            f"Проверить один предмет: /scan <ссылка или название> "
            f"[мин$ стикеров={def_min:.0f}] [макс наценка%={def_max:.0f}]\n"
            f"Прогнать весь вотчлист: /scanall"
        )
        return

    if chat_id in _watchlist_running:
        await update.message.reply_text(SCAN_RUNNING_TEXT)
        return
    cooldown = blocking_cooldown()
    if cooldown > 0:
        await update.message.reply_text(
            f"Steam на кулдауне после 429 — ещё {cooldown / 60:.0f} мин. "
            f"Попробуй после этого.\n{COOLDOWN_HINT}"
        )
        return

    minutes = len(hot) * MANUAL_REQUEST_INTERVAL / 60
    await update.message.reply_text(
        f"🔥 Сканирую {len(hot)} приоритетных, ≈{minutes:.0f} мин.\n"
        f"Весь список ({len(set(await get_watchlist(chat_id)) | set(await get_float_watchlist(chat_id)))}) — /scanall"
    )
    report = await _run_watchlist_scan(
        context.bot, chat_id, request_interval=MANUAL_REQUEST_INTERVAL, mode=SCAN_HOT
    )
    await update.message.reply_text(
        _format_scan_done(report) if report is not None else "Готово."
    )


async def setdefaults(update: Update, context: ContextTypes.DEFAULT_TYPE):
    args = context.args
    chat_id = update.effective_chat.id

    if not args:
        cur_min, cur_max = await _get_defaults(chat_id)
        await update.message.reply_text(
            f"Текущие значения по умолчанию: мин$ стикеров={cur_min:.2f}, макс наценка={cur_max:.0f}%.\n\n"
            f"Формат: /setdefaults <мин$ стикеров> <макс наценка%>\n"
            f"Пример: /setdefaults 10 5"
        )
        return

    if len(args) < 2:
        await update.message.reply_text(
            "Нужно оба значения. Формат: /setdefaults <мин$ стикеров> <макс наценка%>"
        )
        return

    try:
        min_value = float(args[0])
        max_markup = float(args[1])
    except ValueError:
        await update.message.reply_text("Оба значения должны быть числами. Пример: /setdefaults 10 5")
        return

    await set_chat_defaults(chat_id, min_value, max_markup)
    await update.message.reply_text(
        f"Ок, теперь по умолчанию: мин$ стикеров={min_value:.2f}, макс наценка={max_markup:.0f}%.\n"
        f"Действует для /scan и /scanfile без явных чисел, а также для файлов, "
        f"присланных без команды."
    )


async def setstreakmarkup(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """
    /setstreakmarkup        — показать текущий порог наценки для стрик-лотов
    /setstreakmarkup <%>    — задать отдельный порог наценки для стрик-лотов
                               (от 4 подряд идущих одинаковых стикеров на оружии)
    """
    chat_id = update.effective_chat.id
    args = context.args

    if not args:
        cur = await get_streak_markup(chat_id)
        _, def_max = await _get_defaults(chat_id)
        if cur is None:
            await update.message.reply_text(
                f"Отдельный порог для стрик-лотов (от {STREAK_THRESHOLD} подряд одинаковых стикеров) "
                f"не задан — для них действует обычная наценка ({def_max:.0f}%, см. /setdefaults).\n\n"
                f"Формат: /setstreakmarkup <%>\nПример: /setstreakmarkup 15"
            )
        else:
            await update.message.reply_text(
                f"Порог наценки для стрик-лотов сейчас: {cur:.0f}%.\n"
                f"Формат: /setstreakmarkup <%>, чтобы поменять."
            )
        return

    try:
        pct = float(args[0])
    except ValueError:
        await update.message.reply_text("Наценка должна быть числом, напр. 15 или 20.")
        return

    await set_streak_markup(chat_id, pct)
    await update.message.reply_text(
        f"Ок, для стрик-лотов (от {STREAK_THRESHOLD} подряд одинаковых стикеров на оружии) "
        f"теперь отдельный порог наценки: {pct:.0f}%. Для всего остального действует обычный (/setdefaults)."
    )


async def setpricefilter(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """
    /setpricefilter             — показать текущий фильтр цены лота
    /setpricefilter <мин> <макс> — задать диапазон итоговой цены лота (со стикерами)
    /setpricefilter off         — убрать фильтр
    """
    chat_id = update.effective_chat.id
    args = context.args

    if not args:
        min_price, max_price = await get_price_filter(chat_id)
        if min_price is None and max_price is None:
            await update.message.reply_text(
                "Фильтр цены лота не задан — показываются офферы любой цены.\n\n"
                "Формат: /setpricefilter <мин$> <макс$>\nПример: /setpricefilter 10 200\n"
                "/setpricefilter off — убрать фильтр"
            )
        else:
            lo = f"${min_price:.2f}" if min_price is not None else "без ограничения"
            hi = f"${max_price:.2f}" if max_price is not None else "без ограничения"
            await update.message.reply_text(f"Текущий фильтр цены лота: от {lo} до {hi}.")
        return

    if args[0].lower() == "off":
        await set_price_filter(chat_id, None, None)
        await update.message.reply_text("Фильтр цены лота убран — показываются офферы любой цены.")
        return

    if len(args) < 2:
        await update.message.reply_text(
            "Нужны оба значения. Формат: /setpricefilter <мин$> <макс$>, или /setpricefilter off"
        )
        return

    try:
        min_price = float(args[0])
        max_price = float(args[1])
    except ValueError:
        await update.message.reply_text("Оба значения должны быть числами. Пример: /setpricefilter 10 200")
        return

    if min_price > max_price:
        await update.message.reply_text("Минимум не может быть больше максимума.")
        return

    await set_price_filter(chat_id, min_price, max_price)
    await update.message.reply_text(
        f"Ок, теперь показываются офферы с итоговой ценой лота (со стикерами) "
        f"от ${min_price:.2f} до ${max_price:.2f}."
    )


_FLOAT_FILTER_USAGE = (
    "Формат:\n"
    "/setfloatfilter <FN до> <BS от> — две границы, диапазоны открыты по краям\n"
    "/setfloatfilter <FN от> <FN до> <BS от> <BS до> — все четыре\n"
    "Примеры:\n"
    "/setfloatfilter 0.01 0.99 — всё, что ниже 0.01 или выше 0.99\n"
    "/setfloatfilter 0.003 0.02 0.9 0.98 — то же, но без совсем крайних: "
    "флоаты вроде 0.0001 и 0.999 давно известны, у них своя цена, и находкой "
    "они не будут\n"
    "/setfloatfilter off — убрать фильтр"
)


def _float_condition(fn_from, fn_to, bs_from, bs_to) -> str:
    """
    Условие отбора одной строкой, в том виде, в котором оно реально работает.

    Открытую границу пишем неравенством (≤0.02), закрытую — диапазоном
    (0.003–0.02). Разница видна сразу, а это ровно то, что человек хочет
    проверить, когда смотрит на настройку.
    """
    if fn_to is None or bs_from is None:
        return "не задано"
    fn = f"{fn_from:g}–{fn_to:g}" if fn_from is not None else f"≤{fn_to:g}"
    bs = f"{bs_from:g}–{bs_to:g}" if bs_to is not None else f"≥{bs_from:g}"
    return f"FN {fn} или BS {bs}"


async def setfloatfilter(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """
    /setfloatfilter                            — показать текущий фильтр флоата
    /setfloatfilter <FN до> <BS от>            — диапазоны открыты по краям
    /setfloatfilter <FN от> <FN до> <BS от> <BS до> — все четыре границы
    /setfloatfilter off                        — убрать фильтр

    Два диапазона, а не два порога: у Factory New своя зона редкости у нуля, у
    Battle-Scarred своя у единицы, и обе имеет смысл ограничивать с двух
    сторон. Не связано со стикерами — отдельная находка, попадает в ту же
    подборку с пометкой 🔍.

    Возвращает True, если границы приняты и сохранены. Нужно вызывающему коду
    (/float 0.01 0.99 15): наценку ставить можно только следом за принятыми
    границами, а повторять здешние проверки на стороне вызова значит завести
    второй список условий, который рано или поздно разъедется с этим.
    """
    chat_id = update.effective_chat.id
    args = context.args

    if not args:
        fn_from, fn_to, bs_from, bs_to = await get_float_ranges(chat_id)
        if fn_to is None or bs_from is None:
            await update.message.reply_text(
                "Фильтр флоата не задан — флоат не проверяется вообще (лишних "
                "запросов не тратим).\n\n" + _FLOAT_FILTER_USAGE + "\n\n"
                f"Проверяются все лоты на предмет (до {FLOAT_CHECK_TOP_N}, сколько Steam "
                "вообще отдаёт за раз) — декодирование локальное, без сетевых запросов."
            )
        else:
            await update.message.reply_text(
                f"Текущий фильтр флоата: {_float_condition(fn_from, fn_to, bs_from, bs_to)}. "
                f"Проверяются все лоты на предмет."
            )
        return False

    if args[0].lower() == "off":
        await set_float_filter(chat_id, None, None)
        await update.message.reply_text("Фильтр флоата убран.")
        return True

    if len(args) not in (2, 4):
        await update.message.reply_text(
            "Нужно две границы или четыре.\n\n" + _FLOAT_FILTER_USAGE
        )
        return False

    try:
        values = [float(a.replace(",", ".")) for a in args]
    except ValueError:
        await update.message.reply_text(
            "Все значения должны быть числами от 0 до 1.\n\n" + _FLOAT_FILTER_USAGE
        )
        return False

    if any(not (0.0 <= v <= 1.0) for v in values):
        await update.message.reply_text("Флоат — число от 0 до 1.")
        return False

    if len(values) == 2:
        fn_from, (fn_to, bs_from), bs_to = None, values, None
    else:
        fn_from, fn_to, bs_from, bs_to = values

    if fn_from is not None and fn_from >= fn_to:
        await update.message.reply_text(
            f"Нижняя граница FN ({fn_from:g}) должна быть меньше верхней ({fn_to:g})."
        )
        return False
    if bs_to is not None and bs_from >= bs_to:
        await update.message.reply_text(
            f"Нижняя граница BS ({bs_from:g}) должна быть меньше верхней ({bs_to:g})."
        )
        return False
    if fn_to >= bs_from:
        # Иначе диапазоны сливаются в один сплошной, и «редким» становится
        # вообще любой флоат — фильтр перестаёт что-либо отсекать.
        #
        # Формулировка зависит от формы ввода: на двух числах человек думает
        # не диапазонами, а «низкий и высокий», и говорить ему про пересечение
        # диапазонов, которых он не задавал, значит объяснять не то.
        await update.message.reply_text(
            f"Первое число ({fn_to:g}, порог FN) должно быть меньше второго "
            f"({bs_from:g}, порог BS)."
            if len(values) == 2 else
            f"Диапазоны пересекаются: FN заканчивается на {fn_to:g}, а BS уже "
            f"начинается с {bs_from:g}. Верхняя граница FN должна быть меньше "
            f"нижней границы BS."
        )
        return False

    await set_float_ranges(chat_id, fn_from, fn_to, bs_from, bs_to)
    await update.message.reply_text(
        f"Ок, теперь ищу лоты: {_float_condition(fn_from, fn_to, bs_from, bs_to)} "
        f"— среди всех лотов на предмет."
    )
    return True


async def setfloatmarkup(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """
    /setfloatmarkup        — показать текущий порог
    /setfloatmarkup <макс%> — показывать флоат-находку, только если её цена не больше
                              чем на макс% выше самого дешёвого лота этого предмета
    /setfloatmarkup off    — без ограничения по цене (любая цена подходит)
    Отсекает случаи, когда продавец и так знает о редком флоате и уже заложил
    его в цену — оставляет только недооценённые находки. Требует /setfloatfilter.
    """
    chat_id = update.effective_chat.id
    args = context.args

    if not args:
        pct = await get_float_markup(chat_id)
        if pct is None:
            await update.message.reply_text(
                "Порог наценки для флоат-находок не задан — подходит любая цена.\n\n"
                "Формат: /setfloatmarkup <макс%>\nПример: /setfloatmarkup 15 — показывать находку, "
                "только если её цена не больше чем на 15% выше самого дешёвого лота этого предмета "
                "(иначе продавец уже знает о редком флоате и заложил его в цену).\n"
                "/setfloatmarkup off — убрать ограничение"
            )
        else:
            await update.message.reply_text(f"Текущий порог наценки для флоат-находок: ≤{pct:g}%.")
        return

    if args[0].lower() == "off":
        await set_float_markup(chat_id, None)
        await update.message.reply_text("Ограничение по цене для флоат-находок убрано.")
        return

    try:
        pct = float(args[0])
    except ValueError:
        await update.message.reply_text("Значение должно быть числом. Пример: /setfloatmarkup 15")
        return

    if pct < 0:
        await update.message.reply_text("Наценка не может быть отрицательной.")
        return

    await set_float_markup(chat_id, pct)
    await update.message.reply_text(
        f"Ок, теперь флоат-находки показываются, только если их цена не больше чем на {pct:g}% "
        f"выше самого дешёвого лота этого предмета."
    )


async def scanfile(update: Update, context: ContextTypes.DEFAULT_TYPE):
    args = context.args
    chat_id = update.effective_chat.id
    _pricefile_mode.discard(chat_id)
    def_min, def_max = await _get_defaults(chat_id)
    if not args:
        await update.message.reply_text(
            f"Формат: /scan <ссылка или название предмета> [мин$ стикеров={def_min:.0f}] [макс наценка%={def_max:.0f}]\n"
            f"Название — на английском: /scan AK-47 | Slate (Field-Tested)"
        )
        return

    query_or_url, parsed_min, parsed_max = _split_args(args)
    min_value = parsed_min if parsed_min is not None else def_min
    max_markup = parsed_max if parsed_max is not None else def_max

    market_hash_name = await _resolve_market_hash_name(update, query_or_url, "scan", min_value, max_markup)
    if market_hash_name is None:
        return  # либо ошибка уже сообщена, либо ждём выбора номера

    await _proceed_scan(update, market_hash_name, min_value, max_markup)


_SPECIAL_VARIANT_WORDS = ("stattrak", "souvenir")

# Полное название или сокращение степени износа -> каноническое название в
# скобках, как в market_hash_name. Нужно для "хвостовой" степени в /watchadd:
# если последним элементом через запятую указать степень (полностью или
# сокращённо), она применится ко всем предметам списка без своей степени.
_WEAR_ALIASES = {
    "factory new": "Factory New", "fn": "Factory New",
    "minimal wear": "Minimal Wear", "mw": "Minimal Wear",
    "field-tested": "Field-Tested", "field tested": "Field-Tested", "ft": "Field-Tested",
    "well-worn": "Well-Worn", "well worn": "Well-Worn", "ww": "Well-Worn",
    "battle-scarred": "Battle-Scarred", "battle scarred": "Battle-Scarred", "bs": "Battle-Scarred",
}


async def _resolve_for_watchlist(raw: str) -> tuple[list[str], str | None]:
    """
    Резолвит один пункт /watchadd в список market_hash_name (без интерактивного
    уточнения — батч-режим не может ждать выбор номера на каждый вариант).

    Ссылка -> ровно один результат (степень износа уже в самой ссылке).
    Название СО степенью износа в скобках, напр. "AK-47 | Slate (Field-Tested)"
    -> точное совпадение, один результат.
    Название БЕЗ степени износа, напр. "AK-47 | Redline" -> сразу ВСЕ найденные
    степени износа этого скина (кроме StatTrak/Souvenir, если их не просили
    явно) — не нужно перечислять их вручную по одной.

    Возвращает (список_market_hash_name, warning) — список пуст при ошибке.
    """
    if raw.startswith("http://") or raw.startswith("https://"):
        try:
            return [market_hash_name_from_url(raw)], None
        except Exception:
            return [], f"«{raw}»: не смог разобрать ссылку"

    try:
        results = await search_csgo_items(raw, count=10)
    except Exception as e:
        return [], f"«{raw}»: ошибка поиска ({e})"

    if not results:
        return [], f"«{raw}»: не нашёл в базе предметов"

    if "(" in raw:  # степень износа уже указана явно — точное совпадение, без разброса
        return [results[0]["hash_name"]], None

    wants_special = any(w in raw.lower() for w in _SPECIAL_VARIANT_WORDS)
    if not wants_special:
        filtered = [r for r in results if not any(w in r["hash_name"].lower() for w in _SPECIAL_VARIANT_WORDS)]
        if filtered:
            results = filtered

    return [r["hash_name"] for r in results], None


# Сколько имён показывать в списке ответа целиком. Добавляют часто десятками,
# а иногда одна ссылка разворачивается во все степени износа сразу — полный
# список тогда занимает несколько экранов и прокручивает наверх итог, ради
# которого его и читают.
_ADD_LIST_LIMIT = 15


def _add_names_block(title: str, names: list[str]) -> str | None:
    if not names:
        return None
    block = f"{title}:\n" + "\n".join(f"• {n}" for n in names[:_ADD_LIST_LIMIT])
    if len(names) > _ADD_LIST_LIMIT:
        block += f"\n…и ещё {len(names) - _ADD_LIST_LIMIT}"
    return block


def _add_tally(added: list, duplicates: list, unresolved: list) -> str:
    """
    Итог первой строкой: сколько добавилось, сколько уже было, что не понял.

    Раньше «уже в списке» лежало в общей куче «Пропущено» вместе с
    нераспознанными названиями, а числа не выводились вовсе. При добавлении
    полусотни предметов разом ответ был простынёй имён, из которой нельзя было
    понять главное — сколько реально прибавилось. Три эти причины принципиально
    разные: добавилось — хорошо, уже было — ничего страшного, не распознал —
    надо чинить название.
    """
    parts = [f"добавлено {len(added)}"]
    if duplicates:
        parts.append(f"уже было {len(duplicates)}")
    if unresolved:
        parts.append(f"не распознал {len(unresolved)}")
    return " · ".join(parts)


async def watchadd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """
    /watchadd <предмет1>, <предмет2>, ... — добавить один или сразу несколько
    предметов в вотчлист (ссылка или название, через запятую). Последним
    элементом можно отдельно указать степень износа (FN/MW/FT/WW/BS или
    полностью) — применится ко всем предметам списка без своей степени.
    """
    chat_id = update.effective_chat.id
    if not context.args:
        await update.message.reply_text(
            "Формат: /watch <предмет1>, <предмет2>, ...\n"
            "Можно ссылку или название (на английском), через запятую для нескольких сразу.\n"
            "Пример: /watch AK-47 | Slate (Field-Tested), M4A4 | Asiimov (Field-Tested)\n\n"
            "Степень износа можно не расписывать на каждый предмет, а указать один раз "
            "последним элементом — подойдёт и сокращение (FN/MW/FT/WW/BS):\n"
            "/watch AK-47 | Redline, AWP | Redline, Field-Tested"
        )
        return

    parts = [p.strip() for p in " ".join(context.args).split(",") if p.strip()]

    global_wear = None
    if len(parts) > 1 and parts[-1].lower() in _WEAR_ALIASES:
        global_wear = _WEAR_ALIASES[parts[-1].lower()]
        parts = parts[:-1]

    current = await get_watchlist(chat_id)

    added, warnings, duplicates, unresolved = [], [], [], []
    for part in parts:
        if global_wear and "(" not in part:
            part = f"{part} ({global_wear})"
        names, warning = await _resolve_for_watchlist(part)
        if not names:
            unresolved.append(warning)
            continue
        if warning:
            warnings.append(warning)
        for name in names:
            if name in current:
                duplicates.append(name)
                continue
            current.append(name)
            added.append(name)

    await set_watchlist(chat_id, current)
    if context.application.job_queue and not context.application.job_queue.get_jobs_by_name(f"{WATCHLIST_JOB_PREFIX}{chat_id}"):
        _schedule_watchlist_job(context.application.job_queue, chat_id, await _get_watch_interval(chat_id))

    lines = [_add_tally(added, duplicates, unresolved)]
    if global_wear:
        lines.append(f"Степень износа «{global_wear}» применена ко всем предметам списка без своей степени.")
    for block in (
        _add_names_block("Добавлено", added),
        _add_names_block("Уже были в списке", duplicates),
    ):
        if block:
            lines.append(block)
    if warnings:
        lines.append("Уточни, если не то:\n" + "\n".join(f"• {w}" for w in warnings[:_ADD_LIST_LIMIT])
                     + (f"\n…и ещё {len(warnings) - _ADD_LIST_LIMIT}" if len(warnings) > _ADD_LIST_LIMIT else ""))
    if unresolved:
        lines.append("Не распознал:\n" + "\n".join(f"• {s}" for s in unresolved[:_ADD_LIST_LIMIT])
                     + (f"\n…и ещё {len(unresolved) - _ADD_LIST_LIMIT}" if len(unresolved) > _ADD_LIST_LIMIT else ""))
    interval = await _get_watch_interval(chat_id)
    lines.append(f"Всего в списке: {len(current)}. Следующий прогон — через {interval:g} мин после конца текущего/предыдущего.")
    # Нераспознанных и уточнений может быть сотни — одним сообщением Telegram
    # такое не принимает («Text is too long»), и итог пропадал вместе с ними.
    for part in _chunk_lines(lines, sep="\n\n"):
        await update.message.reply_text(part)


async def watchdel(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """/watchdel <номер из /watchlist или точное название> — убрать предмет из вотчлиста."""
    chat_id = update.effective_chat.id
    current = await get_watchlist(chat_id)

    if not context.args:
        await update.message.reply_text(
            "Формат: /watch убрать <номер из /watch или точное название>\n"
            "Пример: /watch убрать 2, или короче /watch -2"
        )
        return
    if not current:
        await update.message.reply_text("Вотчлист пуст.")
        return

    arg = " ".join(context.args).strip()
    if arg.isdigit():
        idx = int(arg) - 1
        if not (0 <= idx < len(current)):
            await update.message.reply_text(f"Номер должен быть от 1 до {len(current)}.")
            return
        removed = current.pop(idx)
    else:
        match = next((x for x in current if x.lower() == arg.lower()), None)
        if match is None:
            await update.message.reply_text(f"«{arg}» не найден в списке. Точное название смотри в /watch.")
            return
        current.remove(match)
        removed = match

    await set_watchlist(chat_id, current)
    await update.message.reply_text(f"Удалено: {removed}\nОсталось в списке: {len(current)}.")


async def watchclear(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """/watchclear — полностью очистить вотчлист (интервал и пауза не трогаются)."""
    chat_id = update.effective_chat.id
    current = await get_watchlist(chat_id)
    if not current:
        await update.message.reply_text("Вотчлист уже пуст.")
        return

    await set_watchlist(chat_id, [])
    await update.message.reply_text(f"Вотчлист очищен — удалено {len(current)} предмет(ов).")


def _chunk_lines(lines: list[str], limit: int = 3800, sep: str = "\n") -> list[str]:
    """
    Склеивает строки через sep в куски не длиннее limit — Telegram обрывает
    сообщения длиннее 4096 символов ошибкой "Message is too long", а не сам
    режет их на части. Нужно везде, где число строк растёт вместе со списком
    пользователя (вотчлист, список охоты за флоатом) — на фиксированном
    маленьком числе строк лимит не грозит, но проверено на живом инциденте:
    при 110 предметах в вотчлисте /watchlist падал именно с этой ошибкой.
    """
    chunks, chunk = [], ""
    for line in lines:
        candidate = (chunk + sep + line) if chunk else line
        if len(candidate) > limit:
            if chunk:
                chunks.append(chunk)
            chunk = line
        else:
            chunk = candidate
    if chunk:
        chunks.append(chunk)
    return chunks


# С какого размера список уходит файлом, а не сообщениями.
#
# 541 предмет — это шесть сообщений подряд по 3800 символов, в которых ничего
# не найти и которые перекрывают всю переписку. Файл открывается одним нажатием,
# ищется поиском и не засоряет чат. Порог поставлен там, где список перестаёт
# помещаться в один экран телефона.
LIST_AS_FILE_FROM = envcfg.env_int("LIST_AS_FILE_FROM", 30)

_FILE_WORDS = {"файл", "file", "txt", "выгрузи", "выгрузка", "экспорт"}

# Слова, которыми выключают автопрогон.
#
# «0» сюда намеренно НЕ входит: первым аргументом /markets идёт спред, и
# «/markets 0» это попытка задать нулевой порог, а не выключить расписание.
# Ноль как «выключить» остаётся на своём месте — третьим аргументом, где он
# означает именно интервал.
_OFF_WORDS = {"off", "выкл", "выключить", "выключи", "стоп", "стой", "пауза"}


async def _send_names_file(update, names: list[str], filename: str, caption: str) -> None:
    """
    Отправить список имён текстовым файлом.

    Формат намеренно голый — одно имя в строке, без номеров и заголовков.
    Такой файл можно открыть, отредактировать и скормить обратно, а нумерация
    и шапка это ломают. Номер строки в любом редакторе и так равен номеру
    предмета, по которому работает /watch убрать N.
    """
    payload = ("\n".join(names) + "\n").encode("utf-8")
    await update.message.reply_document(
        document=io.BytesIO(payload),
        filename=filename,
        caption=caption,
    )


async def watchlist_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """
    /watchlist — показать текущий вотчлист и интервал автоскана.
    Длинный список уходит файлом; /watch файл — принудительно файлом.
    """
    chat_id = update.effective_chat.id
    items = await get_watchlist(chat_id)
    interval = await _get_watch_interval(chat_id)

    if not items:
        await update.message.reply_text(
            "Вотчлист пуст. Добавь предметы: /watch <предмет1>, <предмет2>, ...\n"
            f"Пауза между прогонами: {interval:g} мин после конца предыдущего."
        )
        return

    head = (
        f"📋 Вотчлист ({len(items)}), следующий прогон — через {interval:g} мин "
        f"после конца текущего/предыдущего"
    )

    forced = bool(context.args) and context.args[0].lower() in _FILE_WORDS
    if forced or len(items) >= LIST_AS_FILE_FROM:
        # Полный прогон по этому списку занимает ровно len × пауза секунд —
        # см. scan_profile. Число полезное: по нему видно, раз во сколько
        # реально проверяется каждый предмет.
        minutes = len(items) * MIN_REQUEST_INTERVAL / 60
        caption = (
            f"{head}.\nОдин полный обход ≈ {minutes:.0f} мин "
            f"({len(items)} × {MIN_REQUEST_INTERVAL:g} с на предмет)."
        )
        # Подсказка ровно там, где человек видит, что обход долгий, — а не в
        # справочнике, куда за ней надо сначала догадаться пойти.
        if not await get_hot_watchlist(chat_id):
            caption += (
                "\nЧасть проверять чаще остальных: /hot <предметы>"
            )
        await _send_names_file(update, items, f"watchlist_{len(items)}.txt", caption)
        return

    lines = [head + ":"]
    for i, name in enumerate(items, start=1):
        lines.append(f"{i}. {name}")
    for chunk in _chunk_lines(lines):
        await update.message.reply_text(chunk)


_HOT_ACTIONS = {
    "список": "list", "list": "list", "покажи": "list",
    "убрать": "del", "удалить": "del", "del": "del", "-": "del",
    "очистить": "clear", "очисти": "clear", "clear": "clear",
    "файл": "file", "file": "file", "txt": "file", "выгрузи": "file",
    "остальные": "rest", "прочие": "rest", "хвост": "rest", "rest": "rest",
}


async def _hot_status_lines(chat_id: int) -> list[str]:
    """Что даёт текущий приоритетный список — числами, а не обещаниями."""
    hot = await get_hot_watchlist(chat_id)
    sticker_items = await get_watchlist(chat_id)
    float_items = await get_float_watchlist(chat_id)
    total = len(set(sticker_items) | set(float_items) | set(hot))
    lines = [
        f"Приоритетных: {len(hot)}, всего в списках: {total}.",
        "Цены каждый прогон проверяются у всех. Если новых лотов больше, чем бот "
        "успевает открыть за прогон, приоритетные идут первыми.",
    ]

    if hot:
        settings = await _load_scan_settings(chat_id)
        if settings.float_low is not None and settings.float_high is not None:
            lines.append(
                "Приоритетные проверяются ещё и на редкий флоат — сетевых "
                "запросов это не добавляет, время прогона не растёт."
            )
        else:
            lines.append(
                "Флоат у приоритетных проверялся бы заодно, но порог не задан "
                "(/setfloatfilter) — сейчас смотрим только наклейки."
            )

        # Предмет можно добавить в /hot, не добавив его ни в /watch, ни в
        # /float — и тогда он не попадёт в прогон вообще: приоритет только
        # переставляет порядок внутри списков, а не заводит новые цели.
        # Молчать об этом нельзя: со стороны это выглядит как «добавил в
        # приоритетные, а он не проверяется».
        orphans = [n for n in hot if n not in set(sticker_items) | set(float_items)]
        if orphans:
            shown = ", ".join(orphans[:_ADD_LIST_LIMIT])
            if len(orphans) > _ADD_LIST_LIMIT:
                shown += f" и ещё {len(orphans) - _ADD_LIST_LIMIT}"
            lines.append(
                f"⚠️ {len(orphans)} приоритетных нет ни в /watch, ни в /float — "
                f"они НЕ сканируются. Добавь их в /watch:\n{shown}"
            )
    return lines


async def hot_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """
    /hot                     — приоритетный список и что даёт расписание
    /hot <предмет1>, <...>   — добавить (формат тот же, что у /watch)
    /hot -2                  — убрать второй (или /hot убрать 2)
    /hot очистить            — очистить, вернуться к обычному обходу
    /hot файл                — прислать список файлом

    Стаканы проверяются у всех предметов каждый прогон; приоритетные первыми
    получают место, когда новых лотов больше, чем порций на прогон.
    """
    chat_id = update.effective_chat.id
    args = list(context.args)
    head = args[0].lower().strip() if args else ""

    if head.startswith("-") and head[1:].strip().isdigit():
        return await _hot_del(update, chat_id, head[1:].strip())

    action = _HOT_ACTIONS.get(head)

    if action == "del":
        return await _hot_del(update, chat_id, " ".join(args[1:]).strip())

    if action == "clear":
        await set_hot_watchlist(chat_id, [])
        await set_rotation_cursor(chat_id, 0)
        lines = await _hot_status_lines(chat_id)
        return await update.message.reply_text(
            "Приоритетный список очищен — вернулись к обычному обходу.\n\n"
            + "\n".join(lines)
        )

    if action == "rest":
        return await update.message.reply_text(
            "Эта настройка больше не нужна: цены теперь проверяются у всех предметов каждый прогон."
        )

    if action in ("list", "file") or not args:
        hot = await get_hot_watchlist(chat_id)
        status = "\n".join(await _hot_status_lines(chat_id))
        if not hot:
            return await update.message.reply_text(
                "🔥 Приоритетный список пуст — обход идёт по всему вотчлисту "
                "подряд.\n"
                "Добавить: /hot <предмет1>, <предмет2>, ...\n\n" + status
            )
        head_line = f"🔥 Приоритетный список ({len(hot)})"
        if action == "file" or len(hot) >= LIST_AS_FILE_FROM:
            await _send_names_file(
                update, hot, f"hotlist_{len(hot)}.txt", head_line + ".\n" + status
            )
            return
        lines = [head_line + ":"]
        lines += [f"{i}. {name}" for i, name in enumerate(hot, start=1)]
        lines.append("")
        lines.append(status)
        for chunk in _chunk_lines(lines):
            await update.message.reply_text(chunk)
        return

    return await _hot_add(update, chat_id, context, args)


async def _hot_add(update, chat_id: int, context, args) -> None:
    """Добавление — тем же разбором имён, что и /watch, включая общий износ."""
    parts = [p.strip() for p in " ".join(args).split(",") if p.strip()]

    global_wear = None
    if len(parts) > 1 and parts[-1].lower() in _WEAR_ALIASES:
        global_wear = _WEAR_ALIASES[parts[-1].lower()]
        parts = parts[:-1]

    current = await get_hot_watchlist(chat_id)
    added, warnings, duplicates, unresolved = [], [], [], []
    for part in parts:
        if global_wear and "(" not in part:
            part = f"{part} ({global_wear})"
        names, warning = await _resolve_for_watchlist(part)
        if not names:
            unresolved.append(warning)
            continue
        if warning:
            warnings.append(warning)
        for name in names:
            if name in current:
                duplicates.append(name)
                continue
            current.append(name)
            added.append(name)

    await set_hot_watchlist(chat_id, current)

    lines = [_add_tally(added, duplicates, unresolved)]
    for block in (
        _add_names_block("Добавлено в приоритетные", added),
        _add_names_block("Уже были в приоритетных", duplicates),
    ):
        if block:
            lines.append(block)
    if warnings:
        lines.append("Уточни, если не то:\n" + "\n".join(f"• {w}" for w in warnings))
    if unresolved:
        lines.append("Не распознал:\n" + "\n".join(f"• {s}" for s in unresolved))

    # Предмет, которого нет в вотчлисте, приоритетным быть не может: обход
    # идёт по вотчлисту, и приоритет лишь меняет порядок внутри него.
    watch_items = set(await get_watchlist(chat_id)) | set(await get_float_watchlist(chat_id))
    orphans = [n for n in added if n not in watch_items]
    if orphans:
        lines.append(
            "⚠️ Этих нет ни в /watch, ни в /float, поэтому сканироваться они не "
            "будут — приоритет только меняет порядок внутри списков:\n"
            + "\n".join(f"• {n}" for n in orphans[:_ADD_LIST_LIMIT])
        )

    lines.append("")
    lines.append("\n".join(await _hot_status_lines(chat_id)))
    for chunk in _chunk_lines(lines, sep="\n\n"):
        await update.message.reply_text(chunk)


async def _hot_del(update, chat_id: int, arg: str) -> None:
    current = await get_hot_watchlist(chat_id)
    if not current:
        return await update.message.reply_text("Приоритетный список пуст.")
    if not arg:
        return await update.message.reply_text(
            "Формат: /hot убрать <номер из /hot или точное название>"
        )
    if arg.isdigit():
        idx = int(arg) - 1
        if not (0 <= idx < len(current)):
            return await update.message.reply_text(f"Номер должен быть от 1 до {len(current)}.")
        removed = current.pop(idx)
    else:
        match = next((x for x in current if x.lower() == arg.lower()), None)
        if match is None:
            return await update.message.reply_text(f"«{arg}» в приоритетном списке нет.")
        current.remove(match)
        removed = match
    await set_hot_watchlist(chat_id, current)
    await update.message.reply_text(
        f"Убрал из приоритетных: «{removed}». Осталось {len(current)}.\n"
        f"Из вотчлиста предмет НЕ удалён — он просто вернулся в общую очередь.\n\n"
        + "\n".join(await _hot_status_lines(chat_id))
    )


# ---------------------------------------------------------------------------
# Подкоманды: /watch убрать 3 вместо /watchdel 3
#
# Команд накопилось 39, и половина из них была одним и тем же действием над
# разными списками: watchadd/floatadd, watchdel/floatdel, watchlist/floatlist.
# Имена приходилось держать в голове словарём, потому что по самому имени
# нельзя было понять, к какому списку оно относится.
#
# Теперь у каждого списка одна команда, а действие — первым словом. Старые
# имена остались рабочими алиасами (см. _build_application): они ничего не
# стоят, а мышечная память у них уже есть.
# ---------------------------------------------------------------------------

class _SubCtx:
    """
    Тот же context, но с подменёнными args.

    Нужен, чтобы подкоманда делегировала работу в уже написанный и
    оттестированный обработчик, а не дублировала его логику: /watch убрать 3
    попадает в watchdel ровно тем же путём, что и /watchdel 3. Всё, кроме
    args, отдаём настоящему context — job_queue, bot, application.
    """

    def __init__(self, base, args: list[str]):
        self._base = base
        self.args = args

    def __getattr__(self, name):
        return getattr(self._base, name)


def _subcommand(args: list[str], table: dict[str, tuple]) -> tuple | None:
    """
    Разобрать первое слово как действие. Возвращает (обработчик, остаток
    аргументов) либо None, если слово действием не является.
    """
    if not args:
        return None
    head = args[0].lower().strip()
    if head in table:
        return table[head], args[1:]
    return None


_WATCH_ACTIONS = {
    "список": "list", "list": "list", "покажи": "list",
    # Отдельным действием, а не синонимом "list": диспетчер срезает первое
    # слово перед передачей в обработчик, и «файл» до него бы не доехал.
    "файл": "file", "file": "file", "txt": "file", "выгрузи": "file",
    "убрать": "del", "удалить": "del", "del": "del", "-": "del",
    "очистить": "clear", "очисти": "clear", "clear": "clear",
    "стоп": "pause", "пауза": "pause", "стой": "pause", "pause": "pause", "stop": "pause",
    "старт": "resume", "пуск": "resume", "resume": "resume", "start": "resume", "вкл": "resume",
}


async def watch(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """
    /watch                     — показать вотчлист и состояние автоскана
    /watch <предмет1>, <...>   — добавить предметы
    /watch -3                  — убрать третий (можно «/watch убрать 3»)
    /watch очистить            — очистить список
    /watch стоп | старт        — пауза автоскана и обратно

    Всё, что не опознано как действие, считается названием предмета: имена
    скинов бывают какими угодно, а список действий короткий и закрытый, так
    что неоднозначность возможна только если скин назвали словом «очистить».
    """
    args = list(context.args)

    if not args:
        return await watchlist_cmd(update, context)

    head = args[0].lower().strip()

    # «-3» и «- 3»: минус вплотную к номеру — самая короткая запись удаления,
    # и она не может быть началом названия скина.
    if head.startswith("-") and head[1:].strip().isdigit():
        return await watchdel(update, _SubCtx(context, [head[1:].strip()]))

    action = _WATCH_ACTIONS.get(head)
    if action == "list":
        return await watchlist_cmd(update, _SubCtx(context, args[1:]))
    if action == "file":
        return await watchlist_cmd(update, _SubCtx(context, ["файл"]))
    if action == "del":
        return await watchdel(update, _SubCtx(context, args[1:]))
    if action == "clear":
        return await watchclear(update, _SubCtx(context, args[1:]))
    if action == "pause":
        return await watchpause(update, _SubCtx(context, args[1:]))
    if action == "resume":
        return await watchresume(update, _SubCtx(context, args[1:]))

    return await watchadd(update, context)


# --- Отдельный список под охоту за редким флоатом (/floatadd) ---------------
# Намеренно не смешан с обычным вотчлистом: флоат имеет смысл искать на
# конкретных скинах, а не гонять по всему списку. Предмет может быть и там,
# и там — тогда в прогоне он тянется из Steam один раз и проверяется по обоим
# критериям сразу (см. _run_watchlist_scan).

async def floatadd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """
    /floatadd <предмет1>, <предмет2>, ... — добавить предметы в список охоты за
    редким флоатом. Формат тот же, что у /watchadd: ссылка или название через
    запятую, последним элементом можно задать степень износа для всего списка.
    """
    chat_id = update.effective_chat.id
    if not context.args:
        low, high = await get_float_filter(chat_id)
        hint = (
            "\n\n⚠️ Порог флоата пока не задан — без него охота не идёт. "
            "Задай: /setfloatfilter 0.01 0.99"
            if low is None or high is None else ""
        )
        await update.message.reply_text(
            "Формат: /float <предмет1>, <предмет2>, ...\n"
            "Можно ссылку или название (на английском), через запятую для нескольких сразу.\n"
            "Пример: /float AK-47 | Redline (Field-Tested)\n\n"
            "Степень износа можно указать один раз последним элементом (FN/MW/FT/WW/BS):\n"
            "/float AK-47 | Redline, AWP | Asiimov, Factory New\n\n"
            "Это ОТДЕЛЬНЫЙ список от /watch — флоат ищется только по нему." + hint
        )
        return

    parts = [p.strip() for p in " ".join(context.args).split(",") if p.strip()]

    global_wear = None
    if len(parts) > 1 and parts[-1].lower() in _WEAR_ALIASES:
        global_wear = _WEAR_ALIASES[parts[-1].lower()]
        parts = parts[:-1]

    current = await get_float_watchlist(chat_id)

    added, warnings, duplicates, unresolved = [], [], [], []
    for part in parts:
        if global_wear and "(" not in part:
            part = f"{part} ({global_wear})"
        names, warning = await _resolve_for_watchlist(part)
        if not names:
            unresolved.append(warning)
            continue
        if warning:
            warnings.append(warning)
        for name in names:
            if name in current:
                duplicates.append(name)
                continue
            current.append(name)
            added.append(name)

    await set_float_watchlist(chat_id, current)
    if context.application.job_queue and not context.application.job_queue.get_jobs_by_name(f"{WATCHLIST_JOB_PREFIX}{chat_id}"):
        _schedule_watchlist_job(context.application.job_queue, chat_id, await _get_watch_interval(chat_id))

    lines = [_add_tally(added, duplicates, unresolved)]
    if global_wear:
        lines.append(f"Степень износа «{global_wear}» применена ко всем предметам списка без своей степени.")
    for block in (
        _add_names_block("Добавлено в охоту за флоатом", added),
        _add_names_block("Уже были в списке флоата", duplicates),
    ):
        if block:
            lines.append(block)
    if warnings:
        lines.append("Уточни, если не то:\n" + "\n".join(f"• {w}" for w in warnings))
    if unresolved:
        lines.append("Не распознал:\n" + "\n".join(f"• {s}" for s in unresolved))

    low, high = await get_float_filter(chat_id)
    if low is None or high is None:
        lines.append("⚠️ Порог флоата не задан — охота не пойдёт. Задай: /setfloatfilter 0.01 0.99")
    lines.append(f"Всего в списке флоата: {len(current)}.")
    await update.message.reply_text("\n\n".join(lines))


async def floatdel(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """/floatdel <номер из /floatlist или точное название> — убрать предмет из списка флоата."""
    chat_id = update.effective_chat.id
    current = await get_float_watchlist(chat_id)

    if not context.args:
        await update.message.reply_text(
            "Формат: /float убрать <номер из /float или точное название>\nПример: /float убрать 2, или короче /float -2"
        )
        return
    if not current:
        await update.message.reply_text("Список флоата пуст.")
        return

    arg = " ".join(context.args).strip()
    if arg.isdigit():
        idx = int(arg) - 1
        if not (0 <= idx < len(current)):
            await update.message.reply_text(f"Номер должен быть от 1 до {len(current)}.")
            return
        removed = current.pop(idx)
    else:
        match = next((x for x in current if x.lower() == arg.lower()), None)
        if match is None:
            await update.message.reply_text(f"«{arg}» не найден. Точное название смотри в /float.")
            return
        current.remove(match)
        removed = match

    await set_float_watchlist(chat_id, current)
    await update.message.reply_text(f"Удалено из охоты за флоатом: {removed}\nОсталось: {len(current)}.")


async def floatclear(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """/floatclear — полностью очистить список охоты за флоатом."""
    chat_id = update.effective_chat.id
    current = await get_float_watchlist(chat_id)
    if not current:
        await update.message.reply_text("Список флоата уже пуст.")
        return

    await set_float_watchlist(chat_id, [])
    await update.message.reply_text(f"Список флоата очищен — удалено {len(current)} предмет(ов).")


def _float_settings_block(fn_from, fn_to, bs_from, bs_to, markup) -> str:
    """
    Памятка по настройке флоата — то, что показывает голый /float.

    Пороги флоата раньше жили только в меню (/start → Пороги → Флоат), и это
    была ровно та ловушка, ради которой команды и объединяли: человек набирает
    /float, видит список и условие отбора — и не видит ни одного способа это
    условие поменять. Ссылка на меню помогала мало: путь из трёх шагов к тому,
    что рядом нужно набрать один раз. Кнопки в меню никуда не делись, здесь
    просто второй путь, короткий.

    Текущие значения подставляем в примеры: команда с уже своими числами и
    понятнее описания, и безопаснее — видно, что именно изменится.
    """
    mk = f"{markup:g}" if markup is not None else "15"
    markup_note = "" if markup is not None else " (сейчас без ограничения — подходит любая цена)"

    if fn_to is None or bs_from is None:
        # Ничего не задано — показываем пример, а не пустые места.
        short = "0.01 0.99"
        full = "0.003 0.02 0.9 0.98"
        not_set = " (сейчас не задан — охота не идёт)"
    else:
        short = f"{fn_to:g} {bs_from:g}"
        full = (
            f"{fn_from:g} {fn_to:g} {bs_from:g} {bs_to:g}"
            if fn_from is not None and bs_to is not None
            else "0.003 0.02 0.9 0.98"
        )
        not_set = ""

    return (
        "<b>Настройка</b>\n"
        f"/setfloatfilter {short} — FN до и BS от, края открыты{not_set}\n"
        f"/setfloatfilter {full} — все четыре границы: FN от, FN до, BS от, BS до\n"
        f"/setfloatmarkup {mk} — насколько дороже самого дешёвого лота находка "
        f"ещё интересна{markup_note}\n"
        f"/float {short} {mk} — границы и наценка одной строкой\n"
        "/setfloatfilter off — выключить охоту совсем\n\n"
        "<b>Список</b>\n"
        "/float &lt;предмет&gt; — добавить · /float -2 — убрать второй · /float очистить\n\n"
        "<b>Разово</b>\n"
        "/float чек &lt;предмет&gt; — платят ли вообще за редкий флоат на этом скине"
    )


async def floatlist_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """/floatlist — список охоты за флоатом, условие отбора и как его менять."""
    chat_id = update.effective_chat.id
    items = await get_float_watchlist(chat_id)
    fn_from, fn_to, bs_from, bs_to = await get_float_ranges(chat_id)
    markup = await get_float_markup(chat_id)
    settings = _float_settings_block(fn_from, fn_to, bs_from, bs_to, markup)

    if not items:
        await update.message.reply_text(
            "Список охоты за флоатом пуст — флоат сейчас не ищется ни по одному "
            "предмету.\n\n" + settings,
            parse_mode="HTML",
        )
        return

    if fn_to is None or bs_from is None:
        threshold = "⚠️ порог не задан — охота не идёт"
    else:
        threshold = _float_condition(fn_from, fn_to, bs_from, bs_to)
        if markup is not None:
            threshold += f", наценка ≤{markup:g}%"

    head = f"🔍 Охота за флоатом ({len(items)}), условие: {threshold}"

    forced = bool(context.args) and context.args[0].lower() in _FILE_WORDS
    if forced or len(items) >= LIST_AS_FILE_FROM:
        await _send_names_file(update, items, f"floatlist_{len(items)}.txt", head + ".")
    else:
        lines = [head + ":"]
        for i, name in enumerate(items, start=1):
            lines.append(f"{i}. {name}")
        for chunk in _chunk_lines(lines):
            await update.message.reply_text(chunk)
    # Отдельным сообщением, а не хвостом списка: список бывает длинным и
    # режется на куски, и памятка уехала бы в середину или потерялась в конце.
    await update.message.reply_text(settings, parse_mode="HTML")


_FLOAT_ACTIONS = {
    "список": "list", "list": "list", "покажи": "list",
    "убрать": "del", "удалить": "del", "del": "del", "-": "del",
    "очистить": "clear", "очисти": "clear", "clear": "clear",
    "чек": "check", "check": "check", "проверь": "check", "проверить": "check",
    "файл": "file", "file": "file", "txt": "file", "выгрузи": "file",
}


def _parse_float_settings(args: list[str]) -> tuple[list[float], float | None] | None:
    """
    Разобрать числовую форму /float. Возвращает (границы, наценка).

        /float 0.01 0.99                    — две границы
        /float 0.01 0.99 15                 — две границы и наценка
        /float 0.003 0.02 0.9 0.98          — четыре границы
        /float 0.003 0.02 0.9 0.98 15       — четыре границы и наценка

    Границ бывает две или четыре, наценка — необязательный хвост, поэтому
    длины 2 и 4 читаются как «только границы», а 3 и 5 — как «границы плюс
    наценка». Двусмысленности нет: наценка всегда последняя и всегда одна.

    Возвращает None, если это не набор чисел: тогда аргументы уходят дальше как
    название предмета. Ошибочно принять предмет за настройку нельзя — названия
    скинов не состоят из одних чисел.

    Одно число не принимаем намеренно: «/float 0.01» одинаково похоже и на
    начало ввода порогов, и на опечатку, а угадывать тут нечего.
    """
    if len(args) not in (2, 3, 4, 5):
        return None
    try:
        values = [float(a.replace("%", "").replace(",", ".")) for a in args]
    except ValueError:
        return None
    if len(values) in (2, 4):
        return values, None
    return values[:-1], values[-1]


async def float_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """
    /float                        — список охоты, условие отбора и как его менять
    /float <предмет1>, <...>      — добавить предметы
    /float -2                     — убрать второй (можно «/float убрать 2»)
    /float очистить               — очистить список
    /float 0.01 0.99 15           — границы флоата и наценка одной строкой
    /float 0.003 0.02 0.9 0.98 15 — то же с четырьмя границами
                                    (то же, что /setfloatfilter + /setfloatmarkup)
    /float чек <предмет> [флоат]  — платят ли за низкий флоат на этом скине

    «чек» — единственное тут, что не про список: это разовый разбор одного
    предмета (бывшая /floatcheck). Раньше он делил префикс со списком,
    ничего с ним не разделяя, и это была прямая ловушка — /floatlist и
    /floatcheck выглядели родственниками, будучи разными вещами. Внутри одной
    команды родство хотя бы честное: и то, и другое про флоат.
    """
    args = list(context.args)

    if not args:
        return await floatlist_cmd(update, context)

    head = args[0].lower().strip()

    if head.startswith("-") and head[1:].strip().isdigit():
        return await floatdel(update, _SubCtx(context, [head[1:].strip()]))

    action = _FLOAT_ACTIONS.get(head)
    if action == "list":
        return await floatlist_cmd(update, _SubCtx(context, args[1:]))
    if action == "file":
        return await floatlist_cmd(update, _SubCtx(context, ["файл"]))
    if action == "del":
        return await floatdel(update, _SubCtx(context, args[1:]))
    if action == "clear":
        return await floatclear(update, _SubCtx(context, args[1:]))
    if action == "check":
        return await floatcheck(update, _SubCtx(context, args[1:]))

    # «/float 0.01 0.99 15» — пороги и наценка одной строкой. Идёт после
    # разбора слов-подкоманд и до добавления предмета: числами предмет не
    # назовёшь, так что перепутать нечего.
    settings = _parse_float_settings(args)
    if settings is not None:
        bounds, markup = settings
        # Наценку ставим, только если границы приняты. Иначе на «/float 0.9 0.1 15»
        # пришли бы подряд ругань на перевёрнутые пороги и бодрое «наценка
        # сохранена» — человеку решать, что из этого правда.
        accepted = await setfloatfilter(update, _SubCtx(context, [str(v) for v in bounds]))
        if markup is not None and accepted:
            await setfloatmarkup(update, _SubCtx(context, [str(markup)]))
        return

    return await floatadd(update, context)


def _offer_key(market_hash_name: str, offer: Offer) -> str:
    """
    Отпечаток конкретного ЭКЗЕМПЛЯРА предмета: название+качество, флоат и
    наклейки в порядке слотов. По нему находка молчит неделю
    (WATCH_OFFER_TTL_SECONDS, см. storage.py).

    Почему не по inspect-ссылке, как было раньше. В ссылке вида M…A…D… первые
    два числа — идентификатор лота на площадке и идентификатор предмета в
    инвентаре, и оба меняются, как только лот сняли и выставили заново. Продавцы
    так делают постоянно (переставить цену, поднять в выдаче), и каждый раз это
    выглядело как новый лот: тот же ствол с тем же флоатом и теми же наклейками
    прилетал в чат снова. Ключ по содержимому от этого не зависит — переставить
    цену можно, а флоат нет.

    Цена в ключ намеренно НЕ входит. Здесь это не новость: интересен сам
    экземпляр (редкие наклейки, редкий флоат), а не то, что он подешевел на
    доллар. У площадок и просадок наоборот — там цена в ключе есть, см.
    _markets_offer_key.

    Флоат берётся из inspect-ссылки локально (cs_inspect.py) и есть почти
    всегда; если ссылка старого формата и флоат не раскодировался, откатываемся
    на название+цена+наклейки. Это хуже — тот же лот с новой ценой пройдёт как
    новый, — но всё равно лучше нестабильной ссылки.
    """
    if offer.float_value is not None:
        # repr, а не форматирование: округление до пяти знаков склеило бы
        # два разных экземпляра с близким флоатом в один ключ.
        basis = f"{market_hash_name}|{offer.float_value!r}|{','.join(offer.stickers)}"
    else:
        basis = f"{market_hash_name}|{offer.price}|{','.join(offer.stickers)}"
    return hashlib.sha1(basis.encode("utf-8")).hexdigest()


# Замер прогона живёт в scan_profile — там же объяснено, почему суммы по фазам
# больше реального времени и почему счётчики операций важнее секунд.
_ScanStats = scan_profile.ScanProfile


# По каким сбоям имеет смысл повторить предмет в конце прогона.
#
# Список намеренно узкий и по СМЫСЛУ, а не по классу исключения: отказ прокси и
# обрыв соединения — это заминка на стороне сети, она проходит сама. А «Steam
# вернул не JSON» или «нет цены Steam» повторятся и во второй раз, и добор по
# ним — просто сожжённые запросы.
_TEMPORARY_MARKERS = (
    "403",
    "forbidden",
    "прокси",
    "payload is not completed",
    "contentlength",
    "server disconnected",
    "connection reset",
    "timeout",
    "таймаут",
    "временный сбой",
    # Сбои на стороне сервера (500, 502-504): через минуты проходят сами.
    "internal server error",
    "bad gateway",
    "service unavailable",
    "gateway time",
)


def _log_sticker_coverage(before: dict, after: dict) -> None:
    """
    Откуда брались цены стикеров за прогон — и где потерялись.

    Отдельной функцией, а не куском внутри _run_watchlist_scan, по причине из
    практики: в первой версии этот расчёт жил там же и завёл локальную
    переменную `got`, которым в той же функции уже назывался словарь со
    статистикой разбора. Число затёрло словарь, и следующая же строка
    `got["listings"]` уронила /scan с «'int' object is not subscriptable».
    Сводка в этой функции разрослась за сессию до полусотни строк, и отдельная
    область видимости у каждого куска — единственная защита от повторения.

    Само число нужно затем, что «цен на стикеры нет 9728» не отвечает на
    главный вопрос: цены нет, потому что наклейка даром, или потому что мы её
    не нашли. Покрытие отвечает.
    """
    delta = {k: after[k] - before.get(k, 0) for k in after}
    delta = {k: v for k, v in delta.items() if v}
    if not delta:
        return

    asked = delta.get("запрошено", 0)
    priced = delta.get("из кэша", 0) + delta.get("из прайс-листа", 0)
    log.info(
        "watchlist: цены стикеров — %s. Покрытие %s",
        ", ".join(f"{k} {v}" for k, v in delta.items()),
        f"{priced / asked * 100:.0f}% ({priced} из {asked})" if asked else "—",
    )

    lost = delta.get("каталог не сопоставил", 0)
    if asked and lost > asked * 0.2:
        log.warning(
            "watchlist: каталог стикеров не сопоставил %d ключ(ей) из %d — по ним "
            "цена НЕ ИЩЕТСЯ вовсе, и лоты с такими стикерами уходят в «цен на "
            "стикеры нет». Это не порог, это дыра в каталоге",
            lost, asked,
        )


def _looks_temporary(exc: BaseException) -> bool:
    text = f"{type(exc).__name__} {exc}".lower()
    return any(marker in text for marker in _TEMPORARY_MARKERS)


async def _watchlist_scan_item(
    bot, chat_id: int, market_hash_name: str, min_value: float, max_markup: float,
    *, check_stickers: bool = True, check_floats: bool = True,
    request_interval: float | None = None,
    settings: ScanSettings | None = None,
    stats: "_ScanStats | None" = None,
    ladder: market_watch.Ladder,
    starts: list[int],
    currency: int,
    whole: bool = True,
) -> bool:
    """
    Возвращает True, если нашлись НОВЫЕ офферы (не присылавшиеся этому чату
    за последние 5 часов) и сообщение реально ушло в чат.
    check_stickers/check_floats — что искать: предмет мог попасть в прогон из
    обычного вотчлиста, из списка охоты за флоатом, или сразу из обоих.
    SteamRateLimited пробрасывается наверх — прогон должен остановиться целиком,
    а не продолжать долбить Steam остальными предметами во время бана.

    request_interval — пауза между запросами к Steam (у ручного скана она
    короче фоновой, см. MANUAL_REQUEST_INTERVAL).

    ladder — стакан продаж предмета, starts — с каких номеров открыть порции
    лотов (см. market_watch: смотрим только то, чего ещё не видели).
    """
    t0 = time.perf_counter()
    watch = market_watch.state(chat_id)
    listings: list = []
    ids: set[str] = set()
    pages: list[tuple[int, list[int]]] = []  # (номер первого, цены как пришли)

    def on_page(page: list, more: bool, rows: int) -> None:
        if more:
            watch.note_page_size(rows)
        pages.append((start, [l.native_cents for l in page]))
        for listing in page:
            if listing.listing_id not in ids:
                ids.add(listing.listing_id)
                listings.append(listing)

    stopped: SteamRateLimited | None = None
    opened: list[int] = []
    try:
        for start in starts:
            try:
                await fetch_all_listings(
                    market_hash_name, max_listings=1, request_interval=request_interval,
                    start_at=start, on_page=on_page,
                )
                opened.append(start)
            except steam_client.SteamBusy:
                # Сразу не повторяем: в журнале за 2026-12-28/29 повтор через
                # секунды провалился 207 раз на 542 открытые порции — лимит уходил
                # впустую. Повторит добор в конце захода, пришедшее не выбрасываем.
                if not listings:
                    raise
        if len(opened) < len(starts):
            whole = False
        if ladder and not listings:
            raise RuntimeError("Steam прислал пустой список лотов, хотя в стакане они есть")
    except SteamRateLimited as e:
        # Уже открытые порции не выбрасываем: досмотрим их и остановимся.
        if not listings:
            raise
        stopped = e
    except Exception as e:
        log.warning("watchlist: %s (chat_id=%s): %s", market_hash_name, chat_id, e)
        if stats is not None:
            stats.add("steam", time.perf_counter() - t0)
            # Не count("failed"), а note_error: само исключение нужно целиком,
            # чтобы показать причину в чате (см. scan_errors). Счётчик failed
            # note_error двигает сам.
            stats.note_error(market_hash_name, e)
        # Порции до сбоя не отмечены просмотренными — придут в следующий прогон, но в
        # конец очереди: иначе одни и те же сбойные предметы занимали её начало.
        watch.note_failed(market_hash_name)
        return False

    if stats is not None:
        stats.add("steam", time.perf_counter() - t0)
        stats.count("listings", len(listings))
        stats.count("with_stickers", sum(1 for l in listings if l.stickers))

    # Стакан и порции могли прийти в разных валютах (разные адреса) — тогда курс
    # между ними берём из самих ответов, он точнее биржевого.
    returned: dict[int, int] = {}
    by_currency: dict[int, list] = {}
    for listing in listings:
        by_currency.setdefault(listing.currency, []).append(listing.native_cents)
    page_currency = max(by_currency, key=lambda cur: len(by_currency[cur]))
    if set(by_currency) == {currency}:
        for cents in by_currency[currency]:
            returned[cents] = returned.get(cents, 0) + 1
        floor_price = steam_fx.to_usd(ladder[0][0], currency)
    elif len(by_currency) == 1:
        rate = market_watch.rate_to_book(pages, ladder) or 1.0
        returned = market_watch.match_tiers(by_currency[page_currency], ladder, rate)
        floor_price = steam_fx.to_usd(1, page_currency) * ladder[0][0] * rate
    else:
        # Порции пришли из разных стран: сводим через доллары по биржевому курсу.
        to_book = steam_fx.to_usd(1, currency) * 100
        returned = market_watch.match_tiers([round(l.price * 100) for l in listings], ladder, to_book)
        floor_price = steam_fx.to_usd(ladder[0][0], currency)

    offers, sticker_prices = await _compute_offers(
        chat_id, listings, min_value, max_markup,
        check_stickers=check_stickers, check_floats=check_floats,
        settings=settings, profile=stats,
        floor_price=floor_price,
    )

    new_offers: list = []
    if offers:
        keys = [_offer_key(market_hash_name, o) for o in offers]
        # Одним запросом на весь лот, а не по запросу на каждый оффер.
        with scan_profile.Phase(stats, "dedup"):
            is_new = await filter_new_offers(chat_id, keys)
        new_offers = [o for o, fresh in zip(offers, is_new) if fresh]

    sent = False
    with scan_profile.Phase(stats, "send"):
        if new_offers:
            chunks = _format_offers_chunks(new_offers, sticker_prices, market_hash_name)
            chunks[0] = f"🔔 {html_module.escape(market_hash_name)}\n\n{chunks[0]}"
            for chunk in chunks:
                await bot.send_message(chat_id=chat_id, text=chunk, parse_mode="HTML", disable_web_page_preview=True)
            await mark_offers_sent(
                chat_id,
                [_offer_key(market_hash_name, o) for o in new_offers],
                ttl=WATCH_OFFER_TTL_SECONDS,
            )
            sent = True

    if stats is not None:
        stats.count("offers", len(offers))
        stats.count("fresh", len(new_offers))
        if sent:
            stats.count("sent")
        stats.count("items")

    # Отмечаем только теперь: сорвись отбор или отправка — лоты посмотрим снова.
    watch.mark(market_hash_name, ladder, returned)
    if stopped is not None:
        raise stopped
    watch.finish(market_hash_name, ladder, opened, returned, whole)

    # Пусто — молчим: автоскан идёт постоянно, и сообщение «ничего не нашлось»
    # на каждый предмет превратило бы его в спам.
    return sent


class WatchlistScanReport(NamedTuple):
    """
    Итог прогона — и /scanall, и автоскан шлют по нему один и тот же отчёт
    "Готово", чтобы поведение не расходилось между ручным и фоновым запуском
    (раньше автоскан на пустом результате молчал вообще, и по логам нельзя
    было отличить "ничего не нашёл" от "не запустился").
    """

    found_any: bool
    items: int
    # Профиль прогона. Нужен /scanall профиль, чтобы показать разбивку в чат;
    # обычному отчёту «Готово» он не мешает — тот его просто не читает.
    profile: object = None
    wall: float = 0.0
    workers: int = 0
    interval: float = 0.0
    throttle: float = 0.0
    lanes: int = 0
    retries: dict = None
    lock_wait: float = 0.0
    note: str = ""
    waiting: int = 0  # сколько предметов ждёт следующего прогона из-за лимита
    left_lots: int = 0  # сколько лотов осталось до конца широкого скана


class _BookPass(NamedTuple):
    """Итог обхода стаканов: что открывать и что сказать об этом в отчёте."""

    jobs: list          # (предмет, стикеры, флоат, стакан, с каких номеров открыть, валюта, все ли порции)
    checked: int        # у скольких предметов прочитан стакан
    waiting: int        # предметов, которым не хватило лимита порций на прогон
    errors: list        # (предмет, исключение)
    seconds: float
    left_pages: int = 0  # сколько порций широкого скана останется после этого захода


# На столько приоритетный предмет обгоняет в очереди обычный.
HOT_HEAD_START_SECONDS = 6 * 3600
# Новым лотам — 1/4 захода: сначала заканчиваем широкий скан (решение владельца 2026-12-30).
NEW_LOTS_SHARE = 4


async def _read_books(chat_id: int, plan: list, hot_names: set, settings: ScanSettings,
                      paced: bool = False) -> _BookPass:
    """
    Стаканы всех предметов плана -> порции лотов, которые стоит открыть.

    Порядок при нехватке лимита: сначала новые лоты там, где первый проход закончен;
    (не больше четверти захода); потом по одной порции самых дешёвых у всех, кого ещё
    не смотрели; и только потом вглубь, тоже по порции. Внутри — кого дольше не открывали. Иначе лимит уходил на 10 предметов целиком, а остальные
    сотни ждали сутки (2026-12-28).
    """
    started = time.perf_counter()
    watch = market_watch.state(chat_id)
    # Те же границы цены, что проверит отбор (/setpricefilter).
    # Запас 2% — на расхождение биржевого курса с курсом Steam.
    def bound(dollars: float | None, currency: int, slack: float) -> int | None:
        return None if dollars is None else round(steam_fx.from_usd(dollars * slack, currency))

    def turn(name: str) -> float:
        """Меньше — раньше в очереди: кого дольше не трогали, приоритетным фора."""
        return watch.tried_at(name) - (HOT_HEAD_START_SECONDS if name in hot_names else 0)

    found: list = []
    stale: list = []  # (когда смотрели, задание) — перечитать, если останется лимит
    errors: list = []
    checked = 0
    queue = list(reversed(plan))
    blocked: list[SteamRateLimited] = []

    all_pages = 0

    async def worker() -> None:
        nonlocal checked, all_pages
        while queue and not blocked:
            name, check_stickers, check_floats = queue.pop()
            try:
                book = await fetch_order_book(name)
            except SteamRateLimited as e:
                blocked.append(e)
                return
            except Exception as e:  # noqa: BLE001 — один предмет не должен ронять обход
                errors.append((name, e))
                continue
            checked += 1
            watch.set_currency(book.currency)
            ladder = book.sell[:market_watch.DEPTH_LOTS]
            touched = watch.is_touched(name)
            low = bound(settings.min_price, book.currency, 0.98)
            high = bound(settings.max_price, book.currency, 1.02)
            starts = watch.plan(name, ladder, low, high)
            was_done = watch.is_done(name)  # после plan: он и замечает, что глубже смотреть нечего
            if starts:
                part = starts if was_done else starts[:1]
                if not was_done:
                    all_pages += len(starts)
                found.append((0 if was_done else 2 if touched else 1, turn(name),
                              (name, check_stickers, check_floats, ladder, part, book.currency,
                               len(part) == len(starts))))
            elif (again := watch.refresh(name, ladder, low, high)) is not None:
                stale.append((again[0], (name, check_stickers, check_floats, ladder,
                                         [again[1]], book.currency, True)))

    await asyncio.gather(*(worker() for _ in range(4)))
    if blocked and not found:
        raise blocked[0]

    found.sort(key=lambda entry: entry[:2])
    # Пока лоты берём с адреса сервера — не больше подобранного бюджета.
    limit = market_watch.PAGES_PER_RUN
    if steam_client.steam_cooldown_remaining("listings") <= 0:
        limit = min(limit, steam_pace.run_limit(paced))
    jobs, pages = [], 0
    # Пока есть недосмотренные, новым лотам уже знакомых — четверть захода. Ночью
    # 2026-12-30 они забирали весь: 94 порции ушли на одни и те же 36 предметов.
    unfinished = any(rank for rank, _, _ in found)
    later = []
    wide_pages = 0  # из них — на широкий скан
    for rank, _, job in found:
        if pages + len(job[4]) > (limit // NEW_LOTS_SHARE if unfinished and rank == 0 else limit):
            later.append(job)
            continue
        jobs.append(job)
        pages += len(job[4])
        wide_pages += len(job[4]) if rank else 0
    for job in later:
        if pages + len(job[4]) <= limit:
            jobs.append(job)
            pages += len(job[4])
    waiting = len(found) - len(jobs)
    left_pages = all_pages - wide_pages
    refresh = [] if waiting else [
        job for _, job in sorted(stale, key=lambda e: e[0])[:max(0, limit - pages)]]
    jobs += refresh
    pages += len(refresh)
    result = _BookPass(jobs, checked, waiting, errors, time.perf_counter() - started, left_pages)
    log.info(
        "watchlist: стаканы — прочитано %d из %d за %.0f с (ошибок %d%s), новое у %d, "
        "открываю %d порций у %d предметов, ждут следующего прогона %d (бюджет лотов %d в час), перечитываю давно смотренных %d",
        checked, len(plan), result.seconds, len(errors), ", прервано 429" if blocked else "",
        len(found), pages, len(jobs), result.waiting, steam_pace.budget(), len(refresh),
    )
    return result


# Что именно прогонять. Один явный параметр вместо набора флагов: режимов три,
# и от них зависит и состав плана, и двигать ли курсор круга.
SCAN_CYCLE = "cycle"  # автопрогон: весь список
SCAN_ALL = "all"      # /scanall: весь список
SCAN_HOT = "hot"      # /scan: только приоритетные


async def _run_watchlist_scan(
    bot, chat_id: int, request_interval: float | None = None, *, mode: str = SCAN_CYCLE,
    bundle: dict | None = None, stopped=None,
) -> WatchlistScanReport | None:
    """
    Скан вотчлиста — без приоритета к Steam, даже из команды (/scanall, /scan):
    он идёт десятки минут и не должен держать в очереди команды, ответа на
    которые человек ждёт сейчас (см. steam_client._LaneGate).
    """
    token = set_steam_priority(False)
    try:
        return await _run_watchlist_scan_body(
            bot, chat_id, request_interval, mode=mode, bundle=bundle, stopped=stopped,
        )
    finally:
        reset_steam_priority(token)


async def _run_watchlist_scan_body(
    bot, chat_id: int, request_interval: float | None = None, *, mode: str = SCAN_CYCLE,
    bundle: dict | None = None, stopped=None,
) -> WatchlistScanReport | None:
    """
    Прогоняет весь вотчлист чата разом — общая логика для джобы по расписанию
    и команды /scanall. Возвращает WatchlistScanReport, либо None, если прогон
    не запустился вообще (пустой список / уже идёт другой прогон) — в этом
    случае отчёт "Готово" слать нечего, само событие уже понятно из другого
    сообщения (или его специально не шлют, как при паузе автоскана).

    stopped — «бот останавливается?». Задан — заход идёт равномерно, по одной
    порции (автоскан, см. steam_pace.wait_turn); None — сразу, как у /scanall.
    """
    if chat_id in _watchlist_running:
        log.info("watchlist: прогон для chat_id=%s уже идёт, пропускаю повторный запуск", chat_id)
        return None

    # Списки читаем ОДИН раз за операцию.
    #
    # /scanall читал их дважды: сам обработчик — чтобы объявить «начинаю скан
    # N предметов», и этот прогон — чтобы построить план. Два чтения одного и
    # того же могут разойтись, и 2026-09-19 разошлись: объявлено 635,
    # проверено 114, ошибок ноль. Отчёт при этом выглядел как честно
    # пройденный список.
    #
    # Поэтому вызывающий, у которого список уже на руках, передаёт его сюда —
    # и объявленное число совпадает с просмотренным по построению, а не по
    # удаче.
    if bundle is None:
        bundle = await get_watchlist_bundle(chat_id)
    if bundle.get("degraded"):
        # Неполный список хуже, чем никакого: прогон отчитается «Готово» по
        # огрызку, и это неотличимо от честно проверенного списка.
        log.warning(
            "watchlist: chat_id=%s прогон отменён — список не прочитался из "
            "Upstash, а сканировать локальную копию значит врать отчётом",
            chat_id,
        )
        return None
    sticker_items, skipped_st = _drop_stattrak(bundle["items"])
    float_items, skipped_float = _drop_stattrak(bundle["float_items"])
    if skipped_st or skipped_float:
        log.info(
            "watchlist: chat_id=%s пропускаю StatTrak — %d из вотчлиста, %d из флоат-списка",
            chat_id, skipped_st, skipped_float,
        )
    if not sticker_items and not float_items:
        return None

    # Два независимых списка, но прогон один: предмет, попавший в оба, тянем из
    # Steam ОДИН раз и проверяем сразу по обоим критериям — иначе платили бы
    # двумя запросами за одни и те же лоты. Порядок: сначала обычный вотчлист,
    # затем предметы, которые нужны только под флоат.
    hot_names = set(bundle["hot_items"])

    # Приоритетные проверяются на флоат ВСЕГДА, даже если их нет в /float.
    # Это можно себе позволить, потому что флоат-проверка бесплатна в том
    # единственном смысле, который здесь важен: она не делает НИ ОДНОГО
    # сетевого запроса. Листинги предмета тянутся один раз и обслуживают обе
    # проверки, а флоат достаётся из самой inspect-ссылки локальным разбором
    # (cs_inspect). Время прогона равно (запросы × пауза) — тождество,
    # проверенное на живых прогонах, — и раз запросов не прибавилось, время
    # не меняется. Замер: 1.6 мс на сотню лотов, около секунды процессора на
    # список из шестисот предметов, то есть 0.08% прогона.
    #
    # Обратное (проверять приоритетные ещё и на стикеры) так дёшево НЕ
    # обходится: цены наклеек ходят в сеть, поэтому check_stickers остаётся
    # как был — по членству в обычном вотчлисте.
    float_set = set(float_items) | hot_names
    plan = [(name, True, name in float_set) for name in sticker_items]
    sticker_set = set(sticker_items)
    plan += [(name, False, True) for name in float_items if name not in sticker_set]

    if mode == SCAN_HOT:
        plan = [entry for entry in plan if entry[0] in hot_names]
    # Автопрогон берёт весь список: стаканы читаются за минуты, а лоты открываются
    # только там, где появилось новое.

    if not plan:
        return None

    _watchlist_running.add(chat_id)
    try:
        # Настройки чата — ОДИН раз на весь прогон, а не по пять запросов в
        # Upstash на каждый предмет (см. ScanSettings).
        settings = await _load_scan_settings(chat_id)
        min_value, max_markup = settings.min_value, settings.max_markup

        stats = _ScanStats()
        started = time.perf_counter()
        watch = market_watch.state(chat_id)
        if mode == SCAN_ALL:
            watch.forget_except(name for name, _, _ in plan)
        if steam_client.listings_doubtful() and blocking_cooldown() <= 0:
            # После отказа сначала один пробный запрос лотов: Steam ещё закрыт —
            # не тратим на него и 685 запросов цен.
            try:
                await fetch_all_listings(plan[0][0], 1)
                log.info("watchlist: Steam снова отдаёт лоты")
                await _notify_steam_open(bot, chat_id)
            except SteamRateLimited as e:
                log.warning("watchlist: Steam ещё не отдаёт лоты: %s", e)
                if scan_digest.set_closed(chat_id, True) or mode != SCAN_CYCLE:
                    await bot.send_message(
                        chat_id=chat_id,
                        text="⏸ Steam ещё не отдаёт лоты. Проверяю примерно раз в 40 минут и напишу, когда откроет.")
                return None
            except Exception as e:  # noqa: BLE001 — пробный запрос ничего не решает
                log.info("watchlist: пробный запрос лотов: %s", type(e).__name__)
        try:
            books = await _read_books(chat_id, plan, hot_names, settings, stopped is not None)
        except SteamRateLimited as e:
            log.warning("watchlist: chat_id=%s стаканы недоступны: %s", chat_id, e)
            if scan_digest.set_closed(chat_id, True) or mode != SCAN_CYCLE:
                await bot.send_message(
                    chat_id=chat_id,
                    text=scan_errors.scrub(f"⏸ Steam не отдаёт цены, скан остановлен: {e}"))
            return None
        for name, exc in books.errors:
            stats.note_error(name, exc)
        traffic_before = steam_traffic_totals()
        take_throttle_wait()  # обнуляем счётчик пауз перед прогоном
        # Внешние вызовы считаем разностью монотонных счётчиков: точек выхода в
        # сеть много, и протаскивать профайлер в каждую значило бы переписать
        # половину кода ради замера.
        steam_before = steam_request_totals()
        redis_before = redis_call_total()
        retries_before = steam_retry_totals()
        lanes_before = steam_lane_totals()
        parse_before = steam_parse_totals()
        drops_before = analyzer.offer_drops()
        sticker_prices_before = pricing.sticker_price_totals()
        take_lock_wait()  # обнуляем счётчик очереди на полосу перед прогоном

        # Равномерно — только с адреса сервера: у прокси свой счёт.
        paced = stopped is not None and steam_client.steam_cooldown_remaining("listings") <= 0
        queue: asyncio.Queue = asyncio.Queue()
        for entry in books.jobs:
            queue.put_nowait(entry)

        found_any = False
        # Первый пойманный рейт-лимит: (название предмета, исключение).
        rate_limit_hit: list[tuple[str, SteamRateLimited]] = []

        async def worker() -> None:
            nonlocal found_any
            while not rate_limit_hit:
                try:
                    market_hash_name, check_stickers, check_floats, ladder, starts, currency, whole = (
                        queue.get_nowait())
                except asyncio.QueueEmpty:
                    return
                if paced:
                    watch.save()  # заход долгий: перезапуск бота не должен его обнулить
                    if not await steam_pace.wait_turn(len(starts), stopped) or await get_watch_paused(chat_id):
                        log.info("watchlist: заход прерван, осталось предметов %d", queue.qsize() + 1)
                        while not queue.empty():
                            queue.get_nowait()
                        return
                try:
                    found = await _watchlist_scan_item(
                        bot, chat_id, market_hash_name, min_value, max_markup,
                        check_stickers=check_stickers, check_floats=check_floats,
                        request_interval=request_interval,
                        settings=settings, stats=stats,
                        ladder=ladder, starts=starts, currency=currency, whole=whole,
                    )
                except SteamRateLimited as e:
                    # Влетели в рейт-лимит Steam. Останавливаем весь прогон:
                    # каждая следующая попытка во время бана продлевает его.
                    # Соседние воркеры увидят непустой rate_limit_hit и просто
                    # не возьмут следующий предмет — уже отправленные запросы
                    # отменой всё равно не вернуть, а новых не будет.
                    if not rate_limit_hit:
                        rate_limit_hit.append((market_hash_name, e))
                    return
                except Exception as e:
                    # Сбой после листингов (Telegram при отправке, Upstash при
                    # дедупе) раньше вылетал из воркера и рвал gather: соседние
                    # воркеры оставались крутиться сиротами, а джоба
                    # перепланировалась поверх них — прогоны накладывались,
                    # отчёт терялся. Теперь это сбой одного предмета.
                    log.warning("watchlist: %s (chat_id=%s): сбой предмета: %s",
                                market_hash_name, chat_id, e, exc_info=True)
                    stats.note_error(market_hash_name, e)
                    continue
                found_any = found_any or found

        # Предметы идут параллельно, но темп запросов к Steam держит общий
        # троттлинг (throttle_steam_request) — он отмеряет паузу от ОТПРАВКИ
        # предыдущего запроса. То есть Steam видит ровно тот же один запрос в
        # request_interval секунд, что и при последовательном обходе.
        # Параллельность нужна не чтобы просить чаще, а чтобы не простаивать:
        # пока по одному предмету идёт разбор ответа и походы в Upstash,
        # запрос по следующему уже в пути.
        workers = 1 if paced else min(SCAN_CONCURRENCY, max(1, len(books.jobs)))
        await asyncio.gather(*(worker() for _ in range(workers)))

        # Второй заход по упавшим предметам.
        #
        # Отказ прокси больше не роняет прогон (037e968) — падает только
        # предмет. Но терять его совсем незачем: отказ у провайдера плавающий,
        # а каждый отказавший логин лежит всего минуту. К концу прогона они уже
        # вернулись в строй, и повтор почти бесплатен: на проде 2026-09-14 так
        # отваливались 24 предмета из 635, то есть добор стоит ~4% запросов.
        #
        # Берём только те сбои, которые ПОХОЖИ НА ВРЕМЕННЫЕ. Предмет, у
        # которого Steam отдал не JSON или сломалось имя, провалится и во
        # второй раз — это не заминка, а поломка, и повторять её значит жечь
        # запросы впустую.
        if not rate_limit_hit and stats.errors and blocking_cooldown() <= 0:
            by_name = {entry[0]: entry for entry in books.jobs}
            retryable = [
                (name, exc) for name, exc in stats.errors
                if _looks_temporary(exc) and name in by_name
            ]
            if retryable:
                log.info(
                    "watchlist: добор — повторяю %d предмет(ов), упавших по временной "
                    "причине (свободных логинов %d)",
                    len(retryable), len(STEAM_POOL.available()),
                )
                # Снимаем их прошлые ошибки: если добор удастся, предмет не
                # должен остаться в отчёте как сбойный.
                failed_names = {name for name, _ in retryable}
                stats.errors = [
                    (name, exc) for name, exc in stats.errors
                    if name not in failed_names
                ]
                stats.failed -= len(retryable)

                for name in failed_names:
                    entry = by_name.get(name)
                    if entry is not None:
                        queue.put_nowait(entry)
                await asyncio.gather(*(worker() for _ in range(min(workers, queue.qsize()))))
                log.info(
                    "watchlist: добор закончен — из %d повторённых снова упало %d",
                    len(retryable), stats.failed,
                )

        watch.save()
        traffic = {k: v - traffic_before[k] for k, v in steam_traffic_totals().items()}
        unfinished = sum(1 for name, _, _ in plan if not watch.is_done(name))
        untouched = sum(1 for name, _, _ in plan if not watch.is_touched(name))
        note = _scan_note(books, len(plan), stats, unfinished, untouched, traffic)
        log.info("watchlist: %s", note.replace("\n", " | "))

        elapsed = time.perf_counter() - started
        throttle_wait = take_throttle_wait()
        lock_wait = take_lock_wait()
        steam_after = steam_request_totals()
        stats.count("steam_requests",
                    steam_after.get("listings", 0) - steam_before.get("listings", 0))
        stats.count("sticker_requests",
                    steam_after.get("pricing", 0) - steam_before.get("pricing", 0))
        stats.count("redis_calls", redis_call_total() - redis_before)
        retries_after = steam_retry_totals()
        run_retries = {
            k: retries_after.get(k, 0) - retries_before.get(k, 0)
            for k in set(retries_after) | set(retries_before)
        }
        run_retries = {k: v for k, v in run_retries.items() if v}
        # Полосы, по которым РЕАЛЬНО ушёл хоть один запрос за этот прогон.
        # Не размер пула: на счастливом пути всё идёт прямым адресом, и
        # «48 адресов» в отчёте означало ровно одну работающую полосу.
        lanes_after = steam_lane_totals()
        used_lanes = sum(
            1 for lane, n in lanes_after.items() if n > lanes_before.get(lane, 0)
        )
        requests_made = sum(
            n - lanes_before.get(lane, 0) for lane, n in lanes_after.items()
        )
        gap = request_interval if request_interval is not None else MIN_REQUEST_INTERVAL
        rate = requests_made / elapsed * 60 if elapsed > 0 else 0.0

        log.info(
            "watchlist: chat_id=%s прогон за %.1f с — предметов %d (ошибок %d), "
            "воркеров %d, полос троттлинга %d, пауза %.1f с -> ВЫШЛО %.0f запросов в минуту. "
            "Суммарно по фазам (идут внахлёст): Steam %.1f с (из них троттлинг %.1f с), "
            "отбор+Upstash %.1f с, Telegram %.1f с",
            chat_id, elapsed, stats.items, stats.failed, workers, used_lanes, gap, rate,
            stats.steam, throttle_wait, stats.compute, stats.send,
        )

        # Судьба находок. Счётчики считались давно, но в отчёт не попадали, и
        # последний шаг конвейера оставался невидимым: прогон 21:12 нашёл ОДИН
        # оффер, дедуп его съел, в чат не ушло ничего — и по логу это выглядело
        # ровно как «не нашлось». Три числа закрывают вопрос «почему молчит».
        log.info(
            "watchlist: находки — прошли отбор %d, из них новых %d, отправлено %d",
            stats.offers, stats.fresh, stats.sent,
        )
        if stats.offers and not stats.fresh:
            log.info(
                "watchlist: все %d находок уже присылались раньше — дедуп держит "
                "их %d дней, это не пустой прогон",
                stats.offers, WATCH_OFFER_TTL_SECONDS // 86400,
            )

        # Настоящий темп против того, на который рассчитывали.
        #
        # Отчёт годами печатал в графе «полос» число ВОРКЕРОВ, хотя рядом
        # вычислялось (и выбрасывалось) число реально работавших полос
        # троттлинга. Разница не косметическая: пауза держится ПО ПОЛОСЕ, а
        # полоса — это адрес из пула. Пока адресов было девять, «пауза 4 с»
        # означала потолок 2.2 запроса в секунду и в отчёте честно виднелся
        # троттлинг. Стоило добавить логинов до сорока семи — потолок стал
        # 11.7 запроса в секунду, тормоз перестал срабатывать вовсе
        # («троттлинг 0.0 с»), и прогон ускорился вдвое сам по себе. Со стороны
        # это выглядело как необъяснимое ускорение, потому что число, по
        # которому это можно было понять, в лог не попадало.
        #
        # Важно, что пул — это ОДИН шлюз под разными логинами (см.
        # ProxyPool.single_gateway). Даёт ли он на каждый логин свой исходящий
        # адрес — вопрос к /proxycheck, и от ответа зависит, сорок семь у нас
        # бюджетов или один, поделённый на сорок семь.
        # Что разбор вытащил из ответов. Раньше об этом в логе не было ни
        # строчки, и «проверено 619 предметов, ничего не нашлось» одинаково
        # выглядело и при живом рынке, и при сломанном разборе: ошибок ноль,
        # находок ноль, объяснить нечем.
        parse_after = steam_parse_totals()
        got = {k: parse_after[k] - parse_before.get(k, 0) for k in parse_after}
        if got["blocks"]:
            log.info(
                "watchlist: разбор — строк лотов в ответах %d, понято %d (%.0f%%), "
                "из них со стикерами %d (%.0f%%)",
                got["blocks"], got["listings"],
                got["listings"] / got["blocks"] * 100,
                got["with_stickers"],
                got["with_stickers"] / got["listings"] * 100 if got["listings"] else 0.0,
            )
            if got["listings"] < got["blocks"] * 0.9:
                log.warning(
                    "watchlist: разбор понял только %d строк из %d — остальные выпали "
                    "молча. Это не «рынок пустой», это сломанная разметка или чужая "
                    "валюта. Образец: %s",
                    got["listings"], got["blocks"], steam_parse_sample(),
                )
            else:
                # Разбор в порядке — значит вопрос «почему пусто» переезжает на
                # отбор, и ответ должен быть тут же, а не выясняться логами.
                after = analyzer.offer_drops()
                delta = {
                    k: after[k] - drops_before.get(k, 0)
                    for k in after if k != "best_markup"
                }
                delta = {k: v for k, v in delta.items() if v}
                if delta:
                    best = after.get("best_markup")
                    limits = analyzer.offer_limits()
                    log.info(
                        "watchlist: стикерный отбор — %s. Лучшая наценка за прогон: %s. "
                        "Пороги: %s",
                        ", ".join(f"{k} {v:.0f}" for k, v in delta.items()),
                        f"{best:.0f}%" if best is not None else "—",
                        ", ".join(
                            f"{k} {v:g}" for k, v in limits.items() if v is not None
                        ) or "не заданы",
                    )
                    # Самый частый исход и самый неочевидный: всё работает, а
                    # порог отстоит от рынка на считанные проценты. Пока это
                    # приходилось высчитывать в уме, «ничего не нашлось»
                    # читалось как поломка.
                    _log_sticker_coverage(
                        sticker_prices_before, pricing.sticker_price_totals()
                    )

                    # Подсказка только когда порог ДЕЙСТВИТЕЛЬНО не пустил:
                    # лучшая наценка выше него, но не в разы. Без нижней
                    # границы она срабатывала и на удачных прогонах и писала
                    # «не хватило -2 п.п.» при лучшей наценке 0% и пороге 2% —
                    # то есть жаловалась на порог, который лот прошёл.
                    ceiling = limits.get("наценка до %")
                    if best is not None and ceiling and ceiling < best <= ceiling * 2:
                        log.info(
                            "watchlist: до находок не хватило %.0f п.п. — лучший лот "
                            "просил %.0f%% наценки при пороге %g%%. Это настройка, "
                            "а не поломка",
                            best - ceiling, best, ceiling,
                        )
            if got["listings"] > 200 and not got["with_stickers"]:
                log.warning(
                    "watchlist: из %d разобранных лотов НИ ОДНОГО со стикерами. "
                    "Для стикерного арбитража это означает пустой прогон при живом "
                    "рынке — проверь STICKER_RE против нынешней разметки Steam",
                    got["listings"],
                )
        elif stats.items:
            log.warning(
                "watchlist: ответы пришли, а строк лотов в них разбор не увидел ни "
                "одной на %d предметов — смотри предупреждение разбора выше",
                stats.items,
            )

        planned = used_lanes * 60 / gap if gap > 0 else float("inf")
        if rate > planned * 1.5 and requests_made > 20:
            log.warning(
                "watchlist: темп %.0f запросов в минуту заметно выше расчётного %.0f "
                "(полос %d, пауза %.1f с) — тормоз не сработал, проверь настройку",
                rate, planned, used_lanes, gap,
            )
        elif used_lanes > 1:
            log.info(
                "watchlist: потолок темпа сейчас %.0f запросов в минуту "
                "(%d полос при паузе %.1f с). Если за логинами один адрес, "
                "весь этот темп видит он один — проверить: /proxycheck",
                planned, used_lanes, gap,
            )

        if rate_limit_hit:
            market_hash_name, e = rate_limit_hit[0]
            log.warning("watchlist: прогон chat_id=%s остановлен из-за рейт-лимита: %s", chat_id, e)
            # scrub на самой отправке — вторым рубежом. Текст уже чистит
            # steam_client, но сюда приходит ЛЮБОЕ исключение SteamRateLimited,
            # в том числе из мест, куда чистку однажды забудут добавить. Один
            # пароль от прокси так уже уехал в переписку.
            # Автоскан пишет сразу, но один раз за паузу.
            if scan_digest.set_closed(chat_id, True) or mode != SCAN_CYCLE:
                wait = blocking_cooldown() / 60
                text = (
                    f"⏸ Steam пока не отдаёт лоты: успел открыть {stats.items} предмет(ов). "
                    "Проверяю примерно раз в 40 минут и сам продолжу, запускать ничего не нужно."
                    if wait > 0 else f"⏸ Скан остановлен на «{market_hash_name}»: {e}"
                )
                await bot.send_message(chat_id=chat_id, text=scan_errors.scrub(text))
        return WatchlistScanReport(
            found_any=found_any, items=stats.items, profile=stats, wall=elapsed,
            workers=workers, throttle=throttle_wait,
            interval=request_interval if request_interval is not None else MIN_REQUEST_INTERVAL,
            # Прямой адрес плюс пул: столько исходящих полос было доступно, и
            # именно между ними делится пауза троттлинга.
            lanes=used_lanes, retries=run_retries, lock_wait=lock_wait, note=note,
            waiting=unfinished or books.waiting,
            left_lots=books.left_pages * market_watch.DEFAULT_PAGE_LOTS,
        )
    finally:
        _watchlist_running.discard(chat_id)


def _eta(pages: int, stats) -> str:
    """Сколько займут столько порций: часть лимита уходит на новые лоты и на сбои Steam."""
    failed = len(stats.errors)
    useful = max(0.3, stats.items / (stats.items + failed)) if stats.items else 0.6
    minutes = pages / (steam_pace.per_day() * useful * (1 - 1 / NEW_LOTS_SHARE)) * 24 * 60
    if minutes < 55:
        return f"≈{max(10, round(minutes / 10) * 10)} мин"
    hours = minutes / 60
    size, unit = (hours / 24, "дн.") if hours >= 48 else (hours, "ч")
    return f"≈{size:.1f}".replace(".0", "").replace(".", ",") + " " + unit


def _progress_bar(done: int, total: int) -> str:
    filled = 10 if done >= total else int(done / total * 10)
    return "▓" * filled + "░" * (10 - filled)


def _scan_note(books: _BookPass, planned: int, stats, unfinished: int, untouched: int, traffic: dict) -> str:
    done = planned - untouched
    lines = []
    if untouched:
        lines += [
            f"📊 Проверено {done} из {planned} предметов",
            f"{_progress_bar(done, planned)} {int(done / planned * 100)}%",
            f"⏳ Осталось предметов: {untouched} (до {untouched * market_watch.DEFAULT_PAGE_LOTS} лотов), {_eta(untouched, stats)}",
            "Сначала смотрю 20 самых дешёвых лотов у каждого, потом остальные.",
        ]
    elif unfinished and books.left_pages:
        lots = books.left_pages * market_watch.DEFAULT_PAGE_LOTS
        lines += [
            f"✅ Дешёвые лоты проверены у всех {planned} предметов",
            f"⏳ Осталось лотов подороже: до {lots}, {_eta(books.left_pages, stats)}",
        ]
    else:
        lines.append(f"✅ Все {planned} предметов проверены, слежу за новыми лотами.")
        if books.waiting:
            lines.append(f"Предметов с новыми лотами в очереди: {books.waiting}, открою в следующий заход.")
    lines.append("")
    lines.append(f"За этот заход: предметов {stats.items}, лотов {stats.listings}, "
                 f"из них с наклейками {stats.with_stickers}.")
    if books.checked < planned:
        lines.append(f"Цены прочитал у {books.checked} из {planned}.")
    if steam_client.STEAM_LOGIN_SECURE and not steam_login_active():
        lines.append(f"⚠️ {steam_login_status()[0].upper()}{steam_login_status()[1:]}.")
    if traffic["proxy"]:
        lines.append(f"Трафик прокси ≈{traffic['proxy'] / 1024 / 1024:.1f} МБ.")
    return "\n".join(lines)


def _format_scan_done(report: "WatchlistScanReport") -> str:
    """
    Единый текст итога и для /scanall, и для автоскана — специально ОДИН И ТОТ
    ЖЕ формат, чтобы пользователь видел одинаковое сообщение независимо от
    того, кто запустил прогон.

    Ошибки прогона идут сюда же, а не отдельным сообщением: они относятся
    именно к этому прогону, и «Готово» без них врёт. Отдельно про случай,
    когда упало ВСЁ: тогда и первая строка другая — писать «проверено 618,
    ничего не нашлось» там, где ни один предмет не проверился, нельзя.
    """
    errors = getattr(report.profile, "errors", []) if report.profile else []
    failed = len(errors)
    # report.items считает только УСПЕШНО обработанные предметы: упавший
    # возвращается из _watchlist_scan_item до строки count("items"). Значит
    # взято за прогон было items + failed, и вычитать ошибки ещё раз нельзя.
    attempted = report.items + failed

    if failed and not report.items:
        head = f"Готово: проверить не удалось ни одного предмета из {attempted}."
    elif report.found_any:
        head = "🔔 Заход закончен: есть находки, они выше."
    else:
        head = "Заход закончен: находок нет."

    lines = [head]
    if report.note:
        lines += ["", report.note]
    lines += scan_errors.summarize(errors, items=attempted)
    return "\n".join(lines)


async def _notify_steam_open(bot, chat_id: int) -> None:
    if scan_digest.set_closed(chat_id, False):
        await bot.send_message(chat_id=chat_id, text="▶️ Steam снова отдаёт лоты, продолжаю скан.")


async def _after_auto_scan(bot, chat_id: int, report: "WatchlistScanReport") -> None:
    """Итог захода — в сводку. Сразу пишем только о настоящих ошибках."""
    errors = report.profile.errors
    busy = [e for e in errors if _looks_temporary(e[1])]
    scan_digest.add(
        chat_id, items=report.items, lots=report.profile.listings, offers=report.profile.sent,
        busy=len(busy), left=report.left_lots)
    # Временные сбои бывают в каждом заходе. Но если не открылось совсем ничего —
    # это уже не случайность.
    broken = errors if len(errors) >= 5 and not report.items else [
        e for e in errors if not _looks_temporary(e[1])]
    reasons = {reason for reason, _ in scan_errors.group(broken)}
    if any([scan_digest.new_error(chat_id, reason) for reason in reasons]):
        lines = scan_errors.summarize(broken, items=report.items + len(errors))
        await bot.send_message(chat_id=chat_id, text="\n".join(lines).strip())


async def scan_digest_job(context: ContextTypes.DEFAULT_TYPE):
    """Сводка автоскана в 9:00 и 21:00 МСК."""
    for chat_id in ALLOWED_CHAT_IDS:
        if await get_watch_paused(chat_id):
            continue
        await context.bot.send_message(chat_id=chat_id, text=scan_digest.text(chat_id))
        scan_digest.reset(chat_id)


OWNER_PATH = Path(__file__).parent / "owner_local.json"


async def _resolve_owner() -> None:
    """
    Если ALLOWED_CHAT_IDS не задан, владелец — единственный чат с вотчлистом.
    Запоминаем его в файле на сервере, чтобы чужой вотчлист потом ничего не менял.
    """
    global ALLOWED_CHAT_IDS
    if ALLOWED_CHAT_IDS:
        return
    try:
        ALLOWED_CHAT_IDS = frozenset({int(json.loads(OWNER_PATH.read_text(encoding="utf-8"))["chat_id"])})
        return
    except FileNotFoundError:
        pass
    except (OSError, ValueError, KeyError, TypeError) as e:
        log.error("доступ: файл владельца не прочитан: %s", type(e).__name__)
    try:
        owners = [c for c in await all_watchlist_chat_ids(strict=True) if await get_watchlist(c)]
    except Exception:  # noqa: BLE001 — хранилище недоступно, попробуем на следующем старте
        log.exception("доступ: не смог определить владельца")
        return
    if len(owners) != 1:
        log.error("доступ: чатов с вотчлистом %d — владельца сам не выбираю", len(owners))
        return
    ALLOWED_CHAT_IDS = frozenset(owners)
    try:
        OWNER_PATH.write_text(json.dumps({"chat_id": owners[0]}), encoding="utf-8")
    except OSError as e:
        log.error("доступ: владельца не записал: %s", type(e).__name__)


_steam_login_task: asyncio.Task | None = None
_steam_renew_warned = False


def _steam_login_text(seen: bool = False) -> str:
    if seen:
        return "Код открыт. Подтверди вход в приложении Steam."
    return (
        "Вход в Steam. Нажми кнопку — откроется приложение Steam, там подтверди вход. "
        "Не открылось — отсканируй этот код с другого экрана: приложение Steam → Steam Guard → сканер.\n\n"
        "Страна входа будет страной сервера бота, это нормально. Код действует около 5 минут."
    )


async def _steam_login_flow(bot, chat_id: int) -> None:
    async def say(text: str) -> None:
        await bot.send_message(chat_id=chat_id, text=text)

    def keyboard(url: str) -> InlineKeyboardMarkup:
        return InlineKeyboardMarkup([[InlineKeyboardButton("Открыть в Steam", url=url)]])

    message = None
    try:
        qr = await steam_login.begin()
        png = steam_login.qr_png(qr.url)
        if png:
            message = await bot.send_photo(
                chat_id=chat_id, photo=png, caption=_steam_login_text(), reply_markup=keyboard(qr.url))
        else:
            message = await bot.send_message(
                chat_id=chat_id, text=_steam_login_text(), reply_markup=keyboard(qr.url))
        shown, seen = qr.url, False
        deadline = time.monotonic() + steam_login.WAIT_SECONDS
        done = False
        while time.monotonic() < deadline:
            await asyncio.sleep(qr.interval)
            try:
                done = await steam_login.poll(qr)
            except steam_login.LoginUnavailable as e:
                log.info("вход в Steam: %s, повторяю", e)
                continue
            if done:
                break
            if qr.url != shown or qr.seen != seen:
                shown, seen = qr.url, qr.seen
                try:
                    if png:
                        await message.edit_media(
                            InputMediaPhoto(steam_login.qr_png(qr.url), caption=_steam_login_text(seen)),
                            reply_markup=keyboard(qr.url))
                    else:
                        await message.edit_text(_steam_login_text(seen), reply_markup=keyboard(qr.url))
                except TelegramError as e:
                    log.warning("вход в Steam: не обновил код в чате: %s", type(e).__name__)
        if not done:
            await say("Время вышло, вход не подтверждён. Попробуй ещё раз: /steamlogin")
            return
        log.info("вход в Steam выполнен: %s", steam_login_status())
        try:
            ok = await steam_login.accepted()
        except (steam_login.LoginUnavailable, steam_login.LoginError) as e:
            log.warning("вход в Steam: проверка не прошла: %s", e)
            ok = None
        log.info("вход в Steam: Steam видит вход: %s", ok)
        if ok is False:
            await say("Steam подтвердил вход, но куку не принял. Напиши Claude — посмотрит логи.")
        else:
            await say(f"✅ Вошёл в Steam как {steam_login.account_name() or 'аккаунт'}. "
                      "Продлевать вход буду сам. Теперь запусти /scanall.")
    except steam_login.LoginError as e:
        log.warning("вход в Steam не удался: %s", e)
        await say(f"❌ Steam не дал войти ({e}): вход отклонён или код истёк. Ещё раз: /steamlogin")
    except steam_login.LoginUnavailable as e:
        log.warning("вход в Steam не удался: %s", e)
        await say(f"❌ Steam сейчас не отвечает ({e}). Попробуй позже: /steamlogin")
    except Exception as e:  # noqa: BLE001 — без трейсбека: в нём могут оказаться токены
        log.error("вход в Steam сломался: %s", type(e).__name__)
        await say("❌ Вход сломался на стороне бота. Напиши Claude — посмотрит логи.")
    finally:
        if message is not None:
            try:
                await message.delete()
            except TelegramError as e:
                log.debug("вход в Steam: код не удалён: %s", type(e).__name__)


async def steamlogin(update: Update, context: ContextTypes.DEFAULT_TYPE):
    global _steam_login_task, _steam_renew_warned
    if not ALLOWED_CHAT_IDS or update.effective_chat.type != "private":
        await update.message.reply_text(
            "Вход в Steam доступен только владельцу в личном чате, а владелец ещё не определён. Напиши Claude.")
        return
    arg = (context.args[0].lower() if context.args else "")
    running = _steam_login_task is not None and not _steam_login_task.done()
    if arg in ("выйти", "выход", "off", "выкл"):
        if running:
            _steam_login_task.cancel()
        steam_login.forget()
        log.info("вход в Steam удалён командой")
        await update.message.reply_text(
            "Вход удалён с сервера. Чтобы закрыть его и у Steam: приложение Steam → Steam Guard → "
            "Авторизованные устройства → убрать «Dextrade bot».")
        return
    if running:
        await update.message.reply_text("Вход уже идёт — подтверди его по кнопке выше.")
        return
    if steam_login.saved() and steam_login_active() and arg not in ("заново", "новый"):
        await update.message.reply_text(
            f"Уже вошёл в Steam как {steam_login.account_name() or 'аккаунт'}: {steam_login_status()}, "
            "продлеваю сам.\n/steamlogin заново — войти другим аккаунтом\n/steamlogin выйти — удалить вход")
        return
    _steam_renew_warned = False
    # Отдельной задачей: ожидание до 5 минут не должно держать остановку бота.
    _steam_login_task = asyncio.create_task(_steam_login_flow(context.bot, update.effective_chat.id))


async def steam_renew_job(context: ContextTypes.DEFAULT_TYPE):
    """Продлевает куку входа; отказ Steam сообщает владельцу один раз."""
    global _steam_renew_warned
    try:
        if await steam_login.renew_if_needed():
            _steam_renew_warned = False
            log.info("вход в Steam продлён: %s", steam_login_status())
    except steam_login.LoginUnavailable as e:
        log.warning("вход в Steam не продлён, повторю: %s", e)
    except steam_login.LoginError as e:
        log.error("вход в Steam не продлён, Steam отказал: %s", e)
        if not _steam_renew_warned:
            _steam_renew_warned = True
            for chat_id in ALLOWED_CHAT_IDS:
                await context.bot.send_message(
                    chat_id=chat_id, text="⚠️ Steam больше не продлевает вход. Войди заново: /steamlogin заново")


async def market_check_job(context: ContextTypes.DEFAULT_TYPE):
    """
    Раз за запуск: отдаёт ли Steam стакан и лоты. Итог только в лог.
    """
    name = "AK-47 | Redline (Field-Tested)"
    log.info("проверка маркета: %s", steam_login_status())
    try:
        book = await fetch_order_book(name)
        log.info("проверка маркета: стакан есть, от $%.2f (%s %.2f)",
                 steam_fx.to_usd(book.sell[0][0], book.currency),
                 steam_fx.CODES.get(book.currency, book.currency), book.sell[0][0] / 100)
    except Exception as e:  # noqa: BLE001 — проверка справочная
        log.warning("проверка маркета: %s: %s", type(e).__name__, scan_errors.scrub(str(e)))
    # Одну порцию лотов — только если в этом окне их ещё не просили и паузы нет:
    # частые перезапуски не должны тратить лимит.
    if steam_pace.left() < steam_pace.budget() or steam_client.steam_cooldown_remaining("listings") > 0:
        return
    try:
        lots = await fetch_all_listings(name, 1)
        log.info("проверка маркета: лоты есть — %d, с наклейками %d",
                 len(lots), sum(1 for l in lots if l.stickers))
    except Exception as e:  # noqa: BLE001
        log.warning("проверка маркета, лоты: %s: %s", type(e).__name__, scan_errors.scrub(str(e)))


_PROBE_EVERY_SECONDS = 35 * 60
_last_probe = float("-inf")


async def _probe_steam() -> bool:
    """Раз в 40 минут (шаг автоскана) во время паузы — один запрос лотов."""
    global _last_probe
    if time.monotonic() - _last_probe < _PROBE_EVERY_SECONDS:
        return False
    _last_probe = time.monotonic()
    return await steam_client.probe_listings("AK-47 | Redline (Field-Tested)", steam_login_active())


async def watchlist_scan_job(context: ContextTypes.DEFAULT_TYPE):
    chat_id = context.job.data["chat_id"]
    report = None
    try:
        if await get_watch_paused(chat_id):
            log.info("watchlist: chat_id=%s на паузе (/watchpause), пропускаю прогон", chat_id)
            return
        if steam_client.steam_cooldown_remaining("listings") > 0 and await _probe_steam():
            await _notify_steam_open(context.bot, chat_id)
        cooldown = blocking_cooldown()
        if cooldown > 0:
            log.info(
                "watchlist: chat_id=%s пропускает прогон — кулдаун Steam ещё %.0f мин", chat_id, cooldown / 60
            )
            if scan_digest.set_closed(chat_id, True):
                await context.bot.send_message(
                    chat_id=chat_id,
                    text="⏸ Steam не отдаёт лоты. Проверяю примерно раз в 40 минут и напишу, когда откроет.")
            return

        # Заход, начатый под конец ночи, на дневном темпе тянулся бы часами.
        deadline = time.monotonic() + 1.5 * steam_pace.RUN_SECONDS
        report = await _run_watchlist_scan(
            context.bot, chat_id,
            stopped=lambda: not context.application.running or time.monotonic() > deadline)
        # Итоги — дважды в день (scan_digest_job); находки уходят сразу своими сообщениями.
        if report is not None:
            await _after_auto_scan(context.bot, chat_id, report)
    finally:
        # Планируем следующий прогон только теперь, ПОСЛЕ завершения текущего —
        # так интервал = "N минут после окончания предыдущего", а не "каждые N
        # минут по часам", и прогоны никогда не накладываются друг на друга,
        # сколько бы времени ни занял список. Перечитываем интервал из
        # хранилища на случай, если его поменяли командой, пока шёл этот прогон.
        interval = await _get_watch_interval(chat_id)
        # Есть недосмотренное — не ждём полный интервал, а продолжаем, как только
        # у Steam освободится лимит.
        soon = blocking_cooldown() / 60
        if report is not None and report.waiting:
            soon = max(soon, (steam_pace.RUN_SECONDS - report.wall) / 60, 0.5)
        _schedule_watchlist_job(context.job_queue, chat_id, min(interval, soon + 0.5) if soon else interval)


# ---------------------------------------------------------------------------
# Кросс-маркет арбитраж: сканируем рынок CSFloat и сравниваем с ценой Steam
# ---------------------------------------------------------------------------

def _arb_interval(settings: dict) -> float:
    """
    Интервал автоскана арбитража для чата: заданный командой /setarb, иначе
    общий из окружения. Отдельной функцией, потому что спрашивают его четыре
    разных места, и «забыл посмотреть в настройки чата» здесь означает тихий
    возврат к старому расписанию.
    """
    value = settings.get("interval")
    return float(value) if value else ARB_INTERVAL_MINUTES


# Часовая квота CSFloat на КЛЮЧ (x-ratelimit-limit). Не умножается числом
# прокси — проверено в проде: при семи адресах счётчик шёл одной цепочкой.
CSFLOAT_HOURLY_BUDGET = 200


def _arb_budget_problem(interval_minutes: float) -> str | None:
    """
    Влезает ли выбранный интервал в квоту CSFloat — и если нет, чем это
    кончится и что с этим делать.

    Считать надо явно и говорить вслух, потому что перебор проявляется не
    ошибкой, а тишиной: первые прогоны часа отрабатывают, дальше квота
    выбрана, всё падает на 429 и подборка приходит пустой. Со стороны это
    неотличимо от «ничего выгодного не нашлось».
    """
    if interval_minutes <= 0:
        return None
    per_scan = -(-ARB_TARGET_LISTINGS // csfloat_client.MAX_LIMIT)  # округление вверх
    scans_per_hour = 60 / interval_minutes
    needed = per_scan * scans_per_hour
    if needed <= CSFLOAT_HOURLY_BUDGET:
        return None

    safe_interval = 60 * per_scan / CSFLOAT_HOURLY_BUDGET
    safe_target = int(CSFLOAT_HOURLY_BUDGET / scans_per_hour) * csfloat_client.MAX_LIMIT
    return (
        f"⚠️ {ARB_TARGET_LISTINGS} лотов каждые {interval_minutes:g} мин = "
        f"{needed:.0f} запросов в час при доступных {CSFLOAT_HOURLY_BUDGET}.\n"
        f"Квота кончится к середине часа, дальше прогоны будут падать на 429 "
        f"и подборка придёт пустой.\n"
        f"Влезет: интервал от {safe_interval:.0f} мин, либо ARB_TARGET_LISTINGS="
        f"{safe_target} при нынешнем интервале."
    )


def _schedule_arb_job(job_queue, chat_id: int, delay_minutes: float = ARB_INTERVAL_MINUTES) -> None:
    """Следующий прогон арбитража — одноразовой джобой, как и у вотчлиста (без наложений)."""
    for job in job_queue.get_jobs_by_name(f"{ARB_JOB_PREFIX}{chat_id}"):
        job.schedule_removal()
    job_queue.run_once(
        arb_scan_job,
        when=delay_minutes * 60,
        data={"chat_id": chat_id},
        name=f"{ARB_JOB_PREFIX}{chat_id}",
    )


def _format_arb_chunks(offers) -> list[str]:
    """Сообщения по арбитражным находкам, разбитые под лимит Telegram."""
    lines = [
        f"💱 CSFloat дешевле Steam — найдено {len(offers)}\n"
        f"<i>Цена Steam — оценка, а не текущая нижняя цена в стакане: "
        f"проверяй лот перед покупкой. "
        f"«Чистыми» = сколько останется при перепродаже в Steam по этой цене, "
        f"за вычетом комиссии Steam ~{(1 - STEAM_FEE_MULTIPLIER) * 100:.0f}%. "
        f"Помни: выручка в Steam приходит на кошелёк и не выводится.</i>"
    ]

    for o in offers[:15]:
        # Лот мог попасть сюда из-за наклеек, а не из-за цены — тогда сам скин
        # бывает и дороже Steam, и писать "дешевле на -2%" было бы враньём.
        if o.discount_pct >= 0:
            price_cmp = f"дешевле на {o.discount_pct:.1f}%"
        else:
            price_cmp = f"дороже на {abs(o.discount_pct):.1f}%"
        net = f"+${o.net_after_fee:.2f}" if o.net_after_fee >= 0 else f"-${abs(o.net_after_fee):.2f}"
        window_label = {"last_24h": "за сутки", "last_7d": "за неделю"}.get(
            o.steam_price_window or "", o.steam_price_window or ""
        )
        steam_part = f"Steam ${o.steam_price:.2f}"
        if window_label:
            steam_part += f" ({window_label})"
        # Имя в <code> — в Telegram такой блок копируется одним нажатием.
        # Нужно, чтобы название можно было тут же вставить в поиск на площадке.
        block = (
            f"<code>{html_module.escape(o.market_hash_name)}</code>\n"
            f"  CSFloat ${o.csfloat_price:.2f} | {steam_part} | {price_cmp}\n"
            f"  чистыми при перепродаже: {net}"
        )
        # Второе мнение по цене. Показываем всегда, когда оно есть: подтверждение
        # усиливает доверие к находке, а расхождение — прямой повод проверить
        # предмет руками перед покупкой.
        if o.steam_price_second_opinion:
            block += f"\n  <i>{html_module.escape(o.steam_price_second_opinion)}</i>"
        if o.float_value is not None:
            block += f"\n  флоат {o.float_value:.5f}"
        # Раньше тут стояло "продаж на Steam" — это было враньём. Число берётся
        # из reference.quantity, его считает сам CSFloat, и к продажам в Steam
        # оно отношения не имеет. Подписываем по источнику.
        if o.steam_volume is not None:
            block += f" | в обороте по CSFloat: {o.steam_volume}"
        if o.stickers:
            block += f"\n  <code>{html_module.escape(', '.join(o.stickers))}</code>"
            if o.stickers_value > 0:
                block += f"\n  наклейки ≈${o.stickers_value:.2f}"
                if o.sticker_markup_pct is not None:
                    block += f", наценка за них {o.sticker_markup_pct:.1f}%"
            if o.stickers_unpriced:
                block += f" (у {o.stickers_unpriced} цена неизвестна)"
        # Ликвидность важнее скидки: перепродать не торгующийся предмет некому,
        # и вся «выгода» остаётся бумажной.
        if o.steam_sales_recent is False:
            block += "\n  ⚠️ <i>за неделю в Steam не продавался ни разу — выйти обратно будет трудно</i>"
        if o.duplicate_count:
            block += (
                f"\n  <i>таких же лотов ещё {o.duplicate_count} — "
                f"показан самый выгодный</i>"
            )
        block += (
            f'\n  <a href="{o.url}">Купить на CSFloat</a>'
            f' · <a href="{o.steam_url}">Проверить в Steam</a>'
        )
        lines.append(block)

    return _chunk_lines(lines, sep="\n\n")


def _verification_rank(offer) -> tuple:
    """
    Порядок, в котором кандидаты идут на проверку живой ценой Steam.

    Живых запросов восемь на прогон, кандидатов — полторы сотни. Значит вопрос
    не «проверять ли», а «кого из ста пятидесяти».

    Раньше очередь шла по оценочной скидке, по убыванию, — и это худший из
    возможных порядков. Оценка и есть то самое, что мы собрались проверять:
    чем она выше, тем вероятнее, что она просто сломана. Скидка 67% почти
    всегда означает кривую справочную цену, а не находку века (см. историю
    P2000 | Acid Etched в _fill_steam_prices). То есть восемь запросов уходили
    ровно на восемь самых недостоверных чисел в списке.

    Теперь сначала достоверность, потом деньги:

    1. Сошлись ли два независимых источника — прайс-лист csgotrader и справка
       CSFloat. Согласие сильнее любой скидки: оно означает, что проверять
       действительно есть что.
    2. Торгуется ли предмет в Steam. Продаж за неделю не было — перепродать
       некому, и подтверждать нечего, каким бы дешёвым он ни выглядел.
    3. Внутри группы — по АБСОЛЮТНОЙ прибыли, а не по процентам. 60% на
       двухдолларовом лоте это доллар, 25% на двухсотдолларовом — полсотни.
    """
    if offer.steam_sales_recent is False:
        tier = 3          # выйти обратно не выйдет
    elif offer.steam_price_confirmed is True:
        tier = 0          # оба источника сошлись
    elif offer.steam_price_confirmed is None:
        tier = 1          # второго мнения нет
    else:
        tier = 2          # источники разошлись — один из них врёт
    return (tier, -(offer.net_after_fee or 0.0))


async def _verify_against_steam(offers, min_discount_pct: float) -> tuple[list, dict]:
    """
    Проверить кандидатов живой ценой Steam и пересчитать по ней.

    Зачем понадобилось. Двух источников не хватило: прайс-лист csgotrader и
    справка CSFloat расходятся вдвое и систематически. На находках 2026-08-20
    отношение держалось около 2.3 у всех подряд, причём справка почти точно
    совпадала с ценой лота — она и считается по рынку CSFloat, это не цена
    Steam. По двум источникам такое не разрешается: нужен третий, настоящий.

    Дорого это только по запросам — priceoverview отвечает по одному предмету,
    пакетного эндпоинта у Steam нет. Поэтому проверяем ТОЛЬКО то, что уже
    прошло отбор: десяток кандидатов вместо тысячи просмотренных лотов.

    Лот, который не подтвердился, выбрасывается: лучше промолчать, чем звать
    покупать по цене, которой нет.

    Вторым значением возвращается разбивка отсева. Она нужна не для логов, а
    для ответа в чат: «не нашлось» и «не смогли посмотреть» — это разные вещи,
    и путать их нельзя (см. _arb_empty_reason).
    """
    empty = {"unchecked": 0, "steam_failed": 0, "rechecked_below": 0}
    if not offers:
        return offers, empty
    if not STEAM_POOL.enabled() and steam_cooldown_remaining(scope="pricing") > 0:
        # Проверить нечем, значит запас отбора отработать некому — применяем
        # настоящий порог руками. Иначе ослабление отбора протекло бы в чат:
        # кандидат с оценочными 26% при пороге 35% ушёл бы находкой.
        kept = [o for o in offers if o.discount_pct >= min_discount_pct]
        log.warning(
            "arb: Steam на кулдауне и прокси нет — %d из %d оставлены "
            "непроверенными, остальные ниже порога",
            len(kept), len(offers),
        )
        return kept, dict(empty, unchecked=len(kept), rechecked_below=len(offers) - len(kept))

    # Очередь строится заново, а не берётся в порядке отбора: отбор ранжирует
    # по оценке, а проверять надо по достоверности. См. _verification_rank.
    todo = sorted(offers, key=_verification_rank)[:ARB_VERIFY_LIMIT]

    # Кэш и общий потолок живых запросов — те же, что у /markets, и по той же
    # причине: раньше этот скан выстреливал до 80 запросов каждые 10 минут,
    # выжигал все адреса пула на полчаса, и второй канал приходил к пустому
    # пулу. Ресурс Steam общий, значит и экономить его надо сообща.
    cached = await get_steam_prices_batch([o.market_hash_name for o in todo])
    # Как и в /markets: запись без объёма — след недоступности priceoverview,
    # и держать её за полноценную значит продлевать «продаж: ?» на весь срок
    # кэша уже после того, как эндпоинт освободился.
    misses = [o for o in todo if o.market_hash_name not in cached]
    volumeless = [
        o for o in todo
        if o.market_hash_name in cached
        and cached[o.market_hash_name].get("volume") is None
    ]
    fresh_budget = (misses + volumeless)[:STEAM_LIVE_BUDGET]

    # Полос столько, сколько выдержит priceoverview, а НЕ сколько адресов в
    # пуле: этот эндпоинт режется жёстче всех, и 46 прокси означали 46
    # одновременных полос и 53 запроса в минуту (диагностика 2026-08-27).
    lanes = pricing.PRICE_CONCURRENCY
    tiers = Counter(_verification_rank(o)[0] for o in fresh_budget)
    log.info(
        "arb: %d кандидат(ов) из %d: в кэше %d, спрошу у Steam %d, полос %d. "
        "Живые запросы уходят на: источники сошлись %d, второго мнения нет %d, "
        "источники разошлись %d, не торгуется %d",
        len(todo), len(offers), len(cached), len(fresh_budget), lanes,
        tiers[0], tiers[1], tiers[2], tiers[3],
    )

    verified = []
    unchecked = 0        # всего не проверено
    steam_failed = 0     # из них: запрос ушёл, а Steam не ответил
    rechecked_below = 0  # проверены, но по живой цене скидки не оказалось
    semaphore = asyncio.Semaphore(lanes)

    class Cached:
        __slots__ = ("lowest", "volume", "median")

        def __init__(self, entry):
            self.lowest, self.volume, self.median = entry["price"], entry.get("volume"), None

    async def check(offer, session):
        entry = cached.get(offer.market_hash_name)
        # Бюджет проверяем ПЕРЕД кэшем: иначе неполная запись навсегда
        # закрывает предмету дорогу к живому запросу.
        if offer not in fresh_budget:
            return offer, Cached(entry) if entry else None, False
        async with semaphore:
            try:
                live = await get_steam_market_price_retrying(session, offer.market_hash_name)
            except Exception:
                log.info("arb: %s — Steam не ответил", offer.market_hash_name)
                return offer, Cached(entry) if entry else None, True
            if live and live.lowest:
                await set_steam_price(offer.market_hash_name, live.lowest, live.volume)
            return offer, live, True

    async with aiohttp.ClientSession(headers={"User-Agent": "Mozilla/5.0"}) as session:
        checked = await asyncio.gather(*(check(o, session) for o in todo))
        for o, live, attempted in checked:

            if live is None or not live.lowest:
                # Не "не подтвердил", а "не проверяли": разница принципиальная,
                # и раньше лог утверждал первое, когда на деле было второе.
                #
                # Внутри «не проверяли» тоже два разных случая, и их пришлось
                # развести. На кандидата не хватило бюджета живых запросов —
                # это норма, проверим в следующий прогон. Запрос ушёл, а Steam
                # НЕ ОТВЕТИЛ — это отказ, и он означает, что проверять нечем
                # вообще. 2026-09-13 бот пять прогонов подряд писал «ничего
                # подходящего не нашлось», имея по 159 кандидатов и ноль
                # успешных ответов Steam из сорока попыток: оба маршрута были
                # закрыты, а счётчик был один и разницы не показывал.
                unchecked += 1
                if attempted:
                    steam_failed += 1
                continue

            # Замер перекоса делаем ДО перезаписи и по сырому значению —
            # иначе коэффициент сойдётся к единице и отменит сам себя.
            price_ruler.note(o.steam_price_window, o.steam_price_raw, live.lowest)
            was, was_pct = o.steam_price, o.discount_pct
            o.steam_price = live.lowest
            o.steam_price_window = "живая цена Steam"
            # Объём перезаписываем ТОЛЬКО когда он известен. Цена из листингов
            # (запасной путь при забаненном priceoverview) объёма не содержит, и
            # безусловная запись затирала бы признак ликвидности, добытый ранее
            # из окон прайс-листа и reference.quantity — см. _fill_steam_prices.
            if live.volume is not None:
                o.steam_volume = live.volume
                o.steam_sales_recent = bool(live.volume)
            o.discount_pct = (live.lowest - o.csfloat_price) / live.lowest * 100
            o.net_after_fee = live.lowest * STEAM_FEE_MULTIPLIER - o.csfloat_price
            o.steam_price_second_opinion = (
                f"оценка была ${was:.2f} ({was_pct:.0f}%), Steam на самом деле ${live.lowest:.2f}"
            )

            log.info(
                "arb: %s — оценка $%.2f (%.1f%%), Steam на самом деле $%.2f "
                "(медиана $%s, продаж за сутки %s) -> скидка %.1f%%",
                o.market_hash_name, was, was_pct, live.lowest,
                f"{live.median:.2f}" if live.median else "?", live.volume or 0,
                o.discount_pct,
            )

            # Порог применяем ЗАНОВО. Отбор проходил по оценке, а она может
            # быть завышена вдвое — тогда «скидка 58%» после проверки
            # оказывается 4%, и слать такое нельзя: лот отобрали по числу,
            # которого не существует.
            if o.discount_pct < min_discount_pct:
                log.info(
                    "arb: %s — после проверки скидка %.1f%% ниже порога %.0f%%, выбрасываю",
                    o.market_hash_name, o.discount_pct, min_discount_pct,
                )
                rechecked_below += 1
                continue
            verified.append(o)

    if unchecked:
        log.info(
            "arb: %d кандидат(ов) остались непроверенными (бюджет живых запросов %d), "
            "из них %d — потому что Steam НЕ ОТВЕТИЛ на запрос",
            unchecked, STEAM_LIVE_BUDGET, steam_failed,
        )
    verified.sort(key=lambda x: x.discount_pct, reverse=True)
    return verified, {
        "unchecked": unchecked,
        "steam_failed": steam_failed,
        "rechecked_below": rechecked_below,
    }


def _warn_if_over_budget() -> None:
    """
    Сказать при старте, влезает ли настройка скана в квоту CSFloat.

    Считать это надо явно, потому что интуиция здесь подводит. Квота — 200
    запросов в час НА КЛЮЧ, и она НЕ умножается числом прокси: в проде при
    семи разных адресах счётчик шёл одной цепочкой с общим моментом сброса.
    Прокси спасают от блокировки по репутации адреса, но не от квоты.

    Без этой проверки перебор проявляется не сообщением, а пустыми прогонами
    посреди часа: бюджет выбран, все полосы падают на 429, подборка приходит
    пустой — и выглядит это как поломка отбора, а не как исчерпанный лимит.
    """
    per_scan = -(-ARB_TARGET_LISTINGS // csfloat_client.MAX_LIMIT)  # округление вверх
    scans_per_hour = 60 / ARB_INTERVAL_MINUTES if ARB_INTERVAL_MINUTES else 0
    needed = per_scan * scans_per_hour
    budget = 200  # x-ratelimit-limit, наблюдаемый на ключе

    if needed <= budget:
        log.info(
            "csfloat: бюджет в порядке — %d лотов за прогон это %d запросов, "
            "%.0f прогонов в час = %.0f из %d доступных",
            ARB_TARGET_LISTINGS, per_scan, scans_per_hour, needed, budget,
        )
        return

    safe_target = int(budget / scans_per_hour) * csfloat_client.MAX_LIMIT if scans_per_hour else 0
    safe_interval = 60 / (budget / per_scan) if per_scan else 0
    log.warning(
        "csfloat: настройка НЕ влезает в квоту — %d лотов каждые %.0f мин требуют %.0f "
        "запросов в час при доступных %d. Прогоны будут падать на 429 посреди часа. "
        "Варианты: ARB_TARGET_LISTINGS=%d при нынешнем интервале, либо "
        "ARB_INTERVAL_MINUTES=%.0f при нынешней цели",
        ARB_TARGET_LISTINGS, ARB_INTERVAL_MINUTES, needed, budget,
        safe_target, safe_interval,
    )


def _drop_stattrak(names) -> tuple[list, int]:
    """
    Убрать StatTrak-предметы из списка. Возвращает (что осталось, сколько убрали).

    Фильтруем на входе в скан, а не чистим сами списки: предметы остаются в
    вотчлисте, и если фильтр однажды выключат, они снова начнут сканироваться
    без ручного добавления заново.

    Проверка по подстроке без ™ намеренно: символ легко теряется при переносе
    имён между источниками, а "stattrak" в названии обычного скина не
    встречается.
    """
    if not SKIP_STATTRAK:
        return list(names), 0
    kept = [n for n in names if "stattrak" not in n.lower()]
    return kept, len(names) - len(kept)


async def _fill_steam_prices(listings) -> int:
    """
    Проставить лотам цену Steam из прайс-листа csgotrader.app.

    Зачем: модуль CSFloat писался в расчёте на то, что площадка сама кладёт
    цену Steam в каждый лот (item.scm.price), и весь арбитраж считался из
    одного ответа. 2026-08-19 выяснилось, что ключа scm в ответе больше нет
    вообще — ни у одного лота из 50. Отбор при этом молча выбрасывал всё
    подряд («сравнивать не с чем»), и снаружи это выглядело как слишком
    строгий порог: ноль находок при любых настройках.

    Зависеть от чужого необязательного поля тут больше незачем. Прайс-лист
    csgotrader.app бот и так качает для цен стикеров — это статический файл на
    CDN со ВСЕМ каталогом CS2 по market_hash_name, без ключа, лимита и бана по
    IP. Он же переживёт следующее изменение формата у CSFloat.

    Оговорка про смысл числа: там медиана продаж Steam за последние сутки, а не
    текущая нижняя цена в стакане. Для «дешевле рынка» это даже устойчивее
    (разовый выброс не сдвинет), но точной ценой продажи считать нельзя.
    """
    missing = [l for l in listings if l.steam_price is None]
    if not missing:
        return 0

    # Своей сессии тут не нужно: прайс-лист почти всегда отдаётся из памяти,
    # а если всё-таки скачивается — берётся общая сессия процесса.
    prices = await get_csgotrader_price_details()
    if not prices:
        log.warning("arb: прайс-лист csgotrader пуст — цену Steam подставить нечем")
        return 0

    from_reference = 0
    from_pricelist = 0
    confirmed = 0
    disagree = 0
    for l in missing:
        # ЗАПАС НА ВИТРИНЕ — НЕ СКОРОСТЬ ПРОДАЖ, и подставлять его в
        # steam_volume нельзя.
        #
        # reference.quantity от CSFloat — это «сколько таких предметов на
        # рынке», то есть СКОЛЬКО ЛЕЖИТ. Он попал сюда как «замена пропавшему
        # scm.volume», но scm.volume означал ШТУК ПРОДАНО ЗА СУТКИ, и это
        # совсем другая величина: сто лотов могут висеть на витрине годами и
        # не продаться ни разу. Дальше по коду это число сравнивалось с
        # порогом min_steam_volume, заданным в продажах, — то есть фильтр
        # ликвидности сравнивал единицы с единицами другого рода.
        #
        # В /orders это уже исправлено: объём там спрашивается у Steam по
        # короткому списку финалистов. Здесь делать так же нельзя — кандидатов
        # тысячи, а priceoverview отвечает по одному предмету и банит за темп,
        # — поэтому запас кладём в ОТДЕЛЬНОЕ поле. Ликвидность же у арбитража
        # проверяет _verify_against_steam живым запросом по тем, кто прошёл
        # отбор: именно там объём настоящий.
        if l.csfloat_quantity is None and l.reference_quantity is not None:
            l.csfloat_quantity = l.reference_quantity

        found = prices.get(l.market_hash_name)
        # Только суточное окно, без отката на недельное и старше — см.
        # ARB_PRICE_WINDOW.
        listed = found.windows.get(ARB_PRICE_WINDOW) if found else None

        # Была ли за неделю хоть одна продажа в Steam. Окна прайс-листа
        # строятся по состоявшимся сделкам, поэтому наличие last_24h или
        # last_7d — прямое свидетельство, что предмет вообще торгуется.
        # Это единственный независимый от CSFloat признак ликвидности:
        # reference.quantity считает сам CSFloat, и к продажам в Steam он
        # отношения не имеет.
        l.steam_sales_recent = bool(
            found and any(w in found.windows for w in ("last_24h", "last_7d"))
        )

        # Основной источник — прайс-лист, справка CSFloat второе мнение.
        #
        # Порядок менялся дважды, поэтому основание записано явно. Сначала
        # основным был прайс-лист; потом на случае P2000 | Acid Etched (лот
        # $12.04, прайс-лист $28.18, справка $10.44) я решил, что прав CSFloat,
        # и поменял приоритет. Проверка на большем числе предметов показала
        # обратное: с ценой в Steam чаще сходится прайс-лист, а справка CSFloat
        # систематически ниже — что логично, это оценка площадки для СВОЕГО
        # рынка, а не цена Steam.
        #
        # Справка при этом остаётся полезной вдвойне: как второе мнение и как
        # запасной источник там, где предмета нет в прайс-листе (а нет его у
        # заметной доли лотов).
        if listed is not None:
            # Сырое значение остаётся при лоте: по нему потом замеряется сам
            # перекос. А в отбор идёт уже приведённое к линейке низа стакана —
            # той самой, которой меряет проверка. См. price_ruler.
            l.steam_price_raw = listed
            l.steam_price = price_ruler.as_lowest_ask(listed, ARB_PRICE_WINDOW)
            l.steam_price_window = ARB_PRICE_WINDOW
            l.steam_price_spread_pct = found.recent_spread_pct
            from_pricelist += 1

            # Расхождение источников считается по СЫРЫМ числам, без поправки
            # на линейку. Не потому что так точнее, а потому что
            # ARB_SOURCE_GAP_PCT калиброван именно на них: менять линейку и
            # порог согласия одной правкой значит потерять возможность понять,
            # что из двух сработало. К тому же поправка в 13% на фоне типичного
            # расхождения в 100-150% ничего здесь не решает.
            if l.reference_price and l.reference_price > 0:
                gap = abs(listed - l.reference_price) / l.reference_price * 100
                if gap <= ARB_SOURCE_GAP_PCT:
                    confirmed += 1
                    l.steam_price_confirmed = True
                    l.steam_price_windows = f"CSFloat подтверждает: ${l.reference_price:.2f}"
                else:
                    disagree += 1
                    l.steam_price_confirmed = False
                    l.steam_price_windows = (
                        f"CSFloat оценивает в ${l.reference_price:.2f} "
                        f"(расхождение {gap:.0f}%) — проверь перед покупкой"
                    )
            else:
                l.steam_price_windows = found.describe()
            continue

        # Предмета нет в прайс-листе — берём справку CSFloat, иначе потеряли бы
        # заметную часть рынка вовсе.
        if l.reference_price and l.reference_price > 0:
            l.steam_price_raw = l.reference_price
            l.steam_price = price_ruler.as_lowest_ask(
                l.reference_price, price_ruler.CSFLOAT_REFERENCE
            )
            l.steam_price_window = price_ruler.CSFLOAT_REFERENCE
            l.steam_price_windows = "в прайс-листе предмета нет — цена по оценке CSFloat"
            from_reference += 1

    log.info(
        "arb: цена подставлена для %d из %d лотов (%d по прайс-листу, %d по справке CSFloat, "
        "когда предмета в прайс-листе нет). CSFloat подтвердил %d, разошёлся на %d",
        from_pricelist + from_reference, len(missing),
        from_pricelist, from_reference, confirmed, disagree,
    )
    return from_reference + from_pricelist


class ArbRun(NamedTuple):
    """
    Чем кончился прогон арбитража.

    Раньше отсюда возвращалось одно число — сколько отправлено, — и /arbnow
    на любой ноль отвечал «ничего подходящего не нашлось». За этим нулём
    прячутся четыре совершенно разных исхода, и три из них означают не «рынок
    пуст», а «мы не смогли посмотреть». Пока они были неразличимы, мёртвый
    Steam выглядел как спокойный рынок.
    """

    sent: int = 0
    candidates: int = 0        # прошли отбор до проверки живой ценой
    unchecked: int = 0         # не проверены совсем
    steam_failed: int = 0      # из них: Steam не ответил на запрос
    rechecked_below: int = 0   # проверены, но живая цена скидку не подтвердила
    duplicates: int = 0        # подтвердились, но уже присылались


async def _add_top_discount_page(listings, settings):
    """
    Добрать страницу выдачи CSFloat, отсортированной по скидке к их справке.

    Основной скан идёт по свежести, и это правильно: список «по скидке» почти
    не обновляется, наверху там висят лоты со сломанным ориентиром — справочная
    цена завышена, скидка бумажная (основание целиком в ARB_SORT_BY). Поэтому
    сортировку целиком на неё не переводим и сейчас.

    Но за час в том списке всё же меняется пять-шесть позиций, и вот они
    настоящие: лот с реальной скидкой живёт минуты, потом его выкупают. Сейчас
    мы их не видим вовсе — широкий скан по свежести ловит их только случайно.
    Одна страница стоит один запрос из тридцати, а протухшие позиции всё равно
    отсеет проверка живой ценой Steam. Цена ошибки здесь заведомо мала, цена
    пропуска — нет.

    Отказ добора не отменяет прогон: широкий скан уже отработал, и терять его
    из-за необязательной страницы нельзя.
    """
    if ARB_DISCOUNT_PAGES <= 0:
        return listings
    try:
        extra = await csfloat_client.fetch_market(
            pages=ARB_DISCOUNT_PAGES,
            sort_by="highest_discount",
            min_price=settings["min_price"],
            max_price=settings["max_price"],
        )
    except (CSFloatRateLimited, CSFloatError) as e:
        log.info("arb: страницу «по скидке» добрать не удалось: %s", e)
        return listings

    known = {l.listing_id for l in listings}
    fresh = [l for l in extra if l.listing_id not in known]
    log.info(
        "arb: добор «по скидке» — %d лот(ов), из них не попавших в широкий скан %d",
        len(extra), len(fresh),
    )
    return listings + fresh


async def _run_arb_scan(bot, chat_id: int) -> ArbRun | None:
    """
    Один прогон арбитража. Возвращает итог прогона, либо None, если прогон не
    запускался (выключено / уже идёт / кулдаун).
    """
    settings = await get_arb_settings(chat_id)
    if settings["min_discount"] is None:
        return None
    if chat_id in _arb_running:
        log.info("arb: прогон для chat_id=%s уже идёт, пропускаю", chat_id)
        return None
    if csfloat_client.cooldown_remaining() > 0:
        log.info(
            "arb: chat_id=%s пропускает прогон — кулдаун CSFloat ещё %.0f мин",
            chat_id, csfloat_client.cooldown_remaining() / 60,
        )
        return None

    _arb_running.add(chat_id)
    try:
        # Глубина по остатку квоты, а не всегда ARB_TARGET_LISTINGS.
        #
        # Раньше автоскан просил свои 1500 лотов безусловно: это 30 запросов,
        # шесть прогонов в час, 180 из 200 доступных. Он выбирал окно почти
        # целиком независимо от того, сколько там осталось, — и при
        # исчерпанной квоте честно шёл получать 429 на каждой полосе, а
        # ручным командам (/orders, /csfloatapi) не оставалось ничего.
        #
        # Это ограничение СВЕРХУ, а не новый расход: больше ARB_TARGET_LISTINGS
        # скан по-прежнему не просит.
        target, why = _quota_aware_target(
            ARB_TARGET_LISTINGS, reserve=ARB_SCAN_RESERVE,
            minimum=ARB_SCAN_MIN_LISTINGS, spent_on="добор и проверку",
        )
        if target == 0:
            raise CSFloatRateLimited(
                f"Арбитраж пропускает круг: {why}. Окно сбросится само — "
                f"{csfloat_client.budget_description() or 'момент сброса неизвестен'}"
            )
        log.info("arb: chat_id=%s глубина скана — %d лотов (%s)", chat_id, target, why)

        listings = await csfloat_client.fetch_market_wide(
            target=target,
            sort_by=ARB_SORT_BY,
            min_price=settings["min_price"],
            max_price=settings["max_price"],
        )
        listings = await _add_top_discount_page(listings, settings)
        await _fill_steam_prices(listings)
        offers = find_arbitrage_offers(
            listings,
            # С запасом: решает проверка живой ценой, а не оценка. См.
            # ARB_PREFILTER_MARGIN_PCT.
            min_discount_pct=max(0.0, settings["min_discount"] - ARB_PREFILTER_MARGIN_PCT),
            min_price=settings["min_price"],
            max_price=settings["max_price"],
            min_steam_volume=settings["min_volume"],
            sticker_max_markup_pct=settings["sticker_markup"],
        )
        log.info(
            "arb: chat_id=%s просмотрено %s лотов, подошло %s",
            chat_id, len(listings), len(offers),
        )
        # Все окна цены по каждой находке. Это то, чего не хватило, когда цена
        # разошлась с реальной в 2.4 раза: по одному числу нельзя было понять,
        # взяли мы устаревшее окно или в файле лежит не то, что мы думаем.
        # Теперь спорную находку можно разобрать прямо по логу, не гадая.
        for o in offers[:10]:
            log.info(
                "arb: %s — CSFloat $%.2f, Steam $%.2f (%s) -> скидка %.1f%%. Окна: %s",
                o.market_hash_name, o.csfloat_price, o.steam_price,
                o.steam_price_window or "?", o.discount_pct,
                next((l.steam_price_windows for l in listings
                      if l.listing_id == o.listing_id), None) or "нет данных",
            )
        if not offers:
            return ArbRun()

        # Тот же дедуп, что у вотчлиста: один и тот же лот не присылаем повторно
        # Третий источник: спрашиваем настоящую цену у Steam по кандидатам.
        candidates = len(offers)
        offers, stats = await _verify_against_steam(offers, settings["min_discount"])
        if not offers:
            log.info(
                "arb: chat_id=%s ни один кандидат не подтвердился ценой Steam. "
                "Кандидатов %d, Steam не ответил на %d, после пересчёта ниже порога %d",
                chat_id, candidates, stats["steam_failed"], stats["rechecked_below"],
            )
            return ArbRun(candidates=candidates, **stats)

        # Ключ дедупа — предмет и цена, а НЕ listing_id.
        #
        # По listing_id дедуп почти не работал: у ходового предмета десятки
        # взаимозаменяемых лотов, схлопывание оставляет лучший, и на следующем
        # прогоне лучшим оказывается другой лот — тот же товар по той же цене
        # приходил снова под новым id. С ценой в ключе повторное уведомление
        # приходит только когда предмет реально подешевел, а это как раз то,
        # о чём стоит знать.
        new_offers = []
        for o in offers:
            key = f"arb:{o.market_hash_name}:{o.csfloat_price:.2f}"
            if not await was_offer_sent_recently(chat_id, key):
                new_offers.append(o)
        if not new_offers:
            log.info(
                "arb: chat_id=%s все %d находок уже присылали — молчу (дедуп %d ч)",
                chat_id, len(offers), SENT_OFFER_TTL_SECONDS // 3600,
            )
            return ArbRun(candidates=candidates, duplicates=len(offers), **stats)

        for chunk in _format_arb_chunks(new_offers):
            await bot.send_message(
                chat_id=chat_id, text=chunk, parse_mode="HTML", disable_web_page_preview=True
            )
        for o in new_offers:
            await mark_offer_sent(chat_id, f"arb:{o.market_hash_name}:{o.csfloat_price:.2f}")
        return ArbRun(sent=len(new_offers), candidates=candidates, **stats)
    finally:
        _arb_running.discard(chat_id)
        # Замеры линейки копятся только здесь, поэтому и сохраняются здесь же —
        # на всех путях выхода, включая отказ Steam посреди прогона.
        await price_ruler.save()
        log.info("arb: %s", price_ruler.describe())


async def arb_scan_job(context: ContextTypes.DEFAULT_TYPE):
    chat_id = context.job.data["chat_id"]
    try:
        await _run_arb_scan(context.bot, chat_id)
    except CSFloatRateLimited as e:
        log.warning("arb: chat_id=%s рейт-лимит CSFloat: %s", chat_id, e)
        if e.is_ip_block:
            # Это не квота и не разовый челлендж — CSFloat блокирует IP Render
            # как VPN, время это не лечит. Ретраи бот всё равно продолжит (вдруг
            # IP сменится или блок снимут), но раз в SENT_OFFER_TTL_SECONDS
            # честно предупреждаем в чате, а не молчим про то, что арбитраж не работает.
            notice_key = "arb_ip_block_notice"
            if not await was_offer_sent_recently(chat_id, notice_key):
                await context.bot.send_message(
                    chat_id=chat_id,
                    text=(
                        "⚠️ Арбитраж CSFloat приостановлен: CSFloat блокирует IP-адрес "
                        "сервера (Render) как VPN и просит «отключить VPN или сменить сеть». "
                        "Это не временная квота — ожиданием не лечится. Бот продолжит "
                        f"пробовать раз в {csfloat_client.IP_BLOCK_COOLDOWN_SECONDS // 3600} ч "
                        "на случай, если IP сменится или блокировку снимут, но пока CSFloat "
                        "с этого сервера недоступен."
                    ),
                )
                await mark_offer_sent(chat_id, notice_key)
    except CSFloatError as e:
        log.warning("arb: chat_id=%s ошибка CSFloat: %s", chat_id, e)
        await context.bot.send_message(
            chat_id=chat_id,
            text=f"⚠️ Арбитраж: {scan_errors.scrub(str(e))}",
        )
    except Exception:
        log.exception("arb: непредвиденная ошибка в прогоне chat_id=%s", chat_id)
    finally:
        settings = await get_arb_settings(chat_id)
        if settings["min_discount"] is not None:
            _schedule_arb_job(context.job_queue, chat_id, _arb_interval(settings))


# ---------------------------------------------------------------------------
# Слежение за инвентарём: сообщать, когда свои скины подорожали
#
# Дешевле всего остального в этом боте, и это стоит понимать. Инвентарь целиком
# приходит ОДНИМ запросом, а цены берутся из прайс-листа csgotrader, уже
# разобранного в памяти процесса, — то есть проверка инвентаря на пятьсот
# предметов стоит один сетевой запрос, а не пятьсот. Поэтому здесь нет ни пула
# прокси, ни бюджетов, ни хитрых пауз: их просто нечем тратить.
# ---------------------------------------------------------------------------

INVENTORY_JOB_PREFIX = "inventory_scan_"
# Раз в час. Чаще смысла нет: прайс-лист на стороне csgotrader обновляется
# примерно раз в час, и более частая проверка сравнивала бы одни и те же числа.
INVENTORY_INTERVAL_MINUTES = envcfg.env_float("INVENTORY_INTERVAL_MINUTES", 60)
# Предметы дешевле этого в отчёт не идут: рост на 30% от десяти центов — это
# три цента, и такие строки только прячут настоящие движения.
INVENTORY_MIN_PRICE = envcfg.env_float("INVENTORY_MIN_PRICE", 0.50)
# Какое окно прайс-листа считать текущей ценой. Сутки — самое свежее, что есть.
INVENTORY_PRICE_WINDOW = "last_24h"


def _schedule_inventory_job(job_queue, chat_id: int, delay_minutes: float | None = None) -> None:
    """Следующая проверка инвентаря — одноразовой джобой, как у вотчлиста и арбитража."""
    for job in job_queue.get_jobs_by_name(f"{INVENTORY_JOB_PREFIX}{chat_id}"):
        job.schedule_removal()
    job_queue.run_once(
        inventory_scan_job,
        when=(delay_minutes if delay_minutes is not None else INVENTORY_INTERVAL_MINUTES) * 60,
        data={"chat_id": chat_id},
        name=f"{INVENTORY_JOB_PREFIX}{chat_id}",
    )


def _inventory_price(prices: dict, market_hash_name: str) -> float | None:
    """
    Текущая цена предмета из прайс-листа.

    Берём сначала суточное окно, и только если его нет — недельное. Предметы,
    которые не продавались сутки, иначе выпали бы из слежения совсем, хотя для
    инвентаря они как раз обычное дело.
    """
    entry = prices.get(market_hash_name)
    if entry is None:
        return None
    for window in (INVENTORY_PRICE_WINDOW, "last_7d", "last_30d"):
        value = entry.windows.get(window)
        if value:
            return value
    return None


async def _run_inventory_scan(bot, chat_id: int, *, announce_baseline: bool = False):
    """
    Один прогон: прочитать инвентарь, сравнить с сохранённым снимком цен и
    сообщить о выросших.

    Возвращает (сколько предметов проверено, сколько выросло) либо None, если
    прогон не состоялся (нет привязанного аккаунта).

    Точка отсчёта сдвигается ТОЛЬКО у тех предметов, о росте которых мы
    сообщили. Иначе одно и то же подорожание всплывало бы в каждом прогоне —
    и наоборот, если сдвигать всё подряд, медленный рост по чуть-чуть за раз
    никогда не набрал бы порога.
    """
    steamid = await get_inventory_steamid(chat_id)
    if not steamid:
        return None

    threshold = await get_inventory_growth(chat_id)
    items = await fetch_inventory(steamid)
    if not items:
        return 0, 0

    prices = await get_csgotrader_price_details()
    if not prices:
        raise InventoryError("Прайс-лист не скачался — оценить инвентарь нечем.")

    baseline = await get_inventory_baseline(chat_id)
    new_baseline = dict(baseline)
    grown: list[tuple[str, int, float, float, float]] = []  # имя, шт, было, стало, %
    priced = 0
    first_seen = 0

    for item in items:
        price = _inventory_price(prices, item.market_hash_name)
        if price is None or price < INVENTORY_MIN_PRICE:
            continue
        priced += 1

        was = baseline.get(item.market_hash_name)
        if was is None:
            # Первая встреча — просто запоминаем, сравнивать пока не с чем.
            new_baseline[item.market_hash_name] = price
            first_seen += 1
            continue

        if threshold is None or was <= 0:
            continue
        growth_pct = (price - was) / was * 100
        if growth_pct >= threshold:
            grown.append((item.market_hash_name, item.count, was, price, growth_pct))
            new_baseline[item.market_hash_name] = price  # отсчёт от новой цены

    # Предметы, которых в инвентаре больше нет, из снимка убираем: держать их
    # вечно значит копить мусор и однажды отчитаться о росте того, что продано.
    present = {i.market_hash_name for i in items}
    new_baseline = {k: v for k, v in new_baseline.items() if k in present}

    if new_baseline != baseline:
        await save_inventory_baseline(chat_id, new_baseline)

    if grown:
        grown.sort(key=lambda row: row[4], reverse=True)
        total_gain = sum((now - was) * count for _, count, was, now, _ in grown)
        lines = [
            f"📈 Подорожало в инвентаре — {len(grown)} поз.\n"
            f"<i>Цены из прайс-листа csgotrader (обновляется примерно раз в час), "
            f"это средняя цена по предмету, а не текущий нижний лот. "
            f"Суммарно прибавка ≈ ${total_gain:.2f}.</i>"
        ]
        for name, count, was, now, pct in grown[:20]:
            amount = f" ×{count}" if count > 1 else ""
            lines.append(
                f"<code>{html_module.escape(name)}</code>{amount}\n"
                f"  ${was:.2f} → ${now:.2f} (+{pct:.1f}%)\n"
                f'  <a href="{_steam_market_url(name)}">Открыть в Steam</a>'
            )
        for chunk in _chunk_lines(lines, sep="\n\n"):
            await bot.send_message(chat_id=chat_id, text=chunk, parse_mode="HTML", disable_web_page_preview=True)
    elif announce_baseline and first_seen:
        await bot.send_message(
            chat_id=chat_id,
            text=(
                f"Запомнил цены по {first_seen} предмет(ам) — это точка отсчёта. "
                f"Дальше буду сообщать, когда что-то из них подорожает."
            ),
        )

    log.info(
        "inventory: chat_id=%s проверено %d, впервые записано %d, выросло %d (порог %s)",
        chat_id, priced, first_seen, len(grown),
        f"{threshold:g}%" if threshold is not None else "не задан",
    )
    return priced, len(grown)


def _steam_market_url(market_hash_name: str) -> str:
    return f"https://steamcommunity.com/market/listings/730/{quote(market_hash_name, safe='')}"


async def inventory_scan_job(context: ContextTypes.DEFAULT_TYPE):
    chat_id = context.job.data["chat_id"]
    try:
        await _run_inventory_scan(context.bot, chat_id)
    except SteamRateLimited as e:
        log.warning("inventory: chat_id=%s рейт-лимит: %s", chat_id, e)
    except InventoryError as e:
        log.warning("inventory: chat_id=%s не прочитать инвентарь: %s", chat_id, e)
        # Молча гасить нельзя: закрытый инвентарь означает, что слежение не
        # работает вообще, и пользователь должен об этом узнать. Но и в каждый
        # прогон повторять не будем — раз в SENT_OFFER_TTL_SECONDS.
        notice_key = "inventory_error_notice"
        if not await was_offer_sent_recently(chat_id, notice_key):
            await context.bot.send_message(chat_id=chat_id, text=f"⚠️ Слежение за инвентарём: {e}")
            await mark_offer_sent(chat_id, notice_key)
    except Exception:
        log.exception("inventory: непредвиденная ошибка в прогоне chat_id=%s", chat_id)
    finally:
        if await get_inventory_growth(chat_id) is not None:
            _schedule_inventory_job(context.job_queue, chat_id)


_INV_WATCH_WORDS = ("следить", "рост", "watch", "invwatch")


async def inv(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """
    /inv                  — показать привязанный аккаунт и оценку инвентаря
    /inv <ссылка|steamid> — привязать аккаунт
    /inv следить <%>      — сообщать, когда скин подорожал на N% (бывш. /invwatch)
    /inv следить off      — выключить слежение
    /inv off              — отвязать аккаунт и забыть снимок цен

    «следить» проверяется ДО разбора аргумента как ссылки на профиль: иначе
    слово уехало бы в resolve_steamid и вернулось ошибкой «не нашёл такой
    профиль», что к делу отношения не имеет.
    """
    chat_id = update.effective_chat.id

    if context.args and context.args[0].lower() in _INV_WATCH_WORDS:
        return await invwatch(update, _SubCtx(context, list(context.args[1:])))

    if context.args and context.args[0].lower() in ("off", "выкл"):
        await set_inventory_steamid(chat_id, None)
        await set_inventory_growth(chat_id, None)
        await save_inventory_baseline(chat_id, {})
        for job in context.application.job_queue.get_jobs_by_name(f"{INVENTORY_JOB_PREFIX}{chat_id}"):
            job.schedule_removal()
        await update.message.reply_text("Аккаунт отвязан, точка отсчёта забыта.")
        return

    if context.args:
        try:
            steamid = await resolve_steamid(" ".join(context.args))
        except (InventoryError, SteamRateLimited) as e:
            await update.message.reply_text(f"⚠️ {e}")
            return
        await set_inventory_steamid(chat_id, steamid)
        # Снимок от прошлого аккаунта к новому не относится.
        await save_inventory_baseline(chat_id, {})
        await update.message.reply_text(f"✅ Аккаунт привязан: {steamid}\nСчитаю инвентарь…")
    else:
        steamid = await get_inventory_steamid(chat_id)
        if not steamid:
            await update.message.reply_text(
                "Аккаунт не привязан.\n\n"
                "<code>/inv https://steamcommunity.com/id/твой_ник</code>\n"
                "или <code>/inv 7656119...</code>\n\n"
                "Инвентарь должен быть открыт: Steam → Профиль → Редактировать "
                "профиль → Настройки приватности → «Инвентарь» = Открытый.",
                parse_mode="HTML",
            )
            return

    try:
        items = await fetch_inventory(steamid)
    except (InventoryError, SteamRateLimited) as e:
        await update.message.reply_text(f"⚠️ {e}")
        return

    if not items:
        await update.message.reply_text("В инвентаре нет продаваемых предметов CS2.")
        return

    prices = await get_csgotrader_price_details()
    total = 0.0
    unpriced = 0
    valued: list[tuple[str, int, float]] = []
    for item in items:
        price = _inventory_price(prices, item.market_hash_name)
        if price is None:
            unpriced += 1
            continue
        total += price * item.count
        valued.append((item.market_hash_name, item.count, price))

    valued.sort(key=lambda row: row[2] * row[1], reverse=True)
    units = sum(i.count for i in items)
    lines = [
        f"🎒 Инвентарь: {units} предмет(ов), {len(items)} уникальных\n"
        f"Оценка: <b>${total:.2f}</b>"
        + (f"\n<i>Без цены в прайс-листе: {unpriced}</i>" if unpriced else "")
    ]
    for name, count, price in valued[:10]:
        amount = f" ×{count}" if count > 1 else ""
        lines.append(f"<code>{html_module.escape(name)}</code>{amount} — ${price * count:.2f}")
    if len(valued) > 10:
        lines.append(f"<i>…и ещё {len(valued) - 10} поз.</i>")

    growth = await get_inventory_growth(chat_id)
    lines.append(
        f"\nСлежение за ростом: {f'включено, порог {growth:g}%' if growth is not None else 'выключено'}\n"
        "Включить: /inv следить 15"
    )
    for chunk in _chunk_lines(lines, sep="\n"):
        await update.message.reply_text(chunk, parse_mode="HTML", disable_web_page_preview=True)


async def invwatch(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """
    /invwatch <%>  — сообщать, когда предмет из инвентаря подорожал на N%
    /invwatch off  — выключить
    """
    chat_id = update.effective_chat.id
    steamid = await get_inventory_steamid(chat_id)

    if not context.args:
        growth = await get_inventory_growth(chat_id)
        baseline = await get_inventory_baseline(chat_id)
        if growth is None:
            await update.message.reply_text(
                "📈 Слежение за ростом инвентаря выключено.\n\n"
                "Включить: <code>/inv следить 15</code> — сообщу, когда предмет "
                "подорожает на 15% от цены, записанной при первом замере.\n\n"
                + ("" if steamid else "Сначала привяжи аккаунт: /inv <ссылка на профиль>"),
                parse_mode="HTML",
            )
        else:
            await update.message.reply_text(
                f"📈 Слежу за ростом: порог {growth:g}%\n"
                f"Точка отсчёта записана по {len(baseline)} предмет(ам).\n"
                f"Проверка раз в {INVENTORY_INTERVAL_MINUTES:g} мин.\n\n"
                "Поменять порог: /inv следить 25\nВыключить: /inv следить off"
            )
        return

    if context.args[0].lower() in ("off", "выкл"):
        await set_inventory_growth(chat_id, None)
        for job in context.application.job_queue.get_jobs_by_name(f"{INVENTORY_JOB_PREFIX}{chat_id}"):
            job.schedule_removal()
        await update.message.reply_text("📈 Слежение за ростом инвентаря выключено.")
        return

    if not steamid:
        await update.message.reply_text(
            "Сначала привяжи аккаунт: <code>/inv https://steamcommunity.com/id/твой_ник</code>",
            parse_mode="HTML",
        )
        return

    try:
        pct = float(context.args[0].replace("%", "").replace(",", "."))
    except ValueError:
        await update.message.reply_text("Нужно число процентов. Пример: /inv следить 15")
        return
    if pct <= 0:
        await update.message.reply_text("Процент должен быть больше нуля.")
        return

    await set_inventory_growth(chat_id, pct)
    await update.message.reply_text(
        f"📈 Слежу за инвентарём: сообщу, когда предмет подорожает на {pct:g}% "
        f"от записанной цены.\nПроверка раз в {INVENTORY_INTERVAL_MINUTES:g} мин, "
        f"первый замер — сейчас."
    )

    try:
        await _run_inventory_scan(context.bot, chat_id, announce_baseline=True)
    except (InventoryError, SteamRateLimited) as e:
        await update.message.reply_text(f"⚠️ {e}")
        return
    _schedule_inventory_job(context.application.job_queue, chat_id)


async def watchpause(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """
    /watchpause — остановить автоскан по расписанию (оба списка — обычный
    вотчлист и охота за флоатом — сохраняются и не трогаются, они делят одну
    и ту же джобу).
    """
    chat_id = update.effective_chat.id
    await set_watch_paused(chat_id, True)
    for job in context.application.job_queue.get_jobs_by_name(f"{WATCHLIST_JOB_PREFIX}{chat_id}"):
        job.schedule_removal()
    sticker_items = await get_watchlist(chat_id)
    float_items = await get_float_watchlist(chat_id)
    await update.message.reply_text(
        f"⏸ Автоскан остановлен: вотчлист ({len(sticker_items)} шт.) и охота за флоатом "
        f"({len(float_items)} шт.) сохранены — их можно смотреть /watch, /float и чистить "
        f"/watch -N, /float -N.\n"
        f"Возобновить оба сразу: /watch старт. Разовый скан вручную по-прежнему работает: /scanall."
    )


async def watchresume(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """
    /watchresume — снова включить автоскан по расписанию. Одна джоба на чат
    прогоняет ОБА списка (обычный вотчлист и охоту за флоатом) за один
    проход — включаются и выключаются вместе, отдельной команды под флоат нет.
    """
    chat_id = update.effective_chat.id
    await set_watch_paused(chat_id, False)
    interval = await _get_watch_interval(chat_id)
    _schedule_watchlist_job(context.application.job_queue, chat_id, interval)
    sticker_items, st_skipped_a = _drop_stattrak(await get_watchlist(chat_id))
    float_items, st_skipped_b = _drop_stattrak(await get_float_watchlist(chat_id))
    text = (
        f"▶️ Автоскан возобновлён: вотчлист ({len(sticker_items)} шт.) + охота за флоатом "
        f"({len(float_items)} шт.), пауза {interval:g} мин между прогонами."
    )
    if st_skipped_a or st_skipped_b:
        # Говорим прямо, что предметы не потерялись, а исключены фильтром —
        # иначе уменьшившийся счётчик выглядит как пропажа из списка.
        text += (
            f"\n\nStatTrak исключён из сканов: пропускаю {st_skipped_a + st_skipped_b} шт. "
            "Из списков они не удалены."
        )
    cooldown = blocking_cooldown()
    if cooldown > 0:
        text += (
            f"\n\n⚠️ Но Steam сейчас на кулдауне после 429, и свободных прокси нет — "
            f"первые {cooldown / 60:.0f} мин прогоны будут пропускаться.\n"
            f"Состояние пула: {STEAM_POOL.describe()}\n{COOLDOWN_HINT}"
        )
    elif steam_cooldown_remaining() > 0:
        # Кулдаун есть, но он не мешает: прямой адрес переждёт, а запросы
        # пойдут с прокси. Сказать об этом стоит — иначе строчка «кулдаун» в
        # /status выглядит как поломка, хотя всё работает.
        text += (
            f"\n\nПрямой адрес на кулдауне после 429, но это не мешает: "
            f"прогоны пойдут через прокси ({STEAM_POOL.describe()})."
        )
    await update.message.reply_text(text)


_ARB_RESET_WORDS = ("сброс", "сбросить", "reset", "arbreset", "кулдаун")


async def setarb(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """
    /setarb                  — показать настройки арбитража
    /setarb <мин%>           — включить: слать лоты CSFloat дешевле Steam на мин%
    /setarb <мин%> <минут>   — то же плюс пауза между автоматическими прогонами
    /setarb сброс            — снять кулдаун CSFloat (бывшая /arbreset)
    /setarb off              — выключить

    Интервал живёт ЗДЕСЬ, а не отдельной командой, потому что он не
    самостоятельная настройка: он осмысленен только вместе с процентом и
    упирается в ту же квоту CSFloat. Разнесённые по разным командам, процент и
    частота выглядели независимыми — а на деле частота решает, доживёт ли
    прогон до конца часа (см. _arb_budget_problem).
    """
    chat_id = update.effective_chat.id
    args = context.args
    settings = await get_arb_settings(chat_id)
    interval = _arb_interval(settings)

    if not args:
        if settings["min_discount"] is None:
            await update.message.reply_text(
                "💱 Арбитраж CSFloat ↔ Steam выключен.\n\n"
                "Включить: /setarb <мин%> [минут между прогонами]\n"
                "Пример: /setarb 20 — слать лоты, которые на CSFloat дешевле цены "
                "Steam минимум на 20%.\n"
                "Пример: /setarb 30 9 — то же с порогом 30% и проверкой каждые 9 мин.\n"
                f"Сейчас интервал {interval:g} мин, до {ARB_TARGET_LISTINGS} лотов за прогон.\n\n"
                "Дополнительно:\n"
                "/setarbprice <мин$> <макс$> — ограничить диапазон цены\n"
                "/setarbvolume <шт> — только ликвидное (продаж на Steam за сутки)\n"
                "/setarbstickers <макс%> — ещё и лоты, где наклейки почти даром\n"
                "/setarb сброс — снять кулдаун CSFloat\n"
                "/arbnow — проверить прямо сейчас"
            )
        else:
            lines = [f"💱 Арбитраж включён: дешевле Steam минимум на {settings['min_discount']:g}%"]
            if settings["min_price"] is not None or settings["max_price"] is not None:
                lo = f"${settings['min_price']:.2f}" if settings["min_price"] is not None else "без границы"
                hi = f"${settings['max_price']:.2f}" if settings["max_price"] is not None else "без границы"
                lines.append(f"Цена лота: от {lo} до {hi}")
            if settings["min_volume"] is not None:
                lines.append(f"Ликвидность: от {settings['min_volume']} продаж на Steam")
            if settings["sticker_markup"] is not None:
                lines.append(f"Плюс лоты с наценкой за наклейки ≤{settings['sticker_markup']:g}%")
            lines.append(f"Проверка каждые {interval:g} мин.")
            problem = _arb_budget_problem(interval)
            if problem:
                lines.append("")
                lines.append(problem)
            lines.append("")
            lines.append("Поменять: /setarb <мин%> [минут]. Выключить: /setarb off")
            await update.message.reply_text("\n".join(lines))
        return

    head = args[0].lower()

    if head in _ARB_RESET_WORDS:
        await _arb_reset(update)
        return

    if head == "off":
        await set_arb_setting(chat_id, "min_discount", None)
        for job in context.application.job_queue.get_jobs_by_name(f"{ARB_JOB_PREFIX}{chat_id}"):
            job.schedule_removal()
        await update.message.reply_text("💱 Арбитраж выключен.")
        return

    if not csfloat_client.csfloat_enabled():
        await update.message.reply_text(
            "⚠️ Не задан CSFLOAT_API_KEY — без него CSFloat не отвечает.\n"
            "Ключ берётся в профиле csfloat.com на вкладке developer и прописывается "
            "переменной окружения CSFLOAT_API_KEY на Render."
        )
        return

    try:
        pct = float(args[0].replace("%", "").replace(",", "."))
    except ValueError:
        await update.message.reply_text(
            f"{args[0]!r} — не число. Формат: /setarb <мин%> [минут между прогонами], "
            "например /setarb 30 9"
        )
        return
    if pct <= 0:
        await update.message.reply_text("Процент должен быть больше нуля.")
        return

    if len(args) >= 2:
        try:
            minutes = float(args[1].replace(",", "."))
        except ValueError:
            await update.message.reply_text(
                f"{args[1]!r} — не число минут. Формат: /setarb 30 9"
            )
            return
        if minutes <= 0:
            await update.message.reply_text("Интервал должен быть больше нуля.")
            return
        await set_arb_setting(chat_id, "interval", minutes)
        interval = minutes

    await set_arb_setting(chat_id, "min_discount", pct)
    _schedule_arb_job(context.application.job_queue, chat_id, delay_minutes=0.2)

    lines = [
        f"💱 Арбитраж включён: ищу лоты CSFloat дешевле цены Steam минимум на {pct:g}%.",
        f"Проверка каждые {interval:g} мин, первый прогон — прямо сейчас.",
    ]
    problem = _arb_budget_problem(interval)
    if problem:
        # Не запрещаем: интервал пользователь выбрал сам и вправе его оставить.
        # Но молчать нельзя — последствия видны только через полчаса тишины.
        lines.append("")
        lines.append(problem)
    lines.append("")
    lines.append(
        f"⚠️ Учти: выручка от продажи в Steam попадает на кошелёк Steam и не выводится. "
        f"В сообщениях показываю «чистыми» с учётом комиссии "
        f"~{(1 - STEAM_FEE_MULTIPLIER) * 100:.0f}%, чтобы процент не обманывал."
    )
    await update.message.reply_text("\n".join(lines))


async def setarbprice(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """/setarbprice <мин$> <макс$> — диапазон цены лота для арбитража; off — снять."""
    chat_id = update.effective_chat.id
    args = context.args

    if not args:
        s = await get_arb_settings(chat_id)
        lo = f"${s['min_price']:.2f}" if s["min_price"] is not None else "без границы"
        hi = f"${s['max_price']:.2f}" if s["max_price"] is not None else "без границы"
        await update.message.reply_text(
            f"Диапазон цены для арбитража: от {lo} до {hi}.\n"
            "Задать: /setarbprice <мин$> <макс$>, снять: /setarbprice off"
        )
        return

    if args[0].lower() == "off":
        await set_arb_setting(chat_id, "min_price", None)
        await set_arb_setting(chat_id, "max_price", None)
        await update.message.reply_text("Ограничение по цене снято.")
        return

    if len(args) < 2:
        await update.message.reply_text("Нужны оба значения: /setarbprice <мин$> <макс$>")
        return
    try:
        lo, hi = float(args[0]), float(args[1])
    except ValueError:
        await update.message.reply_text("Оба значения должны быть числами. Пример: /setarbprice 5 500")
        return
    if lo > hi:
        await update.message.reply_text("Минимум не может быть больше максимума.")
        return

    await set_arb_setting(chat_id, "min_price", lo)
    await set_arb_setting(chat_id, "max_price", hi)
    await update.message.reply_text(f"Арбитраж: смотрю лоты от ${lo:.2f} до ${hi:.2f}.")


async def setarbvolume(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """/setarbvolume <шт> — минимум продаж на Steam (отсекает неликвид); off — снять."""
    chat_id = update.effective_chat.id
    args = context.args

    if not args:
        s = await get_arb_settings(chat_id)
        cur = f"{s['min_volume']} продаж" if s["min_volume"] is not None else "не задан"
        await update.message.reply_text(
            f"Фильтр ликвидности: {cur}.\n\n"
            "Смысл: скидка на предмете, который на Steam почти не продаётся, обычно бумажная — "
            "выйти из него не получится.\n"
            "Задать: /setarbvolume <шт>, напр. /setarbvolume 5. Снять: /setarbvolume off"
        )
        return

    if args[0].lower() == "off":
        await set_arb_setting(chat_id, "min_volume", None)
        await update.message.reply_text("Фильтр ликвидности снят.")
        return

    try:
        vol = int(float(args[0]))
    except ValueError:
        await update.message.reply_text("Нужно целое число. Пример: /setarbvolume 5")
        return
    if vol < 0:
        await update.message.reply_text("Число не может быть отрицательным.")
        return

    await set_arb_setting(chat_id, "min_volume", vol)
    await update.message.reply_text(f"Арбитраж: только предметы с {vol}+ продаж на Steam.")


async def setarbstickers(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """/setarbstickers <макс%> — ловить лоты, где наклейки достаются почти даром; off — снять."""
    chat_id = update.effective_chat.id
    args = context.args

    if not args:
        s = await get_arb_settings(chat_id)
        cur = f"≤{s['sticker_markup']:g}%" if s["sticker_markup"] is not None else "не задан"
        await update.message.reply_text(
            f"Наценка за наклейки в арбитраже: {cur}.\n\n"
            "Это та же логика, что у обычного вотчлиста, но применённая к лотам CSFloat: "
            "сколько сверх голой цены Steam просят за набор наклеек относительно их реальной "
            "стоимости. 0% — наклейки достались даром.\n"
            "Ловит случаи, когда сам скин не дешевле рынка, а наклейки фактически бесплатны.\n"
            "Задать: /setarbstickers <макс%>, напр. /setarbstickers 10. Снять: /setarbstickers off"
        )
        return

    if args[0].lower() == "off":
        await set_arb_setting(chat_id, "sticker_markup", None)
        await update.message.reply_text("Отбор по наклейкам в арбитраже выключен.")
        return

    try:
        pct = float(args[0])
    except ValueError:
        await update.message.reply_text("Нужно число процентов. Пример: /setarbstickers 10")
        return

    await set_arb_setting(chat_id, "sticker_markup", pct)
    await update.message.reply_text(
        f"Арбитраж: теперь показываю ещё и лоты, где наценка за наклейки ≤{pct:g}%."
    )


async def floatcheck(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """
    /floatcheck <предмет> [флоат] — платит ли рынок за низкий флоат ИМЕННО тут.

    Зачем команда. Общего ответа на «сколько стоит хороший флоат» не
    существует: на одном скине за 0.005 доплачивают кратно, на другом — ноль.
    Разбираться надо по конкретному предмету, и вот наглядный случай с прода
    2026-08-27: AWP | Black Nile (FN) с флоатом 0.00585 стоил на Steam $36.60
    при цене обычного экземпляра $36.30 — наценка 0.8%, то есть шум.

    Причина, по которой это вообще возможно: Steam флоат НЕ ПОКАЗЫВАЕТ — ни в
    поиске, ни в фильтрах. Покупателю пришлось бы открывать инспект-ссылку
    каждого лота вручную, поэтому низкий флоат там лежит по цене обычного. А
    CSFloat вырос из FloatDB, у него флоат — первоклассный признак с
    сортировкой и рангом. Разница между этими двумя площадками и есть весь
    смысл охоты за флоатом; команда отвечает, есть ли она на данном предмете.

    Как считается: два запроса к CSFloat — самые низкофлоатные лоты и самые
    высокофлоатные, в пределах ОДНОГО market_hash_name (а он включает износ,
    так что категория зафиксирована и сравниваются сопоставимые вещи).
    Сравниваем медианные цены двух групп.
    """
    if not context.args:
        await update.message.reply_text(
            "Проверить, платят ли за низкий флоат на конкретном скине.\n\n"
            "<code>/float чек AWP | Black Nile (Factory New)</code>\n"
            "<code>/float чек AWP | Black Nile (Factory New) 0.00585</code>\n\n"
            "Во втором виде скажу ещё и про твой флоат: насколько он низкий "
            "для этого предмета и попадает ли в ценимую зону.",
            parse_mode="HTML",
        )
        return
    if not csfloat_client.csfloat_enabled():
        await update.message.reply_text("Не задан CSFLOAT_API_KEY — спрашивать цены не у кого.")
        return

    # Последний аргумент может быть флоатом пользователя. Отделяем его от
    # названия так же, как это делает _split_args для мин$/макс% в /scan.
    args = list(context.args)
    my_float: float | None = None
    if len(args) > 1:
        try:
            candidate = float(args[-1].replace(",", "."))
        except ValueError:
            candidate = None
        if candidate is not None and 0 <= candidate <= 1:
            my_float = candidate
            args = args[:-1]

    raw = " ".join(args)
    market_hash_name = await _resolve_market_hash_name(
        update, raw, "floatcheck", DEFAULT_MIN_VALUE, DEFAULT_MAX_MARKUP
    )
    if market_hash_name is None:
        # Ждём выбора номера. Флоат пользователя надо пронести через это
        # ожидание, иначе после выбора он потеряется.
        pending = _pending_search.get(update.effective_chat.id)
        if pending is not None:
            pending["float"] = my_float
        return

    await _proceed_floatcheck(update, market_hash_name, my_float)


async def _proceed_floatcheck(update: Update, market_hash_name: str, my_float: float | None):
    """Собственно разбор предмета — отдельно, чтобы вызываться и после выбора номера."""
    await update.message.reply_text(f"Смотрю лоты «{market_hash_name}» на CSFloat…")
    proxy = csfloat_client.CSFLOAT_POOL.next() if csfloat_client.CSFLOAT_POOL.enabled() else None
    try:
        async with aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(total=60), headers=csfloat_client._API_HEADERS,
        ) as session:
            # Два конца выборки: самые низкофлоатные лоты и самые высокофлоатные.
            # Оба в пределах одного market_hash_name, а он включает износ — то
            # есть категория зафиксирована и сравниваются сопоставимые вещи.
            low, _ = await csfloat_client.fetch_listings_page(
                session, sort_by="lowest_float",
                market_hash_name=market_hash_name, proxy=proxy,
            )
            high, _ = await csfloat_client.fetch_listings_page(
                session, sort_by="highest_float",
                market_hash_name=market_hash_name, proxy=proxy,
            )
    except CSFloatRateLimited as e:
        await update.message.reply_text(f"⏸ {e}")
        return
    except CSFloatError as e:
        await update.message.reply_text(f"⚠️ {e}")
        return

    priced = [l for l in low + high if l.float_value is not None and l.price > 0]
    if not priced:
        await update.message.reply_text(
            f"На CSFloat сейчас нет лотов «{market_hash_name}» с известным флоатом — "
            "сравнивать нечего."
        )
        return

    # Дубликаты: если лотов у предмета меньше сотни, обе выборки пересекаются.
    by_id = {l.listing_id: l for l in priced}
    lots = sorted(by_id.values(), key=lambda l: l.float_value)

    lines = [
        f"🔍 <b>{html_module.escape(market_hash_name)}</b>",
        f"Лотов на CSFloat в выборке: {len(lots)} "
        f"(флоат {lots[0].float_value:.5f} … {lots[-1].float_value:.5f})",
    ]

    if len(lots) < 4:
        # Двух-трёх лотов не хватает даже на грубое сравнение: одна случайная
        # цена сделает «наценку» любой. Честнее сказать, что вывода нет.
        lines.append(
            "\n⚠️ Лотов слишком мало для вывода — на такой выборке «наценка» "
            "будет случайной. Смотри руками."
        )
    else:
        half = len(lots) // 2
        low_group, high_group = lots[:half], lots[half:]
        low_med = statistics.median(l.price for l in low_group)
        high_med = statistics.median(l.price for l in high_group)
        premium = (low_med - high_med) / high_med * 100 if high_med > 0 else 0.0

        lines.append(
            f"\n<b>Нижняя половина по флоату</b> ({low_group[0].float_value:.5f}"
            f"–{low_group[-1].float_value:.5f})\n"
            f"  медиана цены ${low_med:.2f}"
        )
        lines.append(
            f"<b>Верхняя половина</b> ({high_group[0].float_value:.5f}"
            f"–{high_group[-1].float_value:.5f})\n"
            f"  медиана цены ${high_med:.2f}"
        )

        if premium >= FLOATCHECK_MEANINGFUL_PREMIUM_PCT:
            lines.append(
                f"\n✅ <b>За низкий флоат доплачивают: +{premium:.0f}%</b>\n"
                f"<i>Значит охота за флоатом на этом предмете имеет смысл.</i>"
            )
        elif premium <= -FLOATCHECK_MEANINGFUL_PREMIUM_PCT:
            lines.append(
                f"\n↕️ Низкофлоатные тут <b>дешевле</b> на {abs(premium):.0f}% — "
                "скорее всего цену определяет что-то другое (паттерн, наклейки), "
                "а не флоат."
            )
        else:
            lines.append(
                f"\n❌ <b>Наценки за флоат нет</b> (разница {premium:+.0f}%).\n"
                "<i>Покупать этот экземпляр ради флоата смысла нет: продать "
                "дороже обычного не выйдет.</i>"
            )

    if my_float is not None:
        lower = sum(1 for l in lots if l.float_value < my_float)
        cheapest = min(lots, key=lambda l: l.price)
        lines.append(
            f"\n<b>Твой флоат {my_float:.5f}</b>\n"
            f"  ниже него в выборке: {lower} из {len(lots)} лотов\n"
            f"  самый дешёвый лот на CSFloat: ${cheapest.price:.2f} "
            f"(флоат {cheapest.float_value:.5f})"
        )

    lines.append(
        "\n<i>Steam флоат не показывает вовсе — там низкий флоат лежит по цене "
        "обычного. CSFloat его ищет и ранжирует. В этом зазоре и есть смысл "
        "охоты; цифры выше говорят, есть ли он на этом предмете.</i>"
    )

    for chunk in _chunk_lines(lines):
        await update.message.reply_text(chunk, parse_mode="HTML", disable_web_page_preview=True)


def _arb_empty_reason(run: ArbRun) -> str:
    """
    Почему прогон ничего не прислал — своими словами, а не дежурной фразой.

    Разбирался по случаю 2026-09-13: пять прогонов подряд отвечали «Готово,
    ничего подходящего не нашлось», а в логе за это же время — по 159
    кандидатов с лучшей скидкой под 70% и СОРОК неудачных попыток спросить
    цену у Steam, ноль успешных. Оба маршрута были закрыты (прямой адрес в
    кулдауне после 429, шлюз прокси отдавал 403), проверить было нечем, и
    находки выбрасывались как неподтверждённые. Снаружи это ничем не
    отличалось от спокойного рынка — и потому чинилось не то.

    Порядок веток важен: сначала называем то, что сломано, и только потом то,
    что просто не нашлось.
    """
    if not run.candidates:
        return "Готово, ничего подходящего не нашлось."

    if run.steam_failed:
        return (
            f"Кандидатов {run.candidates}, но проверить их не удалось: "
            f"Steam не ответил ни на один из {run.steam_failed} запросов.\n\n"
            "Непроверенное не шлю намеренно — оценка по прайс-листу расходится "
            "с настоящей ценой Steam до двух раз, и «скидка 60%» после проверки "
            "нередко оказывается четырьмя процентами.\n"
            "Что со Steam: /status"
        )

    if run.duplicates:
        return (
            f"Подтвердилось {run.duplicates}, но все эти лоты уже присылал раньше "
            f"(дедуп держит {SENT_OFFER_TTL_SECONDS // 3600} ч)."
        )

    if run.rechecked_below:
        return (
            f"Кандидатов {run.candidates}, но живая цена Steam не подтвердила "
            f"скидку у {run.rechecked_below} из них — она была в оценке, а не в "
            "реальности. Это нормальная работа проверки, а не сбой."
        )

    if run.unchecked:
        return (
            f"Кандидатов {run.candidates}, но живых запросов к Steam хватило не на "
            f"всех: {run.unchecked} остались непроверенными. Кэш накапливается, "
            "следующие прогоны их доберут."
        )

    return "Готово, ничего подходящего не нашлось."


async def arbnow(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """/arbnow — проверить арбитраж прямо сейчас, не дожидаясь расписания."""
    chat_id = update.effective_chat.id
    settings = await get_arb_settings(chat_id)
    if settings["min_discount"] is None:
        await update.message.reply_text("Арбитраж выключен. Включить: /setarb <мин%>, напр. /setarb 20")
        return
    if chat_id in _arb_running:
        await update.message.reply_text("Проверка уже идёт, дождись окончания.")
        return

    cooldown = csfloat_client.cooldown_remaining()
    if cooldown > 0:
        await update.message.reply_text(
            f"CSFloat на кулдауне после 429 — ещё {cooldown / 60:.0f} мин.\n"
            "Сбросить и попробовать сразу: /setarb сброс"
        )
        return

    await update.message.reply_text("Смотрю рынок CSFloat…")
    try:
        run = await _run_arb_scan(context.bot, chat_id)
    except CSFloatRateLimited as e:
        # Текст уже объясняет причину (бан адреса или квота) — см. csfloat_client._limited_text.
        await update.message.reply_text(f"⏸ {e}")
        return
    except CSFloatError as e:
        await update.message.reply_text(f"⚠️ {e}")
        return

    if run is None:
        # Досюда доходим только гонкой: выключено/кулдаун/уже идёт проверяется
        # выше. Молчать всё равно нельзя — команду дали, ответ должен быть.
        await update.message.reply_text("Прогон не запустился: он уже идёт или Steam на кулдауне.")
    elif not run.sent:
        await update.message.reply_text(_arb_empty_reason(run))


async def setinterval(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """
    /setinterval <минут> — пауза между прогонами автоскана.

    Это главный рычаг против 429, и он важнее паузы между отдельными запросами.
    Steam смотрит не на промежуток между двумя запросами, а на сколько их
    приходит суммарно. При 110 предметах прогон занимает около 7 минут, и с
    паузой в 2 минуты цикл выходит 9 — то есть больше семисот запросов в час с
    одного адреса. Столько Steam не прощает.

    Показывает расчётную нагрузку прямо в ответе: иначе цифра в минутах ничего
    не говорит, а последствия видны только через полчаса бана.
    """
    chat_id = update.effective_chat.id
    sticker_items, _ = _drop_stattrak(await get_watchlist(chat_id))
    float_items, _ = _drop_stattrak(await get_float_watchlist(chat_id))
    items = len(set(sticker_items) | set(float_items)) or 1
    scan_minutes = items * MIN_REQUEST_INTERVAL / 60

    def load_line(gap: float) -> str:
        cycle = scan_minutes + gap
        return f"{items * 60 / cycle:.0f} запросов в час (цикл {cycle:.0f} мин)"

    current = await _get_watch_interval(chat_id)

    if not context.args:
        await update.message.reply_text(
            "<b>Пауза между прогонами автоскана</b>\n"
            f"сейчас: {current:g} мин → {load_line(current)}\n\n"
            f"Предметов в сканах: {items}, один прогон ≈ {scan_minutes:.0f} мин.\n\n"
            "<code>/setinterval 25</code> — поменять\n\n"
            "<i>Ориентир: держать нагрузку в пределах 200-250 запросов в час "
            "с одного адреса. Больше — и Steam начинает отвечать 429, а это "
            "бан адреса на 30 минут и дольше.</i>",
            parse_mode="HTML",
        )
        return

    try:
        minutes = float(context.args[0].replace(",", "."))
    except ValueError:
        await update.message.reply_text(f"{context.args[0]!r} — не число. Пример: /setinterval 25")
        return
    if minutes < 0:
        await update.message.reply_text("Пауза не может быть отрицательной.")
        return

    await set_watch_gap(chat_id, minutes)

    text = f"✅ Пауза между прогонами: {minutes:g} мин\nНагрузка: {load_line(minutes)}"
    rate = items * 60 / (scan_minutes + minutes)
    if rate > 250:
        text += (
            f"\n\n⚠️ Это много для одного адреса — Steam при такой нагрузке "
            f"отвечает 429, а это бан на 30 минут и дольше. "
            f"Спокойное значение: /setinterval {max(1, round(items * 60 / 200 - scan_minutes))}"
        )
    # Джобу пересоздаём сразу, иначе новая пауза вступит в силу только после
    # следующего прогона — то есть через старый, слишком короткий интервал.
    if not await get_watch_paused(chat_id):
        _schedule_watchlist_job(context.application.job_queue, chat_id, minutes)
        text += "\n\nРасписание обновлено."
    await update.message.reply_text(text)


async def setratio(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """
    /setratio <во сколько раз> — наклейки должны стоить дороже голого скина.

    2 означает «набор наклеек вдвое дороже самого скина», 1.3 — «на 30%
    дороже». off — фильтр выключить.

    Отвечает на другой вопрос, чем /setdefaults с его наценкой. Наценка — это
    «сколько сверху просят за наклейки», и на дешёвом скине она бывает
    отличной, хотя набор стоит копейки и возиться не с чем. Здесь же порог
    весомости: лот интересен именно как набор, а не как скин.
    """
    chat_id = update.effective_chat.id
    current = await get_sticker_ratio(chat_id)

    if not context.args:
        now = (
            f"сейчас: наклейки должны быть дороже скина в {current:g} раз"
            if current is not None
            else "сейчас: фильтр выключен"
        )
        await update.message.reply_text(
            "<b>Вес наклеек относительно скина</b>\n"
            f"{now}\n\n"
            "<code>/setratio 2</code> — набор вдвое дороже самого скина\n"
            "<code>/setratio 1.3</code> — на 30% дороже\n"
            "<code>/setratio off</code> — выключить\n\n"
            "<i>Считается от цены голого скина (самый дешёвый лот предмета), "
            "а не от цены лота — в неё наклейки уже включены.</i>",
            parse_mode="HTML",
        )
        return

    raw = context.args[0].lower().replace(",", ".").replace("x", "").replace("х", "")
    if raw in ("off", "выкл", "0"):
        await set_sticker_ratio(chat_id, None)
        await update.message.reply_text("✅ Фильтр по весу наклеек выключен.")
        return

    try:
        ratio = float(raw)
    except ValueError:
        await update.message.reply_text(
            f"{context.args[0]!r} — не число. Пример: /setratio 2 или /setratio 1.3"
        )
        return
    if ratio <= 0:
        await update.message.reply_text("Множитель должен быть больше нуля.")
        return

    await set_sticker_ratio(chat_id, ratio)
    example_skin = 10.0
    await update.message.reply_text(
        f"✅ Наклейки должны быть дороже скина в {ratio:g} раз.\n\n"
        f"Например: скин за ${example_skin:.0f} пройдёт, только если наклеек на нём "
        f"минимум на ${example_skin * ratio:.0f}.\n\n"
        "Проверить: /scanall"
    )


async def proxyadd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """
    /proxyadd <адреса> — добавить прокси на ходу, без передеплоя.

    Принимает сколько угодно адресов через запятую, пробел или перевод строки —
    ровно в том виде, в каком их отдают провайдеры списком. Сохраняются в
    хранилище, поэтому переживают редеплой; список из переменной окружения при
    этом остаётся, пул складывает оба.
    """
    if not context.args:
        stored = await get_extra_proxies()
        await update.message.reply_text(
            "Добавить прокси: пришли их после команды, через запятую, пробел "
            "или с новой строки.\n\n"
            "<code>/proxyadd http://логин:пароль@хост:порт</code>\n\n"
            f"Сейчас добавлено через бота: {len(stored)}\n"
            f"Всего в пуле: {len(csfloat_client.CSFLOAT_POOL)}\n\n"
            "Убрать все добавленные: /proxyclear",
            parse_mode="HTML",
        )
        return

    # Берём ВЕСЬ текст сообщения, а не context.args. PTB режет аргументы по
    # пробелам, и при вставке длинного списка это лишний проход, который на
    # многострочном тексте легко теряет разделители. Пулу же всё равно — он
    # сам режет по запятым, пробелам и переводам строк.
    text = update.message.text or ""
    raw = text.split(None, 1)[1] if len(text.split(None, 1)) > 1 else ""

    result = csfloat_client.CSFLOAT_POOL.add(raw)
    STEAM_POOL.add(raw)
    added_cs, rejected = result.added, result.rejected

    if added_cs or result.duplicates:
        # Сохраняем ТОЛЬКО добавленное через бота (pool.extra()), а не весь пул.
        # Раньше цикл шёл по всем proxies подряд и утаскивал в хранилище заодно
        # адреса из переменной окружения. Последствие было обидное: /proxyclear
        # потом рапортовал «забыл 8», хотя руками добавляли один, — а по сути
        # чистил дубли env-адресов, которые всё равно вернулись бы при старте.
        await save_extra_proxies(csfloat_client.CSFLOAT_POOL.extra())

    # Отчитываемся по всем трём исходам. Сведённые в одно число «добавлено», они
    # выглядят как лимит, которого нет: вставил двадцать, семь новых — и кажется,
    # что бот больше семи не берёт.
    lines = [f"Разобрано адресов: {result.seen}"]
    lines.append(f"  ✅ добавлено: {result.added}")
    if result.duplicates:
        lines.append(f"  ↩️ уже были в пуле: {result.duplicates}")
    if rejected:
        lines.append(f"  ⚠️ не приняты: {len(rejected)}")
        for masked, problem in rejected[:5]:
            lines.append(f"      {masked} — {problem}")
        if len(rejected) > 5:
            lines.append(f"      …и ещё {len(rejected) - 5}")
    lines.append(f"\nВсего в пуле: {len(csfloat_client.CSFLOAT_POOL)} (предела нет)")
    lines.append(
        "Не влезло в одно сообщение — шли следующей командой, адреса складываются."
    )
    lines.append("Проверить их: /proxycheck")
    await update.message.reply_text("\n".join(lines))


async def proxyclear(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """
    /proxyclear      — забыть прокси, добавленные через бота
    /proxyclear all  — плюс отключить до рестарта адреса из переменной окружения

    Режим all нужен, когда провайдер отключил аккаунт целиком (403 на всех
    сессиях): ждать передеплоя ради того, чтобы бот перестал ходить на мёртвые
    адреса, незачем. Насовсем они убираются правкой CSFLOAT_HTTP_PROXY.
    """
    drop_env = bool(context.args) and context.args[0].lower() in ("all", "все", "всё")

    stored = await get_extra_proxies()
    await save_extra_proxies([])
    # Убираем из УЖЕ РАБОТАЮЩИХ пулов прямо сейчас, а не только из хранилища:
    # хранилище влияет лишь на следующий старт, а процесс продолжал бы таскать
    # эти адреса в памяти, пока Render сам не передеплоит бота.
    targets = list(stored)
    if drop_env:
        targets += csfloat_client.CSFLOAT_POOL.from_env() + STEAM_POOL.from_env()
    removed_cs = csfloat_client.CSFLOAT_POOL.remove(targets, include_env=drop_env)
    removed_steam = STEAM_POOL.remove(targets, include_env=drop_env)

    left_cs = len(csfloat_client.CSFLOAT_POOL)
    lines = [
        f"Убрано из пулов — CSFloat: -{removed_cs}, Steam: -{removed_steam}. "
        f"Рестарт не нужен."
    ]
    if stored:
        lines.append(f"Из хранилища забыто {len(stored)} адрес(ов), добавленных через бота.")
    else:
        lines.append("В хранилище добавленных через бота адресов не было.")

    if drop_env:
        lines.append(
            "\nАдреса из переменной окружения отключены ДО РЕСТАРТА — при следующем "
            "запуске они вернутся. Чтобы убрать насовсем, поправь CSFLOAT_HTTP_PROXY "
            "на Render."
        )
    elif left_cs:
        # Главное, чего не хватало раньше: если в пуле осталось что-то, надо
        # прямо сказать, откуда оно, — иначе «забыл 0» при семи живых адресах
        # выглядит как поломка команды, а не как отказ трогать чужое.
        lines.append(
            f"\nВ пуле осталось {left_cs} адрес(ов) — они из переменной окружения "
            f"CSFLOAT_HTTP_PROXY, и эта команда их не трогает.\n"
            f"Отключить их до рестарта: /proxyclear all\n"
            f"Убрать насовсем: поправь переменную на Render."
        )
    await update.message.reply_text("\n".join(lines))


async def proxycheck(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """
    /proxycheck — какой исходящий адрес даёт каждый прокси на самом деле.

    Зачем понадобилось: в логе все семь «разных» прокси оказались одним хостом
    и портом (proxy.flameproxies.com:8989), различаясь только логином. Это
    шлюз с ротацией, и сколько за ним настоящих адресов — по конфигурации не
    видно вовсе.

    А вопрос принципиальный. Лимиты и баны и у Steam, и у CSFloat считаются по
    исходящему IP. Если за семью логинами стоит один адрес, то пул — иллюзия:
    бот думает, что у него семь независимых бюджетов, а на деле долбит один и
    тот же адрес всемером и сам себя банит. Ровно на это похожи логи, где все
    восемь запросов получили 429 в течение четырёх секунд.

    Проверяется единственным способом — спросить у внешнего сервиса, каким
    адресом мы к нему пришли.
    """
    pool = STEAM_POOL if STEAM_POOL.enabled() else csfloat_client.CSFLOAT_POOL
    if not pool.enabled():
        await update.message.reply_text("Прокси не заданы — проверять нечего.")
        return

    await update.message.reply_text(f"Проверяю {len(pool)} прокси…")

    async def ask_ip(session, proxy: str):
        async with session.get(
            "https://api.ipify.org?format=json",
            proxy=proxy,
            timeout=aiohttp.ClientTimeout(total=20),
        ) as resp:
            data = await resp.json(content_type=None)
            return data.get("ip")

    # Ограничиваем одновременность: на полусотне адресов безоглядный gather дал
    # бы сотню параллельных запросов к ipify, и он сам начал бы отвечать
    # отказом — проверка врала бы про «мёртвые» прокси, которые на деле живы.
    gate = asyncio.Semaphore(PROXYCHECK_CONCURRENCY)

    async def one(proxy: str):
        # Спрашиваем ДВАЖДЫ. Один замер говорит только «адрес такой-то», а нам
        # нужно знать другое: закреплён он за логином или меняется на каждый
        # запрос. От этого зависит вся стратегия кулдаунов — при ротации
        # откладывать логин после 429 бессмысленно, потому что банится адрес, а
        # в следующий раз за тем же логином будет уже другой.
        async with gate:
            try:
                async with aiohttp.ClientSession() as session:
                    first = await ask_ip(session, proxy)
                    second = await ask_ip(session, proxy)
                    return proxy, first, second, None
            except Exception as e:
                return proxy, None, None, f"{type(e).__name__}: {e}"

    # Свой ПРЯМОЙ адрес спрашиваем отдельно и первым делом.
    #
    # Это главный вопрос, когда шлюз отвечает 403 на CONNECT всем логинам
    # подряд. Такой отказ почти всегда означает не «логины плохие», а «этот
    # клиент провайдеру незнаком»: у резидентных провайдеров доступ обычно
    # привязан либо к логину с паролем, либо к белому списку IP. Переезд на
    # другой аккаунт Render меняет исходящий адрес — и белый список, собранный
    # на старом, перестаёт совпадать.
    #
    # Узнать этот адрес изнутри контейнера больше неоткуда, а внести его в
    # кабинет провайдера — дело одной минуты. Поэтому печатаем его всегда, а
    # не только при отказах.
    async def ask_direct_ip():
        try:
            async with aiohttp.ClientSession() as session:
                async with session.get(
                    "https://api.ipify.org?format=json",
                    timeout=aiohttp.ClientTimeout(total=15),
                ) as resp:
                    data = await resp.json(content_type=None)
                    return data.get("ip"), None
        except Exception as e:
            return None, f"{type(e).__name__}: {e}"

    direct_ip, direct_error = await ask_direct_ip()
    results = await asyncio.gather(*(one(p) for p in pool.proxies))

    # ВТОРАЯ ПРОВЕРКА — ДО ТОГО ХОСТА, КУДА БОТ РЕАЛЬНО ХОДИТ.
    #
    # Без неё эта команда вводила в заблуждение месяцами, и меня в том числе.
    # Она спрашивала ipify и докладывала «работают 37 из 134», а скан в ту же
    # минуту получал 403 на всех восьми попытках к csfloat.com. Оба числа
    # верны — просто это РАЗНЫЕ вопросы: «пускает ли провайдер вообще» и
    # «пускает ли он на нужный нам домен».
    #
    # Резидентные провайдеры часто фильтруют по адресу назначения, и тогда
    # логин живой, проверка зелёная, а работа стоит. Проверяется это
    # единственным способом — постучаться именно туда.
    #
    # Квота CSFloat при этом не тратится: мы просим САЙТ, а не /api/v1/*, да и
    # отказ провайдера случается на CONNECT, ещё до того как запрос уйдёт.
    # Проверяем только те логины, что прошли первую проверку: у остальных
    # ответ и так известен.
    alive = [proxy for proxy, first, _s, _e in results if first]

    async def ask_csfloat(proxy: str):
        try:
            async with aiohttp.ClientSession() as session:
                async with session.get(
                    "https://csfloat.com/favicon.ico",
                    proxy=proxy,
                    timeout=aiohttp.ClientTimeout(total=20),
                ) as resp:
                    return proxy, resp.status, None
        except Exception as e:
            return proxy, None, f"{type(e).__name__}: {e}"

    async def one_csfloat(proxy: str):
        async with gate:
            return await ask_csfloat(proxy)

    csfloat_results = await asyncio.gather(*(one_csfloat(p) for p in alive))
    csfloat_ok = [p for p, status, _e in csfloat_results if status and status < 400]
    csfloat_refused = [
        (p, err) for p, status, err in csfloat_results
        if not (status and status < 400)
    ]

    ips: dict[str, int] = {}
    rotating = 0
    # Построчный список адресов печатаем только у небольшого пула. На полусотне
    # он всё равно не влезет в сообщение Telegram, а главное — не нужен:
    # там важны итоги (сколько живых, сколько разных IP), а не портянка.
    detailed = len(results) <= PROXYCHECK_DETAIL_LIMIT
    lines = ["<b>Исходящие адреса прокси</b>"] if detailed else []
    for proxy, first, second, error in results:
        if first:
            ips[first] = ips.get(first, 0) + 1
            if second and second != first:
                rotating += 1
                if detailed:
                    lines.append(
                        f"  {proxy_pool.mask(proxy)} → <code>{first}</code>, "
                        f"потом <code>{second}</code> ⟳"
                    )
            elif detailed:
                lines.append(f"  {proxy_pool.mask(proxy)} → <code>{first}</code> (держится)")
        elif detailed:
            lines.append(f"  {proxy_pool.mask(proxy)} → ⚠️ {html_module.escape(error or 'нет ответа')}")

    failed = len(results) - sum(1 for _, first, _, _ in results if first)
    on_cooldown = sum(1 for p in pool.proxies if pool.cooldown_remaining(p) > 0)

    lines.append("")
    lines.append(
        f"<b>Итого:</b> работают {len(results) - failed} из {len(results)}"
        + (f", не отвечают {failed}" if failed else "")
        + (f", на кулдауне {on_cooldown}" if on_cooldown else "")
    )

    # Отметки живости раскладываем по ОБОИМ пулам, а не только по тому, на
    # котором гоняли проверку.
    #
    # Это главный результат команды, и раньше он пропадал наполовину. Замер
    # 2026-09-16 дал «работают 38 из 134»: три четверти логинов отвечают
    # отказом, и знание, КАКИЕ именно, стоит целого прогона. Пул CSFloat его
    # не получал — проверка шла по пулу Steam (списки обычно одни и те же), и
    # широкий скан потом заново выяснял то же самое перебором, по секунде на
    # логин.
    #
    # Мёртвая отметка не вечная: DEAD_RETRY_SECONDS вернёт адрес в строй, и
    # если провайдер оживёт, следующая проверка это увидит.
    # Воскрешения разносим по времени, а не назначаем всем один срок.
    #
    # Иначе выходит так: проверка помечает под сотню адресов одной секундой,
    # и ровно через DEAD_RETRY_SECONDS они возвращаются в строй ВСЕ СРАЗУ.
    # Пул мгновенно наливается обратно до ста тридцати четырёх, три четверти
    # из которых — заведомый мусор, и работа выясняет перебором ровно то, что
    # проверка уже выяснила. Со стороны это выглядело как «бот считает
    # свободными 86, хотя работают 37» — и это был честный вопрос.
    #
    # Разложенные по окну, мёртвые возвращаются по одному, и каждого проверяет
    # настоящий запрос, а не толпа. Если провайдер оживёт, это заметят в
    # первые же минуты; если нет — пул остаётся чистым.
    dead_seen = [proxy for proxy, first, _s, _e in results if not first]
    window = proxy_pool.ProxyPool.DEAD_RETRY_SECONDS
    step = window / max(1, len(dead_seen))

    taught = 0
    for target in (STEAM_POOL, csfloat_client.CSFLOAT_POOL):
        if not target.enabled():
            continue
        revived_at = 0
        for proxy, first, _second, _err in results:
            if proxy not in target.proxies:
                continue
            if first:
                target.mark_alive(proxy)
            else:
                revived_at += 1
                target.mark_dead(
                    proxy, "не ответил при проверке", retry_after=step * revived_at
                )
            taught += 1
        target.note_check(len(results) - len(dead_seen), len(results))

    log.info(
        "proxycheck: разнёс %d отметок по пулам; %d мёртвых вернутся по одному "
        "каждые %.0f с",
        taught, len(dead_seen), step,
    )

    if rotating:
        lines.append("")
        lines.append(
            f"⟳ <b>У {rotating} из {len(pool)} адрес меняется между запросами.</b>\n"
            "Значит откладывать прокси после 429 незачем — банится адрес, а "
            "следующий запрос уйдёт уже с другого. Кулдаун таким прокси только "
            "мешает, и он снижен до нескольких секунд."
        )

    # Сравнение двух проверок — самое важное число этой команды.
    if alive:
        lines.append("")
        lines.append(
            f"<b>До csfloat.com доходят {len(csfloat_ok)} из {len(alive)}</b> "
            f"(проверялись только те, что ответили ipify)."
        )
        if csfloat_ok and len(csfloat_ok) < len(alive):
            lines.append(
                "<i>Часть логинов пускает куда угодно, но не на csfloat.com — "
                "похоже на фильтр по адресу назначения у провайдера.</i>"
            )
        elif not csfloat_ok:
            lines.append(
                "⚠️ <b>Ни один логин не доходит до csfloat.com, хотя до ipify "
                "доходят.</b>\n"
                "Это не «прокси мёртвые» — это <b>фильтр по адресу назначения</b>: "
                "провайдер пускает вообще, но именно на csfloat.com не пускает. "
                "Спрашивать надо у поддержки flameproxies, открыт ли у тарифа "
                "доступ к csfloat.com; сменой логинов это не лечится."
            )
            first_err = next((e for _p, e in csfloat_refused if e), None)
            if first_err:
                lines.append(f"<i>Ответ: {html_module.escape(first_err)}</i>")

    lines.append("")
    if direct_ip:
        lines.append(
            f"<b>Наш прямой адрес:</b> <code>{html_module.escape(direct_ip)}</code>\n"
            "<i>Это тот IP, которым бот приходит к провайдеру прокси. Если "
            "доступ у провайдера выдан по белому списку — вносить надо именно "
            "его.</i>"
        )
    else:
        lines.append(
            f"<b>Свой прямой адрес узнать не вышло:</b> "
            f"{html_module.escape(direct_error or 'нет ответа')}"
        )

    unique = len(ips)
    lines.append("")
    if unique == 0:
        lines.append(
            "⚠️ <b>Ни один прокси не ответил.</b> При 403 на CONNECT у ВСЕХ "
            "логинов сразу дело обычно не в логинах, а в доступе аккаунта: "
            "кончился трафик, истекла подписка, либо доступ выдан по белому "
            "списку IP, а наш адрес (выше) в нём не значится — так бывает "
            "после переезда на другой аккаунт хостинга."
        )
    elif unique == 1 and len(pool) > 1:
        lines.append(
            f"⚠️ <b>Все {len(pool)} прокси выходят с ОДНОГО адреса.</b>\n"
            "Значит пул не даёт ничего: лимиты и баны считаются по IP, и бот "
            "долбит один адрес всеми полосами сразу, сам себя загоняя в 429.\n\n"
            "Нужны sticky-сессии с разными исходящими адресами — у провайдера "
            "это обычно отдельные порты или логины вида user-session-1."
        )
    else:
        lines.append(f"✅ Разных адресов: {unique} из {len(pool)}.")
        duplicates = {ip: n for ip, n in ips.items() if n > 1}
        if duplicates:
            lines.append(
                "Повторяются: "
                + ", ".join(f"<code>{ip}</code> ×{n}" for ip, n in duplicates.items())
            )

    if not detailed:
        lines.insert(
            0,
            f"<b>Исходящие адреса прокси</b>\n<i>Адресов {len(results)} — построчный "
            f"список опущен, показываю итоги.</i>",
        )
    # Даже с опущенным списком сообщение может не влезть, если много разных IP.
    for chunk in _chunk_lines(lines):
        await update.message.reply_text(chunk, parse_mode="HTML")


async def setmarkets(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """
    /setmarkets — пороги для сравнения с площадками, по-человечески.

    Без аргументов показывает текущие значения. Дальше — пара «что» и
    «сколько», например:
        /setmarkets спред 30
        /setmarkets продажи 20
        /setmarkets прибыль 5
        /setmarkets потолок 60
        /setmarkets цена 10
    """
    chat_id = update.effective_chat.id
    current = await get_market_settings(chat_id)

    def value_of(key, default):
        return current[key] if current[key] is not None else default

    if not context.args:
        await update.message.reply_text(
            "<b>Пороги для /markets</b>\n"
            f"  спред: от {value_of('min_discount', MARKETS_DEFAULT_DISCOUNT):g}%\n"
            f"  потолок спреда: {value_of('max_discount', market_prices.MAX_SANE_DISCOUNT_PCT):g}% "
            f"<i>(выше — почти всегда дефект данных)</i>\n"
            f"  продажи в Steam за сутки: от {value_of('min_volume', MARKETS_MIN_VOLUME)}\n"
            f"  прибыль: от ${value_of('min_profit', market_prices.MIN_NET_PROFIT):g}\n"
            f"  цена предмета: от ${value_of('min_price', market_prices.MIN_MARKET_PRICE):g}\n\n"
            "Поменять: <code>/setmarkets спред 30</code>\n"
            "Что можно: спред, потолок, продажи, прибыль, цена",
            parse_mode="HTML",
        )
        return

    aliases = {
        "спред": ("min_discount", "%"), "скидка": ("min_discount", "%"),
        "потолок": ("max_discount", "%"),
        "продажи": ("min_volume", "шт"), "объём": ("min_volume", "шт"),
        "прибыль": ("min_profit", "$"),
        "цена": ("min_price", "$"),
    }
    name = context.args[0].lower()
    if name not in aliases:
        await update.message.reply_text(
            f"Не знаю настройку {name!r}. Доступны: {', '.join(sorted(set(aliases)))}"
        )
        return
    if len(context.args) < 2:
        await update.message.reply_text("Не хватает значения. Пример: /setmarkets спред 30")
        return

    key, unit = aliases[name]
    try:
        raw = context.args[1].replace("%", "").replace("$", "").replace(",", ".")
        value = int(float(raw)) if key == "min_volume" else float(raw)
    except ValueError:
        await update.message.reply_text(f"{context.args[1]!r} — не число.")
        return
    if value < 0:
        await update.message.reply_text("Отрицательное значение не имеет смысла.")
        return

    await set_market_setting(chat_id, key, value)
    await update.message.reply_text(
        f"✅ {name}: {value:g} {unit}\n\nПроверить прямо сейчас: /markets"
    )


async def _verify_markets_against_steam(offers, min_discount_pct: float, min_volume: int):
    """
    Проверить находки с площадок живой ценой Steam и отсеять неликвид.

    Две задачи разом, и обе не решаются прайс-листом.

    Первая — цена. В прайс-листе это оценка, и на редких позициях она врёт
    особенно грубо: при пороге 20% верхушка выдачи состояла из скидок 90-95%,
    которых не бывает. priceoverview даёт lowest_price — то, что реально
    заплатишь.

    Вторая — ликвидность. Объёма продаж в прайс-листе нет ВООБЩЕ, а без него
    «выгода» ничего не стоит: предмет, который в Steam не продаётся, нельзя
    перепродать ни за какую цену. priceoverview возвращает volume за сутки.
    """
    if not offers:
        return []
    if STEAM_POOL.enabled() and STEAM_POOL.all_exhausted():
        log.warning("markets: все адреса пула на кулдауне после 429 — проверять нечем")
        return [], 0, len(offers)
    if not STEAM_POOL.enabled() and steam_cooldown_remaining(scope="pricing") > 0:
        log.warning("markets: Steam на кулдауне и прокси нет — проверить цены нечем")
        return [], 0, len(offers)

    # Сначала кэш — он снимает основную массу запросов, потому что кандидаты
    # от прогона к прогону повторяются.
    cached = await get_steam_prices_batch([o.market_hash_name for o in offers])
    misses = [o for o in offers if o.market_hash_name not in cached]

    # Записи БЕЗ объёма продаж — следы недоступности priceoverview: цена в них
    # есть, а ликвидности нет. Ставим их в очередь на живой запрос сразу за
    # настоящими промахами, иначе «продаж: ?» переживает выздоровление
    # эндпоинта. Наблюдалось ровно это: рабочий прокси уже стоял, свежий
    # запрос возвращал объём 41, а соседние предметы отвечали из кэша
    # вопросительными знаками — потому что кэш их короткого пути не отличал.
    volumeless = [
        o for o in offers
        if o.market_hash_name in cached
        and cached[o.market_hash_name].get("volume") is None
    ]
    fresh_budget = (misses + volumeless)[:STEAM_LIVE_BUDGET]

    # Полос столько, сколько выдержит priceoverview, а НЕ сколько адресов в
    # пуле: этот эндпоинт режется жёстче всех, и 46 прокси означали 46
    # одновременных полос и 53 запроса в минуту (диагностика 2026-08-27).
    lanes = pricing.PRICE_CONCURRENCY
    semaphore = asyncio.Semaphore(lanes)
    log.info(
        "markets: %d кандидат(ов): в кэше %d, спрошу у Steam %d (потолок %d), полос %d",
        len(offers), len(cached), len(fresh_budget), STEAM_LIVE_BUDGET, lanes,
    )

    class Cached:
        __slots__ = ("lowest", "volume", "median", "from_cache")

        def __init__(self, entry):
            self.lowest, self.volume, self.median = entry["price"], entry.get("volume"), None
            self.from_cache = True

    async def check(offer, session):
        entry = cached.get(offer.market_hash_name)
        # Порядок важен: бюджет проверяем ПЕРЕД кэшем. Раньше кэш срабатывал
        # первым, и запись без объёма навсегда закрывала предмету дорогу к
        # живому запросу — попасть в бюджет он мог, а воспользоваться им нет.
        if offer not in fresh_budget:
            return offer, Cached(entry) if entry else None
        async with semaphore:
            try:
                live = await get_steam_market_price_retrying(session, offer.market_hash_name)
            except Exception:
                # Не .exception(): при выжженном пуле это десятки одинаковых
                # трейсбеков подряд, из-за которых настоящие ошибки не найти.
                log.info("markets: %s — Steam не ответил", offer.market_hash_name)
                # Живой запрос не вышел — отдаём хотя бы кэш, если он был:
                # неполная запись всё же лучше выброшенной находки.
                return offer, Cached(entry) if entry else None
            if live and live.lowest:
                await set_steam_price(offer.market_hash_name, live.lowest, live.volume)
            return offer, live

    verified = []
    unchecked = []    # проверить не вышло — но выбрасывать их нельзя
    unavailable = 0   # не смогли проверить: Steam не ответил
    rejected = 0      # проверили и отбраковали — это разные вещи

    async with aiohttp.ClientSession(headers={"User-Agent": "Mozilla/5.0"}) as session:
        for offer, live in await asyncio.gather(*(check(o, session) for o in offers)):
            if live is None or not live.lowest:
                # Раньше такая находка молча исчезала, и при забаненном
                # priceoverview выдача пустела целиком — при том что кандидат
                # был найден, просто подтвердить его не удалось. «Не проверено»
                # и «проверено и не подошло» — разные вещи, и вторая не должна
                # поглощать первую. Отдаём с пометкой «оценка», решать
                # пользователю.
                unavailable += 1
                unchecked.append(offer)
                continue

            was = offer.steam_price
            offer.apply_live_steam(live.lowest, live.volume)
            offer.price_source = "cache" if getattr(live, "from_cache", False) else "live"

            # Неизвестный объём НЕ считаем нулевым. Цена, взятая из листингов
            # (запасной путь, когда priceoverview забанен), объёма не содержит
            # вовсе — и прежнее `(live.volume or 0)` молча отбраковало бы по
            # ликвидности вообще всё, что пришло этим путём. Тот же урок уже
            # выучен в analyzer.find_arbitrage_offers: «не знаем» и «не
            # продаётся» — разные вещи.
            if live.volume is not None and live.volume < min_volume:
                log.info(
                    "markets: %s — продаж за сутки %s, меньше %d: перепродать будет некому",
                    offer.market_hash_name, live.volume, min_volume,
                )
                rejected += 1
                continue
            if offer.discount_pct < min_discount_pct:
                log.info(
                    "markets: %s — оценка была $%.2f, Steam на самом деле $%.2f, "
                    "скидка %.1f%% ниже порога",
                    offer.market_hash_name, was, live.lowest, offer.discount_pct,
                )
                rejected += 1
                continue
            verified.append(offer)

    log.info(
        "markets: подтвердилось %d, отбраковано %d, НЕ УДАЛОСЬ проверить %d из %d "
        "(непроверенные отдаются с пометкой «оценка»)",
        len(verified), rejected, unavailable, len(offers),
    )
    # Подтверждённые впереди: их цена настоящая, а у непроверенных — оценка из
    # прайс-листа, которая на редких позициях врёт сильнее всего.
    verified.extend(unchecked)
    # Возвращаем и то, что не удалось проверить: смешивать «проверили и не
    # подошло» с «не смогли проверить» нельзя. На проде из-за этого бот заявил
    # «ни один не подтвердился, значит это расхождения в прайс-листах» при том,
    # что все 60 запросов упали на кулдауне Steam и не проверялся никто.
    return verified, rejected, unavailable


HISTORY_JOB_NAME = "price_history_snapshot"

# Как часто снимать срез цен. Раз в сутки: окна прайс-листа всё равно суточные,
# чаще снимать нечего.
HISTORY_INTERVAL_HOURS = envcfg.env_float("HISTORY_INTERVAL_HOURS", 24)

# Сколько дней наблюдений нужно, чтобы минимуму можно было верить. Меньше
# недели — это не минимум, а просто самая низкая из трёх случайных цен.
HISTORY_MATURE_DAYS = envcfg.env_int("HISTORY_MATURE_DAYS", 7)


async def _take_price_snapshot(*, force: bool = False) -> str:
    """
    Снять срез цен и слить с накопленным. Возвращает строку для лога.

    Берём суточное окно прайс-листа — самую свежую цену, которая есть сразу на
    весь каталог. Ни одного запроса к Steam: срез стоит того же, что и обычный
    прогон /markets, то есть ничего.
    """
    raw = await get_price_history()

    # Срез снимается и при старте процесса, а Render передеплоивает по
    # нескольку раз в день. Без этой проверки каждый деплой добавлял бы
    # предметам «ещё один день», и семидневная зрелость наступала бы за пару
    # суток — минимум объявлялся бы надёжным, не будучи им.
    since_last = time.time() - price_history.last_snapshot_at(raw)
    min_gap = HISTORY_INTERVAL_HOURS * 3600 * 0.75
    if not force and since_last < min_gap:
        return f"прошлый срез был {since_last / 3600:.1f} ч назад, пропускаю"

    details = await get_csgotrader_price_details()
    if not details:
        return "прайс-лист не скачался, срез пропущен"

    prices = {
        name: price.windows[ARB_PRICE_WINDOW]
        for name, price in details.items()
        if ARB_PRICE_WINDOW in price.windows
    }
    stored = price_history.decode(raw)
    merged, stats = price_history.merge_snapshot(
        stored, prices, mature_days=HISTORY_MATURE_DAYS
    )
    persisted = await save_price_history(price_history.encode(merged))

    note = stats.describe(HISTORY_MATURE_DAYS)
    if not persisted:
        # На Render файловая система эфемерна: без Upstash накопленное умрёт
        # на следующем деплое, а деплои частые. Молчать об этом нельзя —
        # человек будет месяц ждать данных, которых не появится.
        note += ". ⚠️ сохранено только локально — не переживёт передеплой, нужен UPSTASH_REDIS_REST_URL"
    return note


async def price_history_job(context: ContextTypes.DEFAULT_TYPE):
    """Суточный срез цен. Одна джоба на процесс: история общая, не по чатам."""
    try:
        note = await _take_price_snapshot()
        log.info("история цен: %s", note)
    except Exception:
        log.exception("история цен: срез не удался")
    finally:
        context.job_queue.run_once(
            price_history_job,
            when=HISTORY_INTERVAL_HOURS * 3600,
            name=HISTORY_JOB_NAME,
        )


DIPS_JOB_PREFIX = "dips_scan_"

# Порог просадки по умолчанию. Ниже 20% смысла нет: комиссия Steam ~13%, и
# чтобы купить-подождать-продать хотя бы в ноль, цена должна вернуться
# примерно на 15%. Просадка в 10% — это не находка, а работа за комиссию.
DIPS_DEFAULT_DROP = envcfg.env_float("DIPS_DEFAULT_DROP", 25)

# Сколько просадок проверять живой ценой. Тот же бюджет и та же причина, что
# у /markets: живых запросов к Steam мало, тратить их надо на верхушку.
DIPS_VERIFY_LIMIT = envcfg.env_int("DIPS_VERIFY_LIMIT", 25)

# Насколько старой может быть цена, чтобы считаться живой.
#
# Кэш цен Steam живёт двенадцать часов (STEAM_PRICE_TTL_SECONDS) — для цен
# наклеек и прикидок это нормально, а здесь нет: команда отвечает на вопрос
# «дёшево ли ПРЯМО СЕЙЧАС», и полусуточная запись на него не отвечает. Хуже
# того, она печаталась жирным как «сейчас», то есть прямо утверждала неправду.
DIPS_MAX_QUOTE_AGE = envcfg.env_float("DIPS_MAX_QUOTE_AGE_MIN", 30) * 60


async def _apply_dips_args(chat_id: int, args) -> dict:
    """
    Разобрать «/dips 30 60» и сохранить: порог просадки и интервал автопрогона.

    Тот же порядок и та же логика, что у /markets: значения сохраняются,
    прочерк пропускает параметр, ноль выключает автопрогон.
    """
    def number(raw: str, what: str) -> float | None:
        if raw in ("-", "*", "_"):
            return None
        try:
            return float(raw.replace("%", "").replace(",", "."))
        except ValueError:
            raise ValueError(
                f"{raw!r} — не число ({what}).\n"
                "Формат: /dips <просадка%> [минут между прогонами]\n"
                "Пример: /dips 30 60. Пропустить значение — прочерком: /dips - 60"
            )

    drop = number(args[0], "просадка в процентах")
    if drop is not None:
        if drop <= 0:
            raise ValueError("Просадка должна быть больше нуля.")
        await set_dips_setting(chat_id, "min_drop", drop)

    if len(args) >= 2:
        minutes = number(args[1], "минуты между прогонами")
        if minutes is not None and minutes <= 0:
            minutes = None
        if minutes is not None and minutes < 1:
            raise ValueError("Интервал считается в минутах, меньше одной не бывает.")
        await set_dips_setting(chat_id, "interval", minutes)

    if len(args) >= 3:
        # Третьим — ликвидность, штук в неделю. Ноль здесь означает именно
        # «выключить фильтр» и записывается нулём, а не None: None читается
        # как «не задано» и вернул бы умолчание, то есть выключить фильтр
        # этим путём стало бы невозможно.
        volume = number(args[2], "продаж в неделю")
        if volume is not None:
            if volume < 0:
                raise ValueError("Продаж в неделю не может быть меньше нуля.")
            await set_dips_setting(chat_id, "min_volume", volume)

    return await get_dips_settings(chat_id)


def _reschedule_dips_job(job_queue, chat_id: int, interval_minutes) -> None:
    if job_queue is None:
        return
    for job in job_queue.get_jobs_by_name(f"{DIPS_JOB_PREFIX}{chat_id}"):
        job.schedule_removal()
    if not interval_minutes:
        return
    job_queue.run_once(
        dips_scan_job,
        when=interval_minutes * 60,
        data={"chat_id": chat_id},
        name=f"{DIPS_JOB_PREFIX}{chat_id}",
    )


async def dips_scan_job(context: ContextTypes.DEFAULT_TYPE):
    """Автопрогон просадок. Как и у /markets, шлёт только новое."""
    chat_id = context.job.data["chat_id"]
    settings = await get_dips_settings(chat_id)

    async def send(text, **kwargs):
        return await context.bot.send_message(chat_id=chat_id, text=text, **kwargs)

    try:
        if settings["interval"]:
            await _run_dips_scan(send, chat_id, settings, quiet=True)
    except Exception:
        log.exception("dips: непредвиденная ошибка автопрогона chat_id=%s", chat_id)
    finally:
        fresh = await get_dips_settings(chat_id)
        _reschedule_dips_job(context.job_queue, chat_id, fresh["interval"])


def _dip_key(market_hash_name: str, price: float) -> str:
    """
    Ключ для отсева повторов. Цена в ключе: подешевел ещё — это новость.

    Цену принимаем аргументом, а не берём dip.today. Раньше ключ считался по
    суточной средней, а решение и показ — по живой цене: предмет, у которого
    живая цена изменилась, а средняя за сутки нет, молча подавлялся.
    """
    return f"dip:{market_hash_name}:{price:.2f}"


async def _run_dips_scan(send, chat_id: int, saved: dict, *, quiet: bool = False) -> None:
    """
    Найти просадки и показать. Общая часть команды и автопрогона.

    Обёртка вокруг _dips_scan_body с замком «уже идёт» — см. _run_markets_scan.
    """
    if chat_id in _dips_running:
        log.info("dips: прогон для chat_id=%s уже идёт, пропускаю", chat_id)
        if not quiet:
            await send("Прогон /dips уже идёт, дождись его окончания.")
        return
    _dips_running.add(chat_id)
    try:
        await _dips_scan_body(send, chat_id, saved, quiet=quiet)
    finally:
        _dips_running.discard(chat_id)


async def _dips_scan_body(send, chat_id: int, saved: dict, *, quiet: bool = False) -> None:
    """
    Порядок тот же, что в /markets, и по той же причине: сначала бесплатный
    отбор по всему каталогу, потом живая проверка верхушки. Окна отвечают на
    вопрос «куда смотреть», живой запрос — «правда ли это сейчас».
    """
    # Через .get(), а не по ключу: прогон не должен падать целиком из-за
    # неполного словаря настроек. Ключи добавлялись со временем, и жёсткий
    # доступ означал бы, что любой вызывающий со старым набором роняет
    # KeyError вместо того, чтобы отработать на умолчаниях.
    def _setting(key, default=None):
        value = saved.get(key)
        return default if value is None else value

    min_drop = _setting("min_drop", DIPS_DEFAULT_DROP)
    min_week_volume = _setting("min_volume", dips.DEFAULT_MIN_WEEK_VOLUME)
    min_price = _setting("min_price", dips.MIN_PRICE)
    max_price = saved.get("max_price")

    details = await get_csgotrader_price_details()
    if not details:
        if not quiet:
            await send("⚠️ Прайс-лист не скачался — искать просадки не в чем.")
        return

    # Накопленная история — то, из чего берётся настоящий минимум и признак
    # активности. Её отсутствие не мешает искать: отбор идёт по окнам
    # прайс-листа, история лишь обогащает найденное.
    try:
        records = price_history.decode(await get_price_history())
    except Exception:
        log.exception("dips: история цен не прочиталась, иду без неё")
        records = {}

    found, dropped = dips.find_dips(
        details, min_drop_pct=min_drop,
        min_price=min_price, max_price=max_price,
        history=records, mature_days=HISTORY_MATURE_DAYS,
    )
    if not found:
        if not quiet:
            reasons = ", ".join(f"{k}: {v}" for k, v in dropped.items() if v)
            await send(
                f"Просмотрел {len(details)} предметов — просадок от {min_drop:g}% нет.\n"
                f"Отсев: {reasons}"
            )
        return

    # Живая проверка верхушки. Просадка по суточному окну — это средняя за
    # день, а не цена сейчас: обвал трёхчасовой давности она показывает
    # разбавленным. Живой запрос отвечает, есть ли просадка ПРЯМО СЕЙЧАС.
    top = found[:DIPS_VERIFY_LIMIT]
    live_prices = await _live_prices_for(
        chat_id, [d.market_hash_name for d in top], max_age=DIPS_MAX_QUOTE_AGE,
    )

    tracked, mature, best_days = price_history.coverage(records, HISTORY_MATURE_DAYS)
    if mature:
        history_note = (
            f"Минимум — настоящий, из собственных суточных срезов "
            f"({mature} предметов накоплено). «Менялась» — в скольких днях "
            f"цена сдвинулась: это НЕ число продаж, его взять неоткуда, но "
            f"неподвижную цену от живой отличает."
        )
    elif tracked:
        history_note = (
            f"Настоящего минимума пока нет: накоплено {best_days} "
            f"дн. из {HISTORY_MATURE_DAYS}, срез снимается раз в сутки."
        )
    else:
        history_note = (
            "Настоящего минимума пока нет: накопление истории только "
            "началось, первые данные — через сутки."
        )

    liquidity_note = (
        f"Только то, что продаётся от {min_week_volume:g} шт/нед — объём Steam "
        f"за сутки × 7, то есть оценка по одному дню."
        if min_week_volume
        else "Фильтр ликвидности выключен: среди находок может быть то, что "
             "почти не торгуется и к норме не вернётся."
    )
    lines = [
        f"📉 Просадки от месячной нормы — кандидатов {len(found)}\n"
        f"<i>Просадка считается по МЕДИАНЕ СДЕЛОК за сутки против средней за "
        f"30 дней — это одна и та же величина, поэтому сравнение честное. "
        f"«Купить» — низ стакана: он всегда ниже медианы на ширину спреда, и "
        f"выдавать эту разницу за скидку нельзя.\n"
        f"Это НЕ арбитраж: разрыв во времени, а не между площадками — чтобы "
        f"заработать, цена должна вернуться, и она может не вернуться. "
        f"«Вернётся» — прибыль при возврате к норме за вычетом комиссии "
        f"~{(1 - STEAM_FEE_MULTIPLIER) * 100:.0f}%.\n{liquidity_note}\n"
        f"{history_note}</i>"
    ]
    # Живая проверка каждого кандидата. Всё, что решает — просадка, минимум,
    # ликвидность — считается по цене ПРЯМО СЕЙЧАС, а не по средней за сутки.
    # Средняя годится, чтобы понять, куда смотреть, но не чтобы покупать:
    # предмет мог полдня стоять на минимуме и к вечеру подорожать, а средняя
    # всё равно покажет «на минимуме».
    verified = []      # (dip, заявка, медиана сделок, просадка, объём/нед, на минимуме)
    evaporated = 0     # просадка закрылась к моменту проверки
    illiquid = 0       # продаётся реже порога
    unverified = 0     # живой цены нет — подтвердить нечем
    no_median = 0      # заявка есть, медианы сделок нет — судить не по чему
    for dip in top:
        quote = live_prices.get(dip.market_hash_name)

        if quote is None:
            # Раньше такие показывались с пометкой «(оценка)». Пока фильтр
            # ликвидности выключен, так и оставляем — данные те же, что были.
            # А вот с включённым фильтром показывать их нельзя: ликвидность
            # берётся из того же ответа, которого нет, то есть подтвердить
            # предмет нечем ни по цене, ни по объёму. «Не знаю» — не то же
            # самое, что «проходит».
            if min_week_volume:
                unverified += 1
                continue
            verified.append((dip, dip.today, dip.today, dip.drop_pct, None, False))
            continue

        # Просадку меряем МЕДИАНОЙ СДЕЛОК, а не заявкой. Окна прайс-листа —
        # средние состоявшихся продаж, и сравнивать с ними низ стакана значит
        # выдавать ширину стакана за скидку: ~13% даром на каждом предмете
        # (см. LiveQuote). Заявка остаётся ценой покупки, но не мерой дешевизны.
        #
        # Медиана есть у priceoverview и у страницы предмета (steam_history,
        # первый запасной путь). Когда недоступны оба, цена приходит из
        # листингов (pricing._lowest_price_from_listings), и там ни медианы,
        # ни объёма — то есть проверить нечем ровно так же, как если бы ответа
        # не было вовсе. Поэтому и ведём себя так же, как в
        # ветке выше: с включённым фильтром молчим, с выключенным показываем
        # оценку. Раньше эта ветка отвергала находку безусловно, и выключенный
        # фильтр не спасал — непоследовательность, из-за которой команда
        # замолкала совсем.
        if quote.median is None:
            if min_week_volume:
                no_median += 1
                continue
            verified.append((dip, quote.ask, dip.today, dip.drop_pct, None, False))
            continue

        drop_pct = dip.drop_pct_at(quote.median)
        if drop_pct < min_drop:
            evaporated += 1
            continue

        per_week = dips.week_volume(quote.volume)
        if min_week_volume:
            if per_week is None or per_week < min_week_volume:
                illiquid += 1
                continue

        # «На минимуме» — тоже по медиане: накопленная история собрана из окон
        # прайс-листа, то есть из той же линейки сделок. Сравнивать её с
        # заявкой означало бы получить «на 13% ниже минимума» на предмете,
        # цена которого не двигалась вовсе.
        verified.append((
            dip, quote.ask, quote.median, drop_pct, per_week,
            dip.is_at_low(quote.median),
        ))

    if not verified:
        if not quiet:
            why = []
            if evaporated:
                why.append(f"просадка уже закрылась — {evaporated}")
            if illiquid:
                why.append(f"продаётся реже {min_week_volume:g} шт/нед — {illiquid}")
            if no_median:
                # Называем настоящую причину, а не её следствие. «Нет медианы»
                # звучит как особенность данных, хотя на деле это почти всегда
                # кулдаун priceoverview после 429.
                cooldown = steam_cooldown_remaining("pricing")
                if cooldown > 0:
                    why.append(
                        f"Steam не отдаёт цены после 429 (ещё {cooldown / 60:.0f} мин) — "
                        f"без них не с чем сравнивать: {no_median}"
                    )
                else:
                    why.append(
                        f"Steam не вернул медиану сделок, сравнивать не с чем — {no_median}"
                    )
            if unverified:
                why.append(f"Steam не ответил, подтвердить нечем — {unverified}")
            text = (
                f"Кандидатов было {len(found)}, живой ценой не подтверждён ни один.\n"
                + ("Причины: " + ", ".join(why) if why else "")
            )
            # Подсказка ровно там, где человек упёрся, а не в справочнике.
            if no_median or unverified:
                text += (
                    "\n\nПросадка считается по медиане состоявшихся сделок, а её "
                    "отдаёт только priceoverview. Пока он недоступен, сравнивать "
                    "нижнюю заявку со средней за месяц нельзя — это разные "
                    "величины, и разница в ~13% появилась бы на каждом предмете "
                    "сама собой.\n"
                    "Если готов смотреть неподтверждённые оценки: /dips - - 0 "
                    "(выключит фильтр ликвидности)."
                )
            await send(text)
        return

    # Сортировка — ТОЛЬКО здесь, когда живые цены уже известны. Сначала те,
    # кто стоит на своём минимуме прямо сейчас: спрашивали именно про них.
    verified.sort(key=lambda v: (v[5], v[3]), reverse=True)
    shown = [v[0] for v in verified[:15]]

    log.info(
        "dips: кандидатов %d, проверено %d, показано %d. Отсев живой проверкой: "
        "просадка закрылась %d, неликвид %d, без медианы %d, не подтверждено %d",
        len(found), len(top), len(shown), evaporated, illiquid, no_median, unverified,
    )

    # Дедуп ДО сборки текста: он решает не только «слать или молчать», но и
    # ЧТО слать. Раньше отфильтрованный список никуда не шёл — сообщение
    # собиралось из всех находок, и одна новая просадка тянула за собой
    # повторную отправку остальных четырнадцати.
    if quiet:
        keys = [_dip_key(v[0].market_hash_name, v[2]) for v in verified[:15]]
        fresh = await filter_new_offers(chat_id, keys)
        if not any(fresh):
            log.info("dips: все просадки уже присылались, молчу")
            return
        await mark_offers_sent(chat_id, [k for k, is_new in zip(keys, fresh) if is_new])
        verified = [v for v, is_new in zip(verified[:15], fresh) if is_new]
        shown = [v[0] for v in verified]

    for dip, ask, median, drop_pct, per_week, at_low in verified[:15]:
        # Покупаем по ЗАЯВКЕ — это реальная цена входа. Продаём по месячной
        # норме за вычетом комиссии. Обе величины названы в строке явно,
        # чтобы разницу между ними было видно, а не приходилось угадывать.
        gain = dip.recovery_gain_pct(ask, STEAM_FEE_MULTIPLIER)
        if per_week is None and not min_week_volume:
            head_price = f"сутки ${median:.2f} <i>(оценка)</i>"
        else:
            head_price = f"купить ${ask:.2f} | продавали ${median:.2f}"

        extra = ""
        if dip.low:
            vs_low = dip.below_low_pct(median)
            where = (
                f"на {vs_low:.0f}% ниже него" if vs_low >= 0.1
                else f"на {-vs_low:.0f}% выше него" if vs_low <= -0.1
                else "ровно на нём"
            )
            extra = (
                f"\n  минимум за {dip.history_days} дн. ${dip.low:.2f} — сейчас {where}"
                f"\n  цена менялась в {dip.activity_pct:.0f}% дней"
            )
        if per_week is not None:
            extra += f"\n  продаётся ≈{per_week:.0f} шт/нед"

        lines.append(
            f"{'🔻 ' if at_low else ''}<code>{html_module.escape(dip.market_hash_name)}</code>\n"
            f"  {head_price} | неделя ${dip.week:.2f} | месяц ${dip.month:.2f}{extra}\n"
            f"  дешевле нормы на {drop_pct:.0f}%, при возврате "
            f"{'+' if gain >= 0 else ''}{gain:.0f}% чистыми\n"
            f'  <a href="{dip.steam_url}">Открыть в Steam</a>'
        )

    # Остаток считаем от реально показанного, а не от пятнадцати: после
    # отсева живой проверкой показанных бывает меньше, и «…и ещё 30» под
    # списком из восьми строк просто врало.
    rest = len(found) - len(shown)
    if rest > 0:
        lines.append(
            f"<i>…и ещё {rest} кандидат(ов) — живой ценой не проверялись "
            f"(проверяем первые {DIPS_VERIFY_LIMIT}). Подними порог, чтобы "
            f"список был короче.</i>"
        )

    for chunk in _chunk_lines(lines, sep="\n\n"):
        await send(chunk, parse_mode="HTML", disable_web_page_preview=True)


class LiveQuote(NamedTuple):
    """
    Ответ priceoverview целиком: заявка, медиана сделок, объём, возраст записи.

    ДВЕ ЦЕНЫ, И ПУТАТЬ ИХ НЕЛЬЗЯ — именно на этом /dips и врал.

      ask (lowest_price) — самая низкая ЗАЯВКА в стакане: сколько заплатишь
      прямо сейчас.

      median (median_price) — медиана СОСТОЯВШИХСЯ продаж за сутки: почём
      предмет реально уходил.

    Заявка по построению ниже медианы сделок на ширину стакана. Замер
    2026-08-28 на двадцати предметах дал медианное отношение 1.13 (см.
    RATIO_EXPLAINABLE_BIAS). А окна прайс-листа (last_24h/7d/30d) — тоже
    средние СДЕЛОК, то есть одна линейка с median и совсем другая с ask.

    Пока /dips сравнивал ask со средней за 30 дней, он выдавал ширину стакана
    за просадку: каждый предмет получал даром ~13% «скидки» ещё до всякого
    движения цены. Живой пример из отчёта: «минимум за 8 дн. $3.72» при «цена
    менялась в 0% дней» — то есть цена стояла на месте, — и рядом «сейчас
    $3.22, дешевле нормы на 31%». Отношение 3.72/3.22 = 1.155, ровно
    измеренный спред. Никакой просадки там не было.

    volume — ШТУК ЗА СУТКИ. Ноль означает «за сутки не продано ничего» (Steam
    просто не кладёт поле), None — «спросить не удалось». Разница
    принципиальная: ноль это худшая из возможных находок, а None — отсутствие
    сведений, и обходиться с ними одинаково нельзя.

    age_seconds — возраст записи. Нужен, потому что кэш цен живёт 12 часов, а
    слово «сейчас» в отчёте должно означать «сейчас».
    """

    ask: float
    median: float | None = None
    volume: int | None = None
    age_seconds: float = 0.0
    # Сколько секунд назад ИЗМЕРЕН ОБЪЁМ. Отдельно от age_seconds намеренно:
    # тот про возраст записи о ЦЕНЕ, а это разные величины и приезжают они
    # по-разному.
    #
    # Расходятся они постоянно. У priceoverview жёсткий лимит, и когда он под
    # кулдауном, цена берётся запасным путём из /render/ — а /render/ ОБЪЁМА
    # НЕ ОТДАЁТ. Тогда цена свежая, а объём остаётся прошлым замером
    # (storage переносит его вперёд вместе с моментом). Сколько ему часов,
    # до сих пор было не видно ни в отчёте, ни в логе.
    volume_age_seconds: float | None = None


def _order_links(cand) -> str:
    """
    Две ссылки на предмет: страница Steam и страница CSFloat.

    КУДА ИМЕННО ВЕДЁТ ССЫЛКА НА CSFLOAT — не мелочь. Ордер ставится на
    ПРЕДМЕТ, а не на лот, поэтому по умолчанию ведём на поиск по имени: там
    видно весь стакан и всю витрину, то есть ровно то, что нужно проверить
    перед заявкой. Ссылка на конкретный лот полезна отдельно — по ней видно
    цену продавца, от которой считается «ниже витрины на N%», — и она
    добавляется, только когда лот известен.

    Имя кодируем через quote(safe=""), иначе «|» и пробелы в
    market_hash_name ломают адрес.
    """
    name = quote(cand.market_hash_name, safe="")
    steam = f"https://steamcommunity.com/market/listings/730/{name}"
    csfloat = f"https://csfloat.com/search?market_hash_name={name}"
    parts = [f'<a href="{steam}">Steam</a>', f'<a href="{csfloat}">CSFloat</a>']
    if cand.listing_id and not getattr(cand, "listing_sold", False):
        parts.append(f'<a href="https://csfloat.com/item/{cand.listing_id}">лот</a>')
    return " · ".join(parts)


def _volume_age(entry: dict, now: float) -> float | None:
    """Сколько секунд назад измерен объём в этой записи. None — объёма нет."""
    if not entry or entry.get("volume") is None:
        return None
    measured = entry.get("volume_at") or entry.get("updated_at") or 0
    return max(0.0, now - measured) if measured else None


async def _live_prices_for(
    chat_id: int, names: list[str], *, max_age: float | None = None,
    need_volume: bool = False, budget: int | None = None,
    snapshot_ok: bool = False,
) -> dict[str, LiveQuote]:
    """
    Живая цена Steam по списку имён — сколько получится в рамках бюджета.

    max_age — насколько старой может быть запись из кэша, чтобы сойти за
    живую. None — брать любую, как было. Для /dips параметр обязателен: кэш
    цен живёт 12 часов, а вопрос команды — «дёшево ли ПРЯМО СЕЙЧАС», и
    полусуточная запись на него не отвечает. Записи старше max_age считаются
    промахом и перезапрашиваются.

    need_volume — «запись без объёма продаж мне не годится, спроси заново».

    Зачем отдельный флаг. Запись с ценой, но без объёма — это НЕ ответ Steam,
    а след того, что спросить не удалось: цену тогда взяли запасным путём из
    листингов, а объём брать было неоткуда (см. LiveQuote.volume и
    STEAM_PRICE_NO_VOLUME_TTL_SECONDS в storage). Такая запись проходила как
    полноценная, потому что цена в ней есть, — и перезапроса не случалось
    НИКОГДА, до самого истечения её срока.

    Наружу это выглядело тупиком: /orders раз за разом отказывал всем восьми
    кандидатам с «объём продаж неизвестен», а бот при этом даже не пробовал
    его узнать. Тем, кому объём нужен для решения, теперь такая запись
    честно считается промахом.

    Молча возвращает то, что удалось: при забаненном priceoverview это пустой
    словарь, и находки уйдут с пометкой «оценка». Отказываться от них целиком
    нельзя — кандидаты найдены, просто подтвердить их нечем.
    """
    if not names:
        return {}
    now = time.time()
    cached = await get_steam_prices_batch(names)

    out: dict[str, LiveQuote] = {}
    stale = 0
    # Записи с ценой, но без объёма: запасной вариант на случай, если
    # перезапросить не выйдет.
    incomplete_quotes: dict[str, LiveQuote] = {}
    for name, entry in cached.items():
        if not entry.get("price"):
            continue
        age = now - entry.get("updated_at", 0)
        if max_age is not None and age > max_age:
            stale += 1
            continue
        if (need_volume and entry.get("volume") is None
                and age < STEAM_VOLUME_RETRY_SECONDS):
            # Спрашивали только что, а объёма Steam так и не дал (цена пришла
            # из /render/, там его нет). Повтор принёс бы то же самое: Sticker
            # Slab | WARNING (Foil) 2026-11-07 перезапрашивался на каждом
            # /orders, дважды за минуту, отнимая очередь Steam у остальных.
            out[name] = LiveQuote(entry["price"], entry.get("median"), None, age, None)
            continue
        if need_volume and entry.get("volume") is None:
            # Откладываем, но НЕ выбрасываем: если спросить заново не выйдет
            # (у priceoverview кулдаун жёсткий и пул его не обходит — см.
            # pricing.get_steam_market_price_retrying), неполная запись всё
            # равно лучше пустоты. Кандидат тогда останется и честно скажет,
            # что объём неизвестен, вместо того чтобы молча пропасть.
            incomplete_quotes[name] = LiveQuote(
                entry["price"], entry.get("median"), None, age, None,
            )
            continue
        out[name] = LiveQuote(
            entry["price"], entry.get("median"), entry.get("volume"), age,
            _volume_age(entry, now),
        )

    # КОТИРОВКИ ИЗ ФАЙЛА. Когда адрес бота у Steam в бане, живых ответов нет,
    # и единственные свежие цены — те, что сняли снаружи и переслали файлом
    # (steam_snapshot.parse_quotes). Это тот же ответ priceoverview, только
    # снятый не с Render. Берём их, пока они не старше max_age; без max_age
    # (то есть «любой возраст») файл не подставляем — это решает вызывающий.
    # Только по просьбе (snapshot_ok): /dips своё окно в полчаса не меняет.
    if snapshot_ok and max_age is not None:
        snap = await steam_snapshot.latest()
        if snap is not None and (snap.quotes or snap.prices):
            for name in names:
                if name in out:
                    continue
                quote = snap.quote(name, now)
                if quote is None and math.isinf(max_age) and snap.price_cents(name):
                    # /fresh без: нет котировки — берём цену основного снимка,
                    # какой бы старой она ни была (медиану за сутки он не знает).
                    quote = (snap.price_cents(name), None, snap.age_hours(now) * 3600)
                if quote is None or quote[2] > max_age:
                    continue
                sold = snap.volume(name, now)
                out[name] = LiveQuote(
                    quote[0] / 100,
                    quote[1] / 100 if quote[1] else None,
                    sold[0] if sold else None,
                    quote[2],
                    sold[1] if sold else None,
                )

    # budget — сколько живых запросов разрешено этому вызову. Умолчание общее
    # (STEAM_LIVE_BUDGET), но у проверки финалистов /orders своя цена вопроса:
    # там каждый запрос решает, ставить ли настоящие деньги, и восьми мало.
    misses = [n for n in names if n not in out][:budget or STEAM_LIVE_BUDGET]
    if stale:
        log.info(
            "живые цены: %d записей старше %.0f мин — перезапрашиваю",
            stale, (max_age or 0) / 60,
        )
    if incomplete_quotes:
        log.info(
            "живые цены: %d записей с ценой, но без объёма продаж — "
            "спрашиваю заново, объём нужен для решения",
            len(incomplete_quotes),
        )
    if not misses:
        out.update(incomplete_quotes)
        return out

    semaphore = asyncio.Semaphore(pricing.PRICE_CONCURRENCY)

    async def one(session, name):
        async with semaphore:
            try:
                live = await get_steam_market_price_retrying(session, name)
            except Exception:
                return name, None
            if live and live.lowest:
                await set_steam_price(name, live.lowest, live.volume, live.median)
                if live.volume is not None:
                    return name, LiveQuote(
                        live.lowest, live.median, live.volume, 0.0, 0.0
                    )
                # Цена свежая, а объёма в ответе нет — так бывает всегда, когда
                # priceoverview под кулдауном и цену взяли из /render/.
                # set_steam_price только что перенёс вперёд прошлый замер;
                # поднимаем его обратно ВМЕСТЕ С ВОЗРАСТОМ, иначе объём,
                # который мы уже знаем, до решения просто не доезжает.
                stored = await get_steam_price_entry(name) or {}
                return name, LiveQuote(
                    live.lowest, live.median, stored.get("volume"), 0.0,
                    _volume_age(stored, time.time()),
                )
            return name, None

    async with aiohttp.ClientSession(headers={"User-Agent": "Mozilla/5.0"}) as session:
        for name, quote in await asyncio.gather(*(one(session, n) for n in misses)):
            if quote:
                out[name] = quote

    # Кого спросить не удалось — отдаём тем, что было. Неполный ответ хуже
    # полного, но лучше молчания: решение примет вызывающий, а не этот кэш.
    unanswered = 0
    for name, quote in incomplete_quotes.items():
        if name not in out:
            out[name] = quote
            unanswered += 1
    if unanswered:
        log.info(
            "живые цены: у %d предмет(ов) объём спросить не вышло — отдаю "
            "цену без объёма",
            unanswered,
        )
    return out


async def dips_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """
    /dips [просадка%] [минут] — предметы дешевле своей месячной нормы.

    Единственная часть бота, которой не нужны ни прокси, ни лимиты Steam:
    отбор идёт по уже скачанному прайс-листу, локально, по всем 32 тысячам
    предметов разом. Живой запрос тратится только на верхушку.
    """
    chat_id = update.effective_chat.id

    if context.args and context.args[0].lower() in _OFF_WORDS:
        await set_dips_setting(chat_id, "interval", None)
        _reschedule_dips_job(context.application.job_queue, chat_id, None)
        await update.message.reply_text(
            "⏹ Автопрогон /dips выключен. Порог просадки сохранён.\n"
            "Включить обратно: /dips - 60 (раз в час)\n"
            "Разовый прогон работает как раньше: просто /dips"
        )
        return

    if context.args:
        try:
            saved = await _apply_dips_args(chat_id, context.args)
        except ValueError as e:
            await update.message.reply_text(str(e))
            return
        _reschedule_dips_job(context.application.job_queue, chat_id, saved["interval"])
    else:
        saved = await get_dips_settings(chat_id)

    min_drop = saved["min_drop"] if saved["min_drop"] is not None else DIPS_DEFAULT_DROP
    min_vol = (
        saved["min_volume"] if saved["min_volume"] is not None
        else dips.DEFAULT_MIN_WEEK_VOLUME
    )
    schedule = (
        f"автопрогон раз в {saved['interval']:g} мин"
        if saved["interval"] else "автопрогон выключен"
    )
    liquidity = (
        "Фильтр ликвидности выключен — покажу и то, что почти не торгуется."
        if not min_vol
        else f"Только то, что продаётся от {min_vol:g} шт/нед "
             f"(объём Steam за сутки × 7 — оценка по одному дню)."
    )
    await update.message.reply_text(
        f"Ищу предметы дешевле месячной нормы от {min_drop:g}%, {schedule}.\n"
        f"{liquidity}\n"
        f"Просадка проверяется по ЖИВОЙ цене, а не по средней за сутки.\n"
        f"Свежие просадки: неделя должна держаться у месяца, иначе это не "
        f"просадка, а падение.\n"
        f"StatTrak и наклейки не участвуют.\n\n"
        f"Формат: /dips <просадка%> [минут] [шт/нед]\n"
        f"Пример: /dips 30 60 10 — просадка от 30%, раз в час, от 10 продаж в неделю"
    )
    await _run_dips_scan(update.message.reply_text, chat_id, saved)


class MarketsUnavailable(Exception):
    """Цены площадок не собрались. Текст уходит пользователю как есть."""


async def _fresh_steam_prices(session) -> dict[str, float]:
    """
    Цены Steam ТОЛЬКО из суточного окна прайс-листа.

    Раньше здесь был get_csgotrader_prices, который берёт самое свежее
    непустое окно с откатом на недельное, месячное и даже квартальное. Живой
    прогон 2026-08-29 показал, чем это кончается: из 32077 цен только 17678
    были суточными, а 14399 — старше, вплоть до 90 дней. Именно они и давали
    «находки» вида

        Sticker Slab | Lucky (Gold): оценка $49.99, Steam на самом деле $16.30
        Sticker Slab | m0NESY (Gold): оценка $87.21, Steam на самом деле $30.95

    Отношение 2-3x, ровно то, которое мы месяц считали дефектом единиц. Это не
    единицы — это скины, подешевевшие за квартал, с ценником трёхмесячной
    давности. Каждый такой предмет выглядит огромной скидкой и съедает бюджет
    живых проверок.

    Отсекать по возрасту окна правильнее, чем по величине скидки: предмет без
    единой продажи за сутки всё равно не перепродать, то есть находкой он быть
    не может по определению. Заодно та же логика, что и в арбитраже
    (ARB_PRICE_WINDOW) — раньше два канала мерили цену по-разному.
    """
    details = await get_csgotrader_price_details(session)
    if not details:
        return {}
    fresh = {
        name: price.windows[ARB_PRICE_WINDOW]
        for name, price in details.items()
        if ARB_PRICE_WINDOW in price.windows
    }
    log.info(
        "markets: цен с суточным окном %d из %d (остальные старше и в отбор не идут)",
        len(fresh), len(details),
    )
    return fresh


class PriceSources(NamedTuple):
    """
    Что собрали для сравнения. Именованной структурой, а не кортежем из шести
    штук: у половины полей тип dict, и перепутать их местами при распаковке
    было бы нечем поймать.
    """

    source: str                              # чем подписать результат
    steam: dict[str, float]                  # цена Steam по предмету
    by_market: dict[str, dict[str, float]]   # площадка -> {предмет: цена}
    counts: dict[str, int]                   # сколько лотов, если известно
    venues: dict[str, tuple[str, float]]     # предмет -> (где купить, почём)
    note: str                                # что сказать пользователю про источник


def _cheapest_named_venue(
    by_market: dict[str, dict[str, float]],
) -> dict[str, tuple[str, float]]:
    """
    Самая дешёвая ИМЕНОВАННАЯ площадка по каждому предмету.

    Нужно, когда основной источник цену знает, а площадку не называет. «Дешевле
    на 48%» без ответа на вопрос «дешевле где» — не находка, а ребус: пойти и
    купить по ней нельзя.
    """
    best: dict[str, tuple[str, float]] = {}
    for market, prices in by_market.items():
        for name, price in prices.items():
            current = best.get(name)
            if current is None or price < current[1]:
                best[name] = (market, price)
    return best


async def _collect_market_prices(session, max_age: float | None = None):
    """
    Цены площадок и Steam для сравнения: (источник, цены Steam, по площадкам, лотов).

    Основной источник — SIH: один запрос отдаёт весь каталог, причём цена
    покупки и цена Steam лежат в ОДНОЙ записи. Это не мелочь. Раньше два числа
    приходили из двух разных мест и сшивались у нас, и на проде они разошлись
    на 97% предметов с устойчивым отношением 2.3-2.7x — то есть кто-то из двоих
    считал в других единицах, а понять кто, имея только их спор, было нечем.
    Когда оба числа считает одна сторона, такого расхождения не может быть
    по построению.

    csgotrader — запасной путь, и берётся он всегда, когда SIH не ответил, а
    не только когда ключа нет.

    Разница принципиальная, и первая версия на ней ошиблась. Условие было «если
    ключ ЗАДАН — идём в SIH», а на проде ключ оказался задан и при этом
    нерабочий. Худший из возможных случаев: запасной путь отключён, замены нет,
    и /markets просто перестал работать — хотя csgotrader всё это время был
    исправен (проверено /pricecheck: медиана ×1.13 против живого Steam, то есть
    ровно ширина стакана).

    Правильное условие — «если SIH РАБОТАЕТ». Новый источник, который не
    отвечает, не должен уносить с собой старый, который отвечает.
    """
    if sih_client.enabled():
        try:
            items = await sih_client.fetch_items(session, max_age=max_age)
            steam_prices, by_market, counts = sih_client.split_by_market(items)

            if steam_prices:
                log.info(
                    "markets: источник SIH — %d предметов, с ценой Steam %d, площадок %d",
                    len(items), len(steam_prices), len(by_market),
                )
                return PriceSources(
                    "SIH", steam_prices, by_market, counts,
                    _cheapest_named_venue(by_market), "",
                )

            # Цены Steam в get-items нет — но каталог площадок пришёл, и он
            # ценнее того, что было: 28 площадок против восьми, плюс число
            # лотов. Берём цену Steam из прайс-листа.
            #
            # Это та самая сшивка двух источников, которой я избегал. Тогда
            # избегать было правильно: сшивка и породила расхождение 2.3-2.7x,
            # а разрешить его было нечем. Сейчас нечего опасаться — прайс-лист
            # проверен живым Steam (/pricecheck, медиана x1.13 = ширина
            # стакана), то есть известно, что он не врёт.
            fallback = await _fresh_steam_prices(session)
            if fallback:
                log.info(
                    "markets: SIH дал %d предметов на %d площадках без цены Steam — "
                    "беру её из прайс-листа",
                    len(items), len(by_market),
                )
                # Подсказка «где купить». SIH площадку не называет, и без неё
                # находка бесполезна: цену видно, а идти некуда. Берём
                # ближайшего кандидата из именованных площадок csgotrader —
                # они всё равно уже скачаны.
                named = await market_prices.load_markets(session)
                venues = _cheapest_named_venue(named)
                with_stock = sum(1 for c in counts.values() if c)
                # Поля показываем, только если знаем их: на попадании в кэш
                # last_fields не обновляется, и пустые скобки в сообщении
                # выглядели бы как «полей нет вовсе».
                fields = ", ".join(sorted(sih_client.last_fields))
                shape = f" (поля: {fields})" if fields else ""
                # Насколько каталог живой — вопрос открытый, и ответ на него
                # копится сам: сравниваем каждый новый ответ с предыдущим.
                fresh = sih_client.last_refresh
                freshness = f"\nСвежесть: {fresh.describe()}." if fresh else ""
                return PriceSources(
                    "SIH + прайс-лист", fallback, by_market, counts, venues,
                    f"\u2139\ufe0f SIH отдал {len(items)} предметов, из них с лотами в "
                    f"наличии {with_stock}. Цену Steam он не отдаёт{shape}, "
                    f"поэтому она берётся из прайс-листа.\n"
                    f"Площадку SIH тоже не называет — «где купить» ниже это "
                    f"подсказка по данным csgotrader, проверяй на месте."
                    + freshness,
                )
            raise sih_client.SihError(
                f"отдал {len(items)} предметов без цены Steam, а прайс-лист не скачался"
            )
        except (sih_client.SihError, aiohttp.ClientError, asyncio.TimeoutError) as e:
            log.warning("markets: SIH недоступен (%s), беру csgotrader", e)
            # Причину НЕ обрезаем до первой строки. Обрезали — и ровно та
            # диагностика, ради которой сообщение писалось (какие поля пришли
            # вместо цены Steam), не доехала до чата.
            note = (
                f"⚠️ SIH недоступен: {e}\n\n"
                "Цены взяты из csgotrader.\n"
                "Проверить ключ: /start → Прайс-лист → Проверить ключ SIH"
            )
    else:
        note = ""

    steam_prices = await _fresh_steam_prices(session)
    if not steam_prices:
        raise MarketsUnavailable("Прайс-лист Steam не скачался — сравнивать не с чем.")
    by_market = await market_prices.load_markets(session)
    if not by_market:
        raise MarketsUnavailable(
            "Ни один файл площадок не открылся. Похоже, состав файлов на "
            "prices.csgotrader.app изменился."
        )
    return PriceSources(
        "csgotrader", steam_prices, by_market, {},
        _cheapest_named_venue(by_market), note,
    )


MARKETS_JOB_PREFIX = "markets_scan_"


async def _apply_markets_args(chat_id: int, args) -> dict:
    """
    Разобрать «/markets 30 50 60» и сохранить. Возвращает настройки целиком.

    Позиционные аргументы, а не именованные, потому что порядок тут
    естественный: сначала «насколько дешевле», потом «насколько редкий», потом
    «как часто смотреть». Пропустить средний можно прочерком: /markets 30 - 60.

    Значения СОХРАНЯЮТСЯ, а не действуют на один раз. Раньше первый аргумент
    был разовой заменой порога, но с появлением интервала это стало
    непоследовательно: расписание разовым быть не может, а держать два разных
    правила в одной команде — верный способ запутаться в собственной команде.
    """
    def number(raw: str, what: str) -> float | None:
        if raw in ("-", "*", "_"):
            return None
        try:
            return float(raw.replace("%", "").replace(",", "."))
        except ValueError:
            raise ValueError(
                f"{raw!r} — не число ({what}).\n"
                "Формат: /markets <спред%> [макс лотов] [минут между прогонами]\n"
                "Пример: /markets 30 50 60. Пропустить значение — прочерком: /markets 30 - 60"
            )

    discount = number(args[0], "спред в процентах")
    if discount is not None:
        if discount <= 0:
            raise ValueError("Спред должен быть больше нуля.")
        await set_market_setting(chat_id, "min_discount", discount)

    if len(args) >= 2:
        max_count = number(args[1], "максимум лотов")
        if max_count is not None:
            if max_count < 1:
                # Ноль лотов не пропустит ничего: get-items отдаёт только то,
                # что продаётся, там у всех минимум один.
                raise ValueError("Максимум лотов должен быть от 1. Убрать фильтр: /markets 30 -")
            await set_market_setting(chat_id, "max_count", max_count)
        else:
            await set_market_setting(chat_id, "max_count", None)

    if len(args) >= 3:
        minutes = number(args[2], "минуты между прогонами")
        if minutes is not None and minutes <= 0:
            minutes = None  # 0 — понятный способ сказать «выключить»
        # Нижняя граница — минута, и она про здравый смысл, а не про политику:
        # расписание считается в минутах, меньше единицы просто не бывает.
        #
        # Раньше здесь стоял запрет на всё меньше десяти минут, обоснованный
        # тем, что «каталог обновляется раз в час». Число было взято от
        # csgotrader и к SIH отношения не имело, то есть я запрещал
        # пользователю то, что решил за него на выдуманном основании. У SIH
        # прогон стоит ОДНОГО запроса — шестьдесят в час это пустяк, а если
        # лимит есть, он вернёт 429 с retryAfter, который мы обрабатываем.
        #
        # Настоящая цена частых прогонов — проверка у Steam. Про неё и надо
        # предупреждать (см. _markets_interval_note), а не запрещать.
        if minutes is not None and minutes < 1:
            raise ValueError("Интервал считается в минутах, меньше одной не бывает.")
        await set_market_setting(chat_id, "interval", minutes)

    return await get_market_settings(chat_id)


def _markets_interval_note(interval_minutes) -> str:
    """
    Чем обернётся частый автопрогон. Предупреждение, а не запрет.

    Дорог не SIH — у него прогон стоит одного запроса. Дорога проверка
    находок живой ценой Steam: она идёт через priceoverview, у которого лимит
    заметно жёстче, чем у остальных эндпоинтов, и который от перебора уходит
    в кулдаун с удвоением. Сказать об этом надо, решать — пользователю.
    """
    if not interval_minutes or interval_minutes >= 15:
        return ""
    per_hour = 60 / interval_minutes
    return (
        f"⚠️ {per_hour:.0f} прогонов в час. Сам SIH это выдержит — там один "
        f"запрос на прогон. А вот проверка находок идёт живыми запросами к "
        f"Steam (до {STEAM_LIVE_BUDGET} за прогон), и priceoverview от частых "
        f"обращений уходит в кулдаун с удвоением.\n"
        f"Если начнут приходить находки с «продаж в Steam: ?» — значит "
        f"проверять их стало нечем, и интервал стоит поднять."
    )


def _reschedule_markets_job(job_queue, chat_id: int, interval_minutes) -> None:
    """Пересоздать джобу автопрогона под новый интервал (None — выключить)."""
    if job_queue is None:
        return
    for job in job_queue.get_jobs_by_name(f"{MARKETS_JOB_PREFIX}{chat_id}"):
        job.schedule_removal()
    if not interval_minutes:
        return
    job_queue.run_once(
        markets_scan_job,
        when=interval_minutes * 60,
        data={"chat_id": chat_id},
        name=f"{MARKETS_JOB_PREFIX}{chat_id}",
    )


async def markets_scan_job(context: ContextTypes.DEFAULT_TYPE):
    """
    Автопрогон /markets. Присылает только НОВЫЕ находки.

    Без отсева повторов регулярный прогон превращается в спам: каталог
    обновляется примерно раз в час, и те же двадцать предметов приходили бы
    снова и снова. Ключ дедупликации тот же, что у вотчлиста.
    """
    chat_id = context.job.data["chat_id"]
    settings = await get_market_settings(chat_id)

    async def send(text, **kwargs):
        return await context.bot.send_message(chat_id=chat_id, text=text, **kwargs)

    try:
        if settings["interval"]:
            await _run_markets_scan(send, chat_id, settings, quiet=True)
    except Exception:
        log.exception("markets: непредвиденная ошибка автопрогона chat_id=%s", chat_id)
    finally:
        fresh = await get_market_settings(chat_id)
        _reschedule_markets_job(context.job_queue, chat_id, fresh["interval"])


# Пометка к цене Steam: откуда она взялась. Живая проверка знака не требует —
# это норма; пометки нужны там, где число хуже, чем кажется.
_PRICE_SOURCE_MARK = {
    "live": "",
    "cache": " <i>(из кэша)</i>",
    "estimate": " <i>(оценка)</i>",
}


# Последняя записанная в лог форма ответа источника: набор полей и порядок
# величины каталога. Нужна, чтобы не повторять пояснение без нужды.
_last_source_shape: tuple | None = None


def _log_source_shape(sources) -> None:
    """
    Коротко — всегда, подробно — только когда форма ответа изменилась.

    Автопрогон раз в минуту писал в журнал одно и то же пояснение на четыреста
    символов. Полезное в нём — состав полей и порядок числа предметов, а они
    меняются раз в неделю; всё остальное повторялось сорок раз подряд и
    прятало настоящие сообщения.
    """
    global _last_source_shape

    fresh = sih_client.last_refresh
    log.info(
        "markets: источник %s, предметов %d%s",
        sources.source,
        len(sources.counts) or len(sources.steam),
        f", свежесть {fresh.changed_pct:.1f}% за {fresh.age_seconds / 60:.0f} мин" if fresh else "",
    )

    shape = (tuple(sorted(sih_client.last_fields)), len(sources.by_market))
    if shape != _last_source_shape:
        _last_source_shape = shape
        log.info("markets: форма ответа источника — %s", sources.note.replace("\n", " "))


def _markets_offer_key(offer) -> str:
    """
    Ключ находки для отсева повторов.

    Цену округляем до цента и включаем в ключ: тот же предмет, подешевевший
    ещё на доллар, — это новая новость, а не повтор старой.
    """
    return f"mk:{offer.market}:{offer.market_hash_name}:{offer.market_price:.2f}"


async def _run_markets_scan(send, chat_id: int, saved: dict, *, quiet: bool = False) -> None:
    """
    Собрать и показать находки. Общая часть команды и автопрогона.

    Обёртка вокруг _markets_scan_body с замком «уже идёт»: тело длинное и с
    несколькими выходами, а замок обязан сниматься при любом из них.
    """
    if chat_id in _markets_running:
        log.info("markets: прогон для chat_id=%s уже идёт, пропускаю", chat_id)
        if not quiet:
            await send("Прогон /markets уже идёт, дождись его окончания.")
        return
    _markets_running.add(chat_id)
    try:
        await _markets_scan_body(send, chat_id, saved, quiet=quiet)
    finally:
        _markets_running.discard(chat_id)


async def _markets_scan_body(send, chat_id: int, saved: dict, *, quiet: bool = False) -> None:
    """
    send — куда писать: reply_text для команды, обёртка над send_message для
    джобы. quiet — не сообщать о пустом результате и отсеивать уже присланное;
    у автопрогона иначе получился бы поток «ничего не нашлось» раз в час и
    один и тот же список находок по кругу.
    """
    def setting(key, default):
        return saved[key] if saved[key] is not None else default

    threshold = setting("min_discount", MARKETS_DEFAULT_DISCOUNT)
    min_volume = int(setting("min_volume", MARKETS_MIN_VOLUME))
    max_discount = setting("max_discount", market_prices.MAX_SANE_DISCOUNT_PCT)
    min_profit = setting("min_profit", market_prices.MIN_NET_PROFIT)
    min_item_price = setting("min_price", market_prices.MIN_MARKET_PRICE)
    max_count = saved.get("max_count")

    async with aiohttp.ClientSession(headers={"User-Agent": "Mozilla/5.0"}) as session:
        # Кэш не должен жить дольше, чем пауза между прогонами: иначе при
        # автопрогоне раз в десять минут пять прогонов из шести вернули бы
        # одни и те же числа, и делали бы вид, что проверили.
        interval = saved.get("interval")
        max_age = interval * 60 if interval else None
        try:
            sources = await _collect_market_prices(session, max_age=max_age)
        except (sih_client.SihError, MarketsUnavailable) as e:
            await send(f"⚠️ {e}")
            return
        except (aiohttp.ClientError, asyncio.TimeoutError) as e:
            # Сетевую ошибку ловим отдельно от отказа источника: молча упасть
            # в обработчик PTB значит оставить человека вообще без ответа.
            log.warning("markets: источник цен недоступен: %s", e)
            await send(
                f"⚠️ Не достучался до источника цен ({type(e).__name__}). "
                "Попробуй ещё раз через минуту."
            )
            return
        if sources.note:
            # В автопрогоне это сообщение не нужно: оно описывает УСТРОЙСТВО
            # источника, а не находки, и от прогона к прогону не меняется.
            # Раз в минуту оно превращается в спам, за которым теряются
            # настоящие уведомления.
            if quiet:
                # В лог — короткой строкой. Полное пояснение в четыреста
                # символов раз в минуту забивает журнал так же, как забивало
                # чат: за сорока одинаковыми абзацами не видно ничего
                # другого. Само пояснение пишется отдельно и только когда
                # меняется (см. _log_source_shape).
                _log_source_shape(sources)
            else:
                await send(sources.note)

        available = list(sources.by_market)
        found: list = []
        for market, prices in sources.by_market.items():
            found.extend(
                market_prices.compare(
                    sources.steam, prices, market,
                    min_discount_pct=threshold,
                    max_discount_pct=max_discount,
                    min_price=min_item_price,
                    min_net_profit=min_profit,
                    fee_multiplier=STEAM_FEE_MULTIPLIER,
                )
            )
        for offer in found:
            offer.listing_count = sources.counts.get(offer.market_hash_name)
            # Подсказку вешаем только там, где источник площадку не назвал —
            # иначе она дублировала бы уже известное имя.
            if offer.market not in sources.by_market or len(sources.by_market) == 1:
                offer.venue_hint = sources.venues.get(offer.market_hash_name)

    # Сколько лотов на площадке — это ликвидность на стороне ПОКУПКИ, и её
    # стоит показать до того, как человек пойдёт покупать: скидка на
    # единственном экземпляре живёт минуты.
    if sources.counts:
        no_stock = sum(1 for o in found if o.listing_count == 0)
        if no_stock:
            found = [o for o in found if o.listing_count != 0]
            log.info("markets: отброшено %d находок без лотов в наличии", no_stock)

        # Потолок по числу лотов. Сотни экземпляров означают ходовой товар, где
        # разрыв цен обычно либо дефект данных, либо исчезнет раньше, чем до
        # него дойдут руки. Фильтр НЕ трогает находки с неизвестным
        # количеством: «не знаем» и «слишком много» — разные вещи, и путать их
        # значит молча выбросить всё, что пришло не от SIH.
        if max_count:
            too_many = [
                o for o in found
                if o.listing_count is not None and o.listing_count > max_count
            ]
            if too_many:
                found = [o for o in found if o not in too_many]
                log.info(
                    "markets: отброшено %d находок с лотами свыше %g",
                    len(too_many), max_count,
                )

    if not found:
        # Площадок у SIH под три десятка — перечислять все значит утопить
        # смысл сообщения в списке названий.
        shown = ", ".join(sorted(available)[:8])
        if len(available) > 8:
            shown += f" и ещё {len(available) - 8}"
        if not quiet:
            await send(
                f"Проверил площадки ({shown}) — дешевле Steam на {threshold:g}% "
                "ничего нет. Попробуй порог ниже."
            )
        return

    found.sort(key=lambda o: o.discount_pct, reverse=True)

    # Проверка у Steam. Прайс-лист даёт ОЦЕНКУ, и на копеечных и редких
    # позициях она врёт особенно сильно — на проде при пороге 20% верхушка
    # списка была со скидками 90-95%, которых не существует. Заодно только так
    # и узнаётся ликвидность: объёма продаж в прайс-листе нет вовсе.
    before = len(found)
    found, rejected, unavailable = await _verify_markets_against_steam(
        found[:MARKETS_VERIFY_LIMIT], threshold, min_volume
    )
    if not found:
        if quiet:
            log.info(
                "markets: автопрогон — из %d кандидатов не подтвердился никто "
                "(отбраковано %d, не проверено %d)", before, rejected, unavailable,
            )
            return
        if unavailable and not rejected:
            # Ничего не проверено — значит и сказать про находки нечего.
            # Заявлять "это были расхождения в прайс-листах" тут нельзя: мы их
            # не опровергли, мы до них не дошли.
            # Кто именно отказал — принципиально. Пул мёртвых прокси и
            # рейт-лимит Steam лечатся совершенно по-разному, а раньше оба
            # случая назывались «Steam ограничил доступ», и это отправляло
            # искать поломку не там.
            if STEAM_POOL.all_dead():
                reason = f"прокси не пропускают запросы: {STEAM_POOL.failure_hint()}"
                advice = "Пока прокси не заработают, сверять цены не с чем."
            else:
                reason = "Steam ограничил доступ"
                advice = "Попробуй через несколько минут — адреса освободятся."
            await send(
                f"Кандидатов {before}, но проверить цены у Steam не удалось "
                f"({unavailable} из {min(before, MARKETS_VERIFY_LIMIT)} запросов не прошли — "
                f"{reason}). Это НЕ значит, что находок нет: их просто "
                f"не с чем было сверить.\n\n{advice}"
            )
        else:
            await send(
                f"Кандидатов было {before}. Проверено у Steam: {rejected} отбраковано"
                + (f", {unavailable} не удалось проверить" if unavailable else "")
                + ".\nНи одна находка не подтвердилась живой ценой — значит это были "
                "расхождения в прайс-листах, а не выгода."
            )
        return
    if quiet:
        keys = [_markets_offer_key(o) for o in found]
        fresh = await filter_new_offers(chat_id, keys)
        found = [o for o, is_new in zip(found, fresh) if is_new]
        if not found:
            log.info("markets: все находки уже присылались, молчу")
            return
        await mark_offers_sent(chat_id, [_markets_offer_key(o) for o in found])

    # Порядок: сначала подтверждённые живым Steam, потом из кэша, потом
    # непроверенные. Внутри каждой группы — по величине скидки.
    #
    # Просто по скидке сортировать нельзя: у непроверенных цена Steam взята из
    # прайс-листа, и на редких позициях она завышена сильнее всего. Такие
    # находки заняли бы верх списка именно потому, что им меньше всего можно
    # верить.
    _ORDER = {"live": 0, "cache": 1, "estimate": 2}
    found.sort(key=lambda o: (_ORDER.get(o.price_source, 3), -o.discount_pct))

    live_count = sum(1 for o in found if o.price_source == "live")
    cache_count = sum(1 for o in found if o.price_source == "cache")
    # Состояние проверки — в шапку, а не между строк.
    #
    # Раньше сообщение говорило только «найдено N», и при забаненном
    # priceoverview это читалось как «проверено N», хотя живьём не проверялось
    # ничего: все числа приходили из кэша. Уверенный список, по которому идут
    # покупать, обязан честно говорить, чем он подтверждён.
    if live_count == len(found):
        checked = "все цены Steam проверены живьём только что"
    elif live_count:
        checked = (
            f"живьём проверено {live_count} из {len(found)}, "
            f"остальные — из кэша прошлых проверок"
        )
    elif cache_count:
        checked = (
            "⚠️ живьём сейчас НЕ проверена ни одна: цены из кэша прошлых "
            "проверок. Steam на кулдауне или прокси не пропускают запросы — "
            "см. /start → Состояние"
        )
    else:
        checked = "⚠️ цены не подтверждены живым Steam — это оценка из прайс-листа"

    lines = [
        f"🏪 Дешевле Steam — найдено {len(found)}\n"
        f"<i>Источник: {sources.source}. {checked}.\n"
        f"Это лучшее предложение по предмету, а не конкретный лот: проверяй на "
        f"площадке перед покупкой. «Чистыми» — за вычетом комиссии Steam "
        f"~{(1 - STEAM_FEE_MULTIPLIER) * 100:.0f}%.</i>"
    ]
    for o in found[:15]:
        net = o.net_after_fee(STEAM_FEE_MULTIPLIER)
        # Число лотов знает только SIH. Пишем строку, лишь когда оно есть, —
        # «лотов: ?» рядом с реальными числами читается как сбой, а не как
        # «этот источник такого не отдаёт».
        stock = ""
        if o.listing_count:
            stock = f" | лотов: {o.listing_count}"
            # Единственный экземпляр с большой скидкой — классический выброс:
            # либо ошибка в цене, либо протухшая запись. Сорок девять штук по
            # той же цене случайностью быть не могут, один — запросто.
            if o.listing_count == 1:
                stock += " ⚠️"
        where = ""
        if o.venue_hint:
            venue, venue_price = o.venue_hint
            where = (
                f"\n  где искать: {html_module.escape(venue)} ${venue_price:.2f} "
                f"<i>(подсказка, не проверено)</i>"
            )
        lines.append(
            f"<code>{html_module.escape(o.market_hash_name)}</code>\n"
            f"  {html_module.escape(o.market)} ${o.market_price:.2f} | "
            f"Steam ${o.steam_price:.2f}{_PRICE_SOURCE_MARK.get(o.price_source, '')} | "
            f"дешевле на {o.discount_pct:.1f}%\n"
            f"  чистыми при перепродаже: {'+' if net >= 0 else '-'}${abs(net):.2f}"
            f" | продаж в Steam за сутки: {o.steam_volume if o.steam_volume is not None else '?'}"
            f"{stock}{where}\n"
            f'  <a href="{o.steam_url}">Проверить в Steam</a>'
        )
    if any(o.listing_count == 1 for o in found[:15]):
        lines.append(
            "<i>⚠️ — лот в единственном экземпляре. Большая скидка на одном "
            "экземпляре чаще означает ошибку в цене или протухшую запись, "
            "чем настоящую находку.</i>"
        )

    for chunk in _chunk_lines(lines, sep="\n\n"):
        await send(chunk, parse_mode="HTML", disable_web_page_preview=True)


async def markets(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """
    /markets [спред%] [макс лотов] [минут] — сравнить Steam с площадками.

    Отдельный от CSFloat канал арбитража, и главное его свойство — охват. Весь
    каталог приходит одним запросом, поэтому сравнивается он целиком, а не
    выборка лотов, и вопрос «почему только тысяча предметов» тут не возникает.

    Цена — лучшее предложение по предмету, а не конкретный лот: ни флоата, ни
    наклеек, ни прямой ссылки на лот. Зато есть count — сколько экземпляров
    выставлено, и это единственный доступный признак «находка живая или
    протухшая».

    Аргументы позиционные и сохраняются: /markets 30 50 60 — спред от 30%,
    не больше 50 лотов, автопрогон раз в час. Пропустить средний — прочерком.
    """
    chat_id = update.effective_chat.id

    # Выключение автопрогона — и БЕЗ разового прогона следом: «выключи» и
    # «а теперь просканируй» это противоположные намерения, и делать второе
    # в ответ на первое было бы сюрпризом.
    if context.args and context.args[0].lower() in _OFF_WORDS:
        await set_market_setting(chat_id, "interval", None)
        _reschedule_markets_job(context.application.job_queue, chat_id, None)
        await update.message.reply_text(
            "⏹ Автопрогон /markets выключен. Пороги сохранены.\n"
            "Включить обратно: /markets - - 60 (раз в час)\n"
            "Разовый прогон работает как раньше: просто /markets"
        )
        return

    if context.args:
        try:
            saved = await _apply_markets_args(chat_id, context.args)
        except ValueError as e:
            await update.message.reply_text(str(e))
            return
        _reschedule_markets_job(context.application.job_queue, chat_id, saved["interval"])
    else:
        saved = await get_market_settings(chat_id)

    def setting(key, default):
        return saved[key] if saved[key] is not None else default

    threshold = setting("min_discount", MARKETS_DEFAULT_DISCOUNT)
    max_discount = setting("max_discount", market_prices.MAX_SANE_DISCOUNT_PCT)
    min_profit = setting("min_profit", market_prices.MIN_NET_PROFIT)
    min_volume = int(setting("min_volume", MARKETS_MIN_VOLUME))

    limits = [
        f"спред от {threshold:g}% до {max_discount:g}%",
        f"прибыль от ${min_profit:g}",
        f"продаж в Steam от {min_volume} за сутки",
    ]
    if saved["max_count"]:
        limits.append(f"не больше {saved['max_count']:g} лотов на площадке")
    limits.append(
        f"автопрогон раз в {saved['interval']:g} мин"
        if saved["interval"] else "автопрогон выключен"
    )
    header = (
        f"Сравниваю Steam с площадками ({'SIH' if sih_client.enabled() else 'csgotrader'}).\n"
        + ",\n".join(limits)
        + ".\n\nФормат: /markets <спред%> [макс лотов] [минут между прогонами]"
    )
    warning = _markets_interval_note(saved["interval"])
    if warning:
        header += "\n\n" + warning
    await update.message.reply_text(header)

    await _run_markets_scan(update.message.reply_text, chat_id, saved)


async def arbreset(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """/arbreset — старое имя, живёт как алиас. Смысл — в /setarb сброс."""
    await _arb_reset(update)


async def _arb_reset(update):
    """
    Снять кулдаун CSFloat вручную и показать, с чем мы к нему ходим.

    Кулдаун при блокировке по IP длинный (3 ч) и переживает передеплой, поэтому
    без ручного сброса нельзя проверить, помогла ли правка запроса: ждёшь не
    результат правки, а истечение таймера, который к ней отношения не имеет.

    Отдельной функцией от команды, потому что зовётся из трёх мест: старого
    /arbreset, подкоманды /setarb сброс и кнопки в разделе «Состояние».
    """
    cooldown = csfloat_client.cooldown_remaining()
    await csfloat_client.reset_cooldown()
    # Арбитраж упирается в ДВА независимых кулдауна: CSFloat (сбор лотов) и
    # Steam-область pricing (проверка цены живым priceoverview). Сбрасывать
    # только первый бессмысленно — прогон соберёт лоты и снова не подтвердит ни
    # одного кандидата, что 2026-08-27 и выглядело как «фикс не помог».
    price_cooldown = await steam_reset_cooldown("pricing")
    was = f"был {cooldown / 60:.0f} мин" if cooldown > 0 else "кулдауна и не было"
    lines = [
        f"✅ Кулдаун CSFloat сброшен ({was}).",
        f"✅ Кулдаун проверки цен Steam сброшен ("
        + (f"был {price_cooldown / 60:.0f} мин" if price_cooldown > 0 else "кулдауна и не было")
        + ").",
        f"Ключ: {csfloat_client.key_fingerprint()}",
        f"User-Agent: {csfloat_client.CSFLOAT_USER_AGENT}",
        f"Маршрут: {csfloat_client.route_description()}",
    ]
    # Сброс кулдауна не добавляет квоты. Если в прошлый раз остаток был нулевой,
    # а окно ещё не сбросилось, то /arbnow сразу упрётся в тот же 429 — лучше
    # сказать это здесь, чем дать потыкать вслепую.
    budget = csfloat_client.budget_description()
    if budget:
        lines.append(f"Квота в прошлый замер: {budget}")
    lines.append(price_ruler.describe().capitalize())
    lines.append("")
    lines.append("Проверить прямо сейчас: /arbnow")
    await update.message.reply_text("\n".join(lines))


# Как область кулдауна называется для человека. В коде это "listings" и
# "pricing", и в сообщении такое ничего не объясняет: надо, чтобы по названию
# было понятно, ЧТО именно перестало работать.
_SCOPE_NAMES = {
    "listings": "листинги — вотчлист, /scan, /scanall",
    "pricing": "цены — арбитраж, /dips, /markets",
    "inventory": "инвентарь — /inv",
    "history": "страница предмета — объём продаж и стабильность для /orders",
    "history_auth": "страница предмета с логином — объём продаж и стабильность для /orders",
    "history_api": "история продаж Steam — медиана за месяц, объём и стабильность для /orders",
    "history_api_cf": "история продаж Steam через воркер — то же для /orders, запасной маршрут",
}

# Приписка к сообщениям об отказе из-за кулдауна. Одной строкой и в одном
# месте, чтобы не разъезжалась по десятку текстов.
COOLDOWN_HINT = "Снять паузу вручную: /reset"


async def reset_cooldowns(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """
    /reset — снять все наши паузы после 429 и дать попробовать сразу.

    Зачем отдельная команда. Пауза после 429 растёт вдвое с каждым разом и
    упирается в шесть часов, живёт в Upstash и переживает передеплой. Снять её
    можно было только через /setarb сброс — то есть через команду настройки
    АРБИТРАЖА, — и она трогала лишь две области из трёх. Человек, которому бот
    только что ответил «Steam на кулдауне — ещё 16 мин», об этом способе
    догадаться не мог: в самом сообщении о нём не было ни слова.

    Честная оговорка вынесена в ответ команды, а не спрятана в докстринг:
    снимается НАША пауза, а не бан у Steam. Чужой бан снять нельзя, и если он
    ещё держится, следующий запрос его продлит, а пауза встанет заново и вдвое
    длиннее. Команда полезна там, где причина уже устранена — сменились прокси,
    прошло время, поправлен запрос, — а не как способ «отключить лимиты».
    """
    lines = ["🔓 Снимаю паузы после 429."]
    cleared = 0

    for scope in STEAM_SCOPES:
        was = await steam_reset_cooldown(scope)
        name = _SCOPE_NAMES.get(scope, scope)
        if was > 0:
            cleared += 1
            lines.append(f"• Steam, {name}: было {was / 60:.0f} мин — снято")
        else:
            lines.append(f"• Steam, {name}: паузы и не было")

    if csfloat_client.csfloat_enabled():
        cf = csfloat_client.cooldown_remaining()
        await csfloat_client.reset_cooldown()
        if cf > 0:
            cleared += 1
            lines.append(f"• CSFloat: было {cf / 60:.0f} мин — снято")
        else:
            lines.append("• CSFloat: паузы и не было")

    lines.append("")
    if cleared:
        lines.append(
            "⚠️ Снята НАША пауза, а не бан у Steam — чужой бан снять нельзя. "
            "Если он ещё держится, следующий запрос получит 429 и продлит его, "
            "а пауза встанет заново и вдвое длиннее."
        )
    else:
        lines.append("Снимать было нечего — всё и так свободно.")

    if STEAM_POOL.enabled():
        lines.append(f"Прокси для Steam: {STEAM_POOL.describe()}")
    budget = csfloat_client.budget_description()
    if budget:
        # Сброс паузы квоты не добавляет: если окно CSFloat выбрано, /arbnow
        # упрётся в тот же 429 через секунду.
        lines.append(f"Квота CSFloat в прошлый замер: {budget}")
    lines.append("")
    lines.append("Проверить: /scan, /scanall, /arbnow")
    await update.message.reply_text("\n".join(lines))


# Сколько кандидатов доводить до стакана за один сухой прогон.
#
# Каждый стоит запроса к CSFloat (а кандидат из /dips — двух: сначала найти лот
# по имени, потом прочитать его стакан), а квота там 200 в час на ключ и её уже
# выбирает арбитраж. Десяток хватает, чтобы увидеть картину, и не ломает скан.
ORDERS_PROBE_LIMIT = envcfg.env_int("ORDERS_PROBE_LIMIT", 30)

# Сколько финалистов проверять живым запросом к Steam.
#
# Каждый такой запрос решает, ставить ли настоящие деньги, поэтому скупиться
# здесь неправильно — но и щедрость упирается в живое ограничение:
# priceoverview отвечает по одному предмету и банит за темп на часы. Двадцать
# пять — это верх того, что мы уже наблюдали без 429, и ровно столько же,
# сколько финалистов доходит до стакана.
ORDERS_STEAM_VERIFY_LIMIT = envcfg.env_int("ORDERS_STEAM_VERIFY_LIMIT", 25)

# Насколько свежим должен быть ответ Steam, чтобы считать цену подтверждённой.
#
# ТРИДЦАТЬ МИНУТ, А НЕ МИНУТА — и порог теперь заодно граница перезапроса.
#
# Раньше было так: кэш цен отдавал запись любой давности (живёт до 12 часов)
# и НЕ перезапрашивал её, а «подтверждённой» считалась только запись не
# старше минуты. Между двумя порогами предмет проваливался: настоящая цена
# Steam часовой давности лежала в кэше, бот её не обновлял и не верил ей —
# брал оценку из прайс-листа и помечал «🟡 оценка». А с появлением настоящих
# ордеров такой предмет и поставить нельзя. Попадали туда как раз самые
# ходовые: всё, что проверили прошлым прогоном или нашли просадки минутой
# раньше.
#
# Теперь записи старше порога перезапрашиваются, а моложе — честно считаются
# подтверждёнными: это настоящий ответ Steam, просто недавний. Полчаса — то
# же окно, что у /dips (DIPS_MAX_QUOTE_AGE), и до постановки по кнопке цена
# доживает не старше трёх четвертей часа.
ORDERS_STEAM_MAX_AGE = envcfg.env_float("ORDERS_STEAM_MAX_AGE_MIN", 30) * 60


def _orders_fresh_seconds(saved: dict) -> float:
    """
    Насколько старой может быть цена Steam, чтобы по ней ставить ордер.

    Умолчание — ORDERS_STEAM_MAX_AGE (полчаса: живой ответ Steam). Человек
    может растянуть окно командой /fresh: когда адрес бота у Steam в бане,
    свежих ответов нет, а файл котировок, снятый снаружи, есть. Потолок —
    срок годности цен снимка (steam_snapshot.MAX_AGE_HOURS).
    """
    hours = saved.get("fresh_hours")
    if hours == FRESH_UNLIMITED:
        return math.inf
    if not hours or hours <= 0:
        return ORDERS_STEAM_MAX_AGE
    return min(float(hours), steam_snapshot.MAX_AGE_HOURS) * 3600


# /fresh без — цена Steam годится любого возраста: живая, котировки из файла
# и цены основного снимка. Хранится как -1 в fresh_hours.
FRESH_UNLIMITED = -1
_FRESH_UNLIMITED_WORDS = {"без", "безлимит", "всегда", "любая", "inf", "∞", "unlimited"}


def _age_label(seconds: float) -> str:
    """«30 мин» / «3 ч» / «без срока» — для сообщений про окно свежести."""
    if math.isinf(seconds):
        return "без срока"
    if seconds < 5400:
        return f"{seconds / 60:.0f} мин"
    return f"{round(seconds / 3600, 1):g} ч"

# Насколько низко относительно витрины CSFloat заявка ещё имеет шанс.
#
# 0.5 значит «не ниже половины текущей цены продавца». Число взято не из
# замера, а как граница здравого смысла, и его видно в настройках: заявка на
# 20-30% ниже витрины дождётся того, кто спешит продать, а заявка в сто раз
# ниже — никого. Отказом это НЕ делается: лотерейный билет стоит дёшево и
# вреда не наносит, он лишь не должен стоять первой строкой отчёта.
ORDERS_MIN_REACH = envcfg.env_float("ORDERS_MIN_REACH", 0.5)

# С какого возраста замер объёма стоит упомянуть в отчёте. Это ПОКАЗ, а не
# фильтр: час выбран как «уже не сейчас», и ни одного кандидата он не
# отсеивает. Настоящий срок годности выведем из накопленных чисел.
ORDERS_VOLUME_NOTE_SECONDS = envcfg.env_float("ORDERS_VOLUME_NOTE", 3600.0)

# ГЛУБИНА ШИРОКОГО СКАНА. Считается от остатка квоты, а не задаётся числом.
#
# Арифметика, из которой всё следует. Квота CSFloat — 200 запросов в час НА
# КЛЮЧ, страница отдаёт максимум 50 лотов, между любыми двумя запросами общая
# пауза в секунду. Значит:
#
#     потолок за час      = 200 x 50 = 10 000 лотов
#     время на этот потолок = 200 x 1 с = 3.3 минуты
#
# Отсюда важный вывод, который стоит сказать прямо: сканировать ДОЛЬШЕ можно,
# но лотов от этого не прибавится. Пять или восемь минут — это те же 10 000
# лотов, просто медленнее. Ширина упирается в квоту, а не во время, и просьба
# «пусть идёт 5-8 минут» на деле означает «возьми столько, сколько квота
# вообще позволяет» — то есть около десяти тысяч лотов против прежних трёхсот.
#
# Поэтому цель не константа. Смотрим, сколько запросов ключу осталось в этом
# окне, вычитаем запас на проверку финалистов и тратим остальное. Так скан
# всегда настолько широк, насколько сегодня можно, и при этом не добивает
# окно до 429 (см. историю правки про x-ratelimit-remaining).
ORDERS_ARB_TARGET_MAX = envcfg.env_int("ORDERS_ARB_TARGET_MAX", 10000)

# Ниже этого скан не имеет смысла — проще честно сказать, что квоты нет.
ORDERS_ARB_TARGET_MIN = envcfg.env_int("ORDERS_ARB_TARGET_MIN", 300)

# Запас запросов, который скан НЕ трогает. Из него оплачивается вторая
# половина работы: стакан по каждому финалисту плюс поиск лота по имени для
# кандидатов из просадок. Без запаса глубокий скан съедал бы окно целиком и
# оставлял финалистов без стаканов — то есть менял бы качество на количество.
ORDERS_ARB_RESERVE = envcfg.env_int("ORDERS_ARB_RESERVE", 40)


def _quota_aware_target(
    desired: int, *, reserve: int, minimum: int, spent_on: str,
) -> tuple[int, str]:
    """
    Сколько лотов просить у широкого скана при нынешнем остатке квоты.

    Возвращает (цель, пояснение). Цель 0 — «не хватает даже на минимум»,
    вызывающий тогда честно пропускает скан вместо того, чтобы упереться в
    429 на первой же полосе.

    Общий для /orders и /arbnow. До этого квоту учитывал только /orders, а
    автоскан арбитража просил свои ARB_TARGET_LISTINGS всегда — 1500 лотов
    это 30 запросов, шесть прогонов в час, 180 из 200 доступных. То есть он
    выбирал окно почти целиком независимо от того, сколько там осталось, и
    при исчерпанной квоте честно шёл получать 429 на каждой полосе.

    ВАЖНО: это ограничение сверху, а не новый расход. Скан никогда не просит
    больше desired; он лишь перестаёт просить больше, чем есть.

    reserve — запросы, которые скан не трогает: из них оплачивается вторая
    половина работы (стаканы у ордеров, добор страницы по скидке и проверка
    живой ценой у арбитража).
    """
    left = csfloat_client.budget_remaining()
    if left is None:
        # Заголовков лимита ещё не видели (например, после рестарта). Берём
        # минимум: он заведомо безопасен и сам добудет заголовки.
        return min(desired, minimum), "остаток квоты пока неизвестен, беру минимум"

    affordable = max(0, left - reserve)
    target = min(desired, affordable * csfloat_client.MAX_LIMIT)
    if target < minimum:
        return 0, (
            f"ключу осталось {left} запрос(ов), из них {reserve} держим на "
            f"{spent_on} — на скан не хватает"
        )
    return target, (
        f"ключу осталось {left} запрос(ов), {reserve} держим на {spent_on}, "
        f"на скан трачу до {target // csfloat_client.MAX_LIMIT}"
    )


def _orders_scan_target() -> tuple[int, str]:
    """
    Сколько лотов просить у широкого скана сейчас. Возвращает (цель, пояснение).

    Цель 0 значит «квоты не хватает даже на минимум» — вызывающий тогда честно
    пропускает скан вместо того, чтобы упереться в 429 на первой же полосе.
    """
    return _quota_aware_target(
        ORDERS_ARB_TARGET_MAX, reserve=ORDERS_ARB_RESERVE,
        minimum=ORDERS_ARB_TARGET_MIN, spent_on="стаканы",
    )

# Сколько ждать широкий скан, прежде чем ответить без него.
#
# СТО ВОСЕМЬДЕСЯТ, А НЕ СОРОК ПЯТЬ. Прежние 45 секунд я взял не из замера, а
# из испуга: команда тогда молча висела на мёртвом шлюзе, и хотелось любого
# предела. Число вышло заведомо неверным — /arbnow на 1500 лотов честно идёт
# полторы минуты, то есть медленный, но РАБОТАЮЩИЙ скан этот таймаут рубил,
# и /orders списывал на сеть собственное нетерпение.
#
# Причины торопиться с тех пор ушли, каждая отдельной правкой: перебор
# ограничен восемью попытками на страницу, полоса садится на заведомо рабочий
# логин, прайс-лист греется ДО таймера, а при исчерпанной квоте скан вообще
# не начинается. Осталась одна задача — не оставить человека в тишине, если
# сеть повисла совсем.
#
# ШЕСТЬСОТ, А НЕ СТО ВОСЕМЬДЕСЯТ (правка про глубокий скан). Скан теперь
# тянет до десяти тысяч лотов — это до двухсот страниц по секунде на запрос,
# то есть около трёх с половиной минут чистого времени плюс поиск живого
# логина и подстановка цен. Сто восемьдесят рубили бы его на середине.
#
# ПРЕЖНЯЯ верхняя оценка честной работы: шесть страниц, на первой до восьми попыток
# найти живой логин, между любыми двумя запросами общая пауза в секунду,
# плюс подстановка цен и отбор. Это десятки секунд, не минуты. Сто
# восемьдесят оставляют запас втрое и всё ещё отвечают в обозримое время.
ORDERS_ARB_TIMEOUT = envcfg.env_float("ORDERS_ARB_TIMEOUT", 600.0)


class _OrderCandidate(NamedTuple):
    """Предмет, на который стоило бы поставить ордер. Цены в центах."""

    market_hash_name: str
    listing_id: str | None     # у находок /dips его нет, придётся искать
    steam_price_cents: int
    # ШТУК ЗА СУТКИ, ПРОДАННЫХ В STEAM. Не «сколько лежит на витрине».
    #
    # Различие стоит денег, и на нём уже споткнулись. У лотов CSFloat есть
    # reference.quantity — «сколько таких предметов на рынке», то есть ЗАПАС
    # на витрине CSFloat. Оно подставлялось в steam_volume как «грубая мера
    # ликвидности», а здесь умножалось на семь и сравнивалось с порогом
    # «продаётся 21 шт/нед». Запас и скорость продаж — разные величины, и
    # первая ничего не говорит про вторую: сто лотов могут висеть годами.
    volume_per_day: int | None
    spread_pct: float | None
    source: str                # откуда пришёл — арбитраж или просадки
    # Сошлись ли два независимых источника цены Steam (прайс-лист csgotrader и
    # справка CSFloat). None — сверить было не с чем.
    price_confirmed: bool | None = None
    # Самая низкая цена продавца на CSFloat, в центах. None — не смотрели.
    #
    # Нужна ровно для одного вопроса: исполнится ли наша заявка вообще.
    # Прогон 2026-09-16 выдал «ордер $1.02, Steam $102.62, прибыль 8653%,
    # перебиваем $1.01» — то есть мы становимся первыми в стакане, которым
    # никто не пользуется, на нож стоимостью в сотню. Заявка в сто раз ниже
    # рынка не исполнится никогда, а прибыль при этом считается настоящей и
    # уезжает на первую строку отчёта.
    csfloat_ask_cents: int | None = None
    # Цена подтверждена ЖИВЫМ запросом к Steam, а не взята из прайс-листа.
    #
    # Разница принципиальная и уже стоила ложной находки. Прайс-лист даёт
    # медиану СДЕЛОК за сутки, а ордер исполнится по низу стакана СЕЙЧАС —
    # это разные числа, и на тонком предмете они расходятся в разы. Прогон
    # 2026-09-16 показал «прибыль 163%» при верхнем чужом ордере $9.00:
    # оценка была из прайс-листа, а рынок думал иначе.
    steam_verified: bool = False
    # Сколько секунд назад Steam назвал эту цену (только у подтверждённых).
    steam_age_seconds: float | None = None
    # Нижний лот в Steam, если цену срезала медиана сделок (см.
    # buy_orders.steam_sale_cents). None — срезать не пришлось.
    steam_ask_cents: int | None = None
    # Сколько секунд назад измерен объём продаж. None — объёма нет вовсе.
    #
    # Показывается в отчёте НАМЕРЕННО без всякой политики срока годности.
    # Сначала надо увидеть на живых прогонах, насколько объёмы на самом деле
    # устаревают и как сильно меняются, — и только потом решать, с какого
    # возраста считать их негодными. Придумывать TTL из головы значит
    # выбрасывать рабочие данные или доверять протухшим, наугад.
    volume_age_seconds: float | None = None
    # Средняя цена продаж за месяц из прайс-листа, в центах. Нужна для
    # проверки «история сходится с ценой» (buy_orders.HISTORY_RATIO_MIN/MAX):
    # ровные средние ничего не стоят, если сама цена из них выбивается.
    month_avg_cents: int | None = None
    # listing_id — номер уже ПРОДАННОГО лота из истории продаж: по нему
    # читается стакан, когда поиск лотов закрыт (см.
    # csfloat_client.recent_sale_listing_id). Цены витрины у такого
    # кандидата нет, и ссылку «лот» показывать незачем — он продан.
    listing_sold: bool = False
    # СДЕЛКИ STEAM СО СТРАНИЦЫ ПРЕДМЕТА (steam_history) — см. _with_history.
    # Продано за последние 7 дней: настоящий недельный объём, а не суточный ×7.
    sold_week: int | None = None
    # История сделок прочитана — тогда стабильность считается по ней, а не по
    # средним прайс-листа.
    history: bool = False
    # Разброс медиан сделок по четырём неделям, %. None при history=True —
    # была неделя без продаж.
    history_spread_pct: float | None = None
    # Медианы сделок по неделям в долларах, от последней к ранним, — для
    # отчёта. Пусто, если график не в долларах.
    history_weeks_usd: tuple = ()
    # Цену Steam срезала медиана сделок за НЕДЕЛЮ (а не за сутки).
    steam_cut_by_week: bool = False
    # Цена витрины CSFloat (csfloat_ask_cents) — из прайс-листа csgotrader, а
    # не из живого поиска (см. csfloat_prices): ей несколько часов, и отчёт
    # должен это говорить.
    ask_from_list: bool = False
    # Порядок внутри своего источника. None — по цене Steam, дороже вперёд;
    # источник по ценам CSFloat ставит сюда ожидаемую прибыль в центах.
    rank: float | None = None
    # Объём продаж — из файла снимка, а не от живого Steam: с адресов
    # дата-центров Steam объём не отдаёт (см. steam_snapshot).
    volume_from_snapshot: bool = False
    # МЕДИАНА СДЕЛОК STEAM ЗА 30 ДНЕЙ, в центах (см. _with_month_median): цена
    # Steam для расчёта не выше неё. None — медианы нет, и план не строится.
    month_median_cents: int | None = None
    # Сколько секунд назад медиана измерена и откуда — из файла снимка или со
    # страницы предмета.
    month_median_age_seconds: float | None = None
    month_median_from_snapshot: bool = False
    # Медианы сделок нет — это месячная цена из прайс-листа (доля окна
    # last_30d, см. pricing.pricelist_month_cents).
    month_median_from_pricelist: bool = False
    # Цену Steam срезала медиана за МЕСЯЦ: нижний лот был выше неё.
    steam_cut_by_month: bool = False


def _with_snapshot_volume(c: _OrderCandidate, snapshot) -> _OrderCandidate:
    """
    Продажи за сутки из снимка — только тем, кому живой Steam объёма не дал.

    Живой ответ и сделки со страницы предмета всегда главнее: они свежее, а
    файл привозит то, что Steam отдал снаружи (см. steam_snapshot).
    """
    if snapshot is None or c.volume_per_day is not None or c.sold_week is not None:
        return c
    known = snapshot.volume(c.market_hash_name)
    if known is None:
        return c
    sold, age = known
    return c._replace(volume_per_day=sold, volume_age_seconds=age, volume_from_snapshot=True)


def _known_month_median(name: str, snapshot, now: float | None = None,
                        pricelist: dict | None = None) -> tuple[int, float | None] | None:
    """
    (месячная цена в центах, возраст или None) без запросов к Steam: медиана
    сделок из снимка или из истории продаж, уже прочитанной за последние часы,
    а нет её — месячная цена из прайс-листа (pricing.pricelist_month_cents).
    """
    known = snapshot.month_median(name, now) if snapshot is not None else None
    if known is None:
        known = steam_history.cached_month_median(name)
    if known is None:
        cents = pricing.pricelist_month_cents(pricelist, name)
        if cents:
            known = (cents, None)
    return known


def _medians_required(snapshot, now: float | None = None) -> bool:
    """
    Отсеивать ли на отборе тех, чья медиана за месяц неизвестна.

    Да — только когда в снимке медианы есть (значит, у остальных их нет), а
    ручка истории Steam на паузе после 429: тогда финалист без медианы
    получит отказ, и место в финале ему отдавать незачем. Ручка открыта —
    медиану финалисту даст она.
    """
    if steam_history.history_api_open() or snapshot is None:
        return False
    return any(snapshot.month_median(n, now) for n in snapshot.medians or ())


def _volumes_required(snapshot, limits: dict) -> bool:
    """
    Отсеивать ли на отборе тех, у кого объёма продаж нет в снимке.

    Объём живьём дают только priceoverview, страница предмета и ручка истории.
    Когда все три на паузе после 429, финалист без объёма в файле гарантированно
    получит «объём продаж неизвестен». 2026-11-09 так ушло 19 мест из 30: в
    файле объём есть у 16 тыс. предметов, а прайс-лист CSFloat — на 29 тыс.,
    и места в финале занимали те, кого в файле нет, пока 250 выгодных с
    объёмом в файле в финал не попали. Хоть одна ручка открыта — не отсеиваем.
    """
    if not limits.get("volume") or snapshot is None or not snapshot.volumes:
        return False
    if steam_cooldown_remaining(scope="pricing") <= 0 or STEAM_POOL.available():
        return False   # priceoverview открыт — прямо или через прокси
    if steam_cooldown_remaining(scope=steam_history.active_scope()) <= 0:
        return False
    return not steam_history.history_api_open()


def _with_month_median(c: _OrderCandidate, page, snapshot,
                       pricelist: dict | None = None) -> _OrderCandidate:
    """
    Цена Steam — не выше медианы сделок за 30 дней.

    Нижний лот бывает пиком: 2026-10-25 бот считал FAMAS | Bad Trip
    (Well-Worn) от $55.32 и показал прибыль 38%, а медиана 778 сделок за
    месяц была $51.39 — по ней прибыль ≈28%. Медианы за сутки и за неделю
    такой пик не срезают: на коротком окне он и есть весь рынок.

    Медиана — со страницы предмета, если её прочитали, иначе из снимка
    (steam_snapshot: с адреса Render страницу Steam не отдаёт), а нет и там —
    месячная цена из прайс-листа (pricing.pricelist_month_cents). Нет ничего —
    month_median_cents остаётся None, и buy_orders.plan откажет: не знаем, не
    пик ли перед нами.
    """
    median = age = None
    from_snapshot = from_pricelist = False
    if page is not None and page.has_history and page.history_usd:
        value = page.median(30)
        if value:
            median = int(round(value * 100))
            age = max(0.0, time.time() - page.fetched_at)
    if not median and snapshot is not None:
        known = snapshot.month_median(c.market_hash_name)
        if known is not None:
            (median, age), from_snapshot = known, True
    if not median:
        median = pricing.pricelist_month_cents(pricelist, c.market_hash_name)
        from_pricelist = bool(median)
    if not median:
        return c
    changes: dict = dict(month_median_cents=median, month_median_age_seconds=age,
                         month_median_from_snapshot=from_snapshot,
                         month_median_from_pricelist=from_pricelist)
    if median < c.steam_price_cents:
        changes.update(
            steam_ask_cents=c.steam_ask_cents or c.steam_price_cents,
            steam_price_cents=median,
            steam_cut_by_month=True,
        )
    return c._replace(**changes)


def _with_history(c: _OrderCandidate, page) -> _OrderCandidate:
    """
    Кандидат с объёмом и стабильностью по сделкам Steam (steam_history.ItemPage).

    Что меняется:
      • sold_week — продано за 7 дней; buy_orders.plan берёт его вместо
        суточного объёма ×7;
      • стабильность — разброс медиан сделок по четырём неделям вместо
        разброса средних прайс-листа: в средних одна продажа с дорогими
        наклейками задирает цену вдвое, медиана её не замечает;
      • средняя за месяц для сверки «история сходится с ценой» — медиана
        сделок за четыре недели; график не в долларах — сверки нет, сравнивать
        доллары не с чем;
      • цена Steam — не выше медианы сделок за неделю: одинокий нижний лот не
        должен поднимать потолок ордера (то же правило, что с медианой за
        сутки, см. buy_orders.steam_sale_cents).
    """
    if page is None or not page.has_history:
        return c
    changes: dict = dict(
        sold_week=page.sold(7),
        history=True,
        history_spread_pct=page.month_spread_pct(),
        month_avg_cents=None,
    )
    if page.history_usd:
        changes["history_weeks_usd"] = tuple(page.weekly_medians())
        month = page.median(28)
        if month:
            changes["month_avg_cents"] = int(round(month * 100))
        week = page.median(7)
        if week and c.steam_verified:
            week_cents = int(round(week * 100))
            if 0 < week_cents < c.steam_price_cents:
                changes["steam_ask_cents"] = c.steam_ask_cents or c.steam_price_cents
                changes["steam_price_cents"] = week_cents
                changes["steam_cut_by_week"] = True
    return c._replace(**changes)


async def _steam_histories(names: list[str]) -> dict:
    """
    Страницы предметов с историей сделок — для финалистов /orders.

    Страница из памяти годится, если она не старше ORDERS_STEAM_MAX_AGE: по
    ней же берётся цена. Получить свежую не вышло (пауза после 429) —
    берём и постарше, до steam_history.CACHE_SECONDS: цену из неё уже не
    возьмут (см. orders_cmd), а сделки за месяц за пару часов не меняются.

    Страницу Steam с адреса бота не отдаёт — тогда история продаж приходит
    ручкой нового рынка (steam_history.fetch_price_history): без нижнего лота,
    но с медианой сделок за месяц, без которой плана нет.
    """
    pages = {}
    for name in names:
        page = await steam_history.fetch(name, max_age=ORDERS_STEAM_MAX_AGE, history_api=True)
        if page is None:
            page = steam_history.cached(name, steam_history.CACHE_SECONDS)
        if page is not None:
            pages[name] = page
    waits = []
    wait = steam_cooldown_remaining(scope=steam_history.active_scope())
    if wait > 0:
        waits.append(f"страница предмета на паузе ещё {wait / 60:.0f} мин")
    wait = steam_history.history_api_wait()
    if wait > 0:
        waits.append(f"ручка истории на паузе ещё {wait / 60:.0f} мин")
    log.info(
        "orders: история сделок Steam прочитана у %d из %d финалист(ов) "
        "(со страницы %d, ручкой нового рынка %d)%s",
        len(pages), len(names),
        sum(1 for p in pages.values() if p.lowest_usd is not None),
        sum(1 for p in pages.values() if p.lowest_usd is None and p.has_history),
        f", {', '.join(waits)}" if waits else "",
    )
    return pages


def _quote_from_page(page) -> LiveQuote | None:
    """Живая цена со страницы предмета — в том же виде, что из priceoverview."""
    if page is None or page.lowest_usd is None:
        return None
    age = max(0.0, time.time() - page.fetched_at)
    return LiveQuote(
        page.lowest_usd,
        page.median(1) if page.history_usd else None,
        page.sold(1),
        age,
        age if page.has_history else None,
    )


def _plan_inputs(cand: _OrderCandidate, limits: dict) -> dict:
    """
    Всё, что buy_orders.plan берёт у Steam и из настроек, — без стакана.

    Объём — продано за 7 дней по сделкам Steam, а если их не прочитали —
    суточный объём, переведённый в недельный тем же способом, что и /dips.
    Стабильность — по сделкам, если они есть (см. _with_history).
    """
    weekly = cand.sold_week
    volume_label = None
    if weekly is None and cand.volume_per_day is not None:
        weekly = cand.volume_per_day * 7
        # Недельный объём здесь — суточный ×7, и отказ должен это говорить:
        # «продаётся 0 шт/нед» про предмет, который просто не покупали
        # последние сутки, — неправда.
        volume_label = (
            "за последние сутки в Steam ни одной продажи, а сделок за неделю "
            "Steam не отдал"
            if cand.volume_per_day == 0 else
            f"за сутки в Steam продано {cand.volume_per_day} шт (≈{weekly} шт/нед, "
            "сделок за неделю Steam не отдал)"
        )
    inputs = dict(
        steam_price_cents=cand.steam_price_cents,
        volume_per_week=weekly,
        volume_label=volume_label,
        spread_pct=cand.spread_pct,
        min_profit_pct=limits["profit"],
        min_volume_per_week=limits["volume"],
        max_order_usd=limits["high"],
        max_spread_pct=limits["stability"],
        require_spread=True,
        month_avg_cents=cand.month_avg_cents,
        # Цену уже срезал _with_month_median; без медианы — отказ.
        month_median_cents=cand.month_median_cents,
        require_month_median=True,
    )
    if cand.history:
        inputs.update(
            spread_pct=cand.history_spread_pct,
            spread_basis="медианы сделок Steam по неделям",
            unknown_spread_reason=buy_orders.HISTORY_GAP,
            month_label="медиана сделок Steam за 4 недели",
        )
    return inputs


async def _order_candidates_from_arb(
    chat_id: int,
) -> tuple[list[_OrderCandidate], int]:
    """
    Кандидаты из широкого скана CSFloat — те же, что идут в /arbnow.

    Прогон тяжёлый: тридцать запросов к CSFloat при квоте 200 в час, которую
    уже выбирает автоскан арбитража. Поэтому сначала смотрим, есть ли вообще
    куда идти: при мёртвом пуле и кулдауне скан не даст ничего, кроме минуты
    ожидания и сотни отказов в логе. 2026-09-15 так и вышло — шлюз отказывал
    целиком, а команда молча стояла.
    """
    cooldown = csfloat_client.cooldown_remaining()
    if cooldown > 0:
        raise CSFloatRateLimited(
            f"CSFloat на кулдауне ещё {cooldown / 60:.0f} мин — широкий скан "
            "(лоты, выставленные на CSFloat прямо сейчас) пропускаю; кандидаты "
            "будут из просадок и из прайс-листов"
        )

    # Пул НЕ проверяем: раньше здесь стоял отказ «все прокси недоступны», и он
    # не помогал (отказы приходят по одному, на старте пул выглядит полным), а
    # теперь ещё и мешал бы. Если прокси не пропускают, широкий скан уходит
    # прямым адресом сам — см. fetch_listings_page.

    # Хватит ли ключу бюджета на сам скан.
    #
    # Квота CSFloat — 200 запросов в час НА КЛЮЧ, и её почти целиком выбирает
    # автоскан арбитража: при ARB_TARGET_LISTINGS=1500 это 30 запросов за
    # прогон и 180 из 200 за час. Широкому скану ордеров остаётся 20, а нужно
    # ему столько страниц, сколько позволит остаток (см. _orders_scan_target).
    #
    # Раньше он всё равно шёл и получал 429 на каждой полосе. Это не просто
    # бесполезно — вредно: каждый отказ тоже считается запросом, то есть скан
    # добивал окно, из-за которого сам же и падал. И длилось это дольше
    # таймаута, так что человек видел «прокси не отвечают», хотя прокси были
    # ни при чём.
    target, why = _orders_scan_target()
    if target == 0:
        raise CSFloatRateLimited(
            f"{why}. Квота 200/час считается ПО КЛЮЧУ, и её выбирает автоскан "
            f"арбитража; чтобы освободить место под глубокий скан — реже "
            f"прогон или меньше ARB_TARGET_LISTINGS. "
            f"Замер: {csfloat_client.budget_description() or 'нет данных'}"
        )
    log.info("orders: глубина скана — %d лотов (%s)", target, why)

    settings = await get_arb_settings(chat_id)

    # min_discount=None значит «арбитраж в этом чате выключен» (см. /arb выкл),
    # и сюда это значение приходит наравне с числом. Без проверки оно улетало
    # прямо в вычитание и роняло всю команду: «unsupported operand type(s)
    # for -: NoneType and float». В /arbnow такая проверка есть и стоит первой
    # строкой, а здесь её не было — прогон просто не доходил до этого места,
    # пока широкий скан падал раньше.
    #
    # Отсутствие порога здесь не беда, а норма. Ордерам скидка лота на CSFloat
    # не нужна вовсе: цену ордера считает buy_orders от цены Steam и целевой
    # прибыли. Порог арбитража служит лишь предварительным ситом, и когда его
    # нет — сита нет, кандидатов отбирают пороги ордеров.
    min_discount = settings["min_discount"]
    prefilter_pct = (
        0.0 if min_discount is None
        else max(0.0, min_discount - ARB_PREFILTER_MARGIN_PCT)
    )

    listings = await csfloat_client.fetch_market_wide(
        target=target, sort_by=ARB_SORT_BY,
        min_price=settings["min_price"], max_price=settings["max_price"],
    )
    log.info("orders: широкий скан принёс %d лотов", len(listings))
    await _fill_steam_prices(listings)
    # Стабильность цены за МЕСЯЦ — из прайс-листа по имени. Разброс на лоте
    # (steam_price_spread_pct) считается сутки против недели и для ордера
    # мал: см. pricing.SteamPrice.month_spread_pct.
    details = await get_csgotrader_price_details() or {}
    snapshot, _ = await steam_snapshot.current()
    spread_by_name = {
        l.market_hash_name: (
            details[l.market_hash_name].month_spread_pct
            if l.market_hash_name in details else None
        )
        for l in listings
    }
    # Сошлись ли прайс-лист и справка CSFloat — независимая проверка цены,
    # которая уже посчитана в _fill_steam_prices и до сих пор пропадала зря.
    confirmed_by_name = {
        l.market_hash_name: l.steam_price_confirmed for l in listings
    }
    offers = find_arbitrage_offers(
        listings,
        min_discount_pct=prefilter_pct,
        min_price=settings["min_price"], max_price=settings["max_price"],
        min_steam_volume=settings["min_volume"],
        sticker_max_markup_pct=settings["sticker_markup"],
    )
    def _month_avg(name: str) -> int | None:
        sp = details.get(name)
        avg = sp.windows.get("last_30d") if sp else None
        return int(round(avg * 100)) if avg else None

    offers = [o for o in offers if not buy_orders.is_case_or_key(o.market_hash_name)]
    return [
        _OrderCandidate(
            market_hash_name=o.market_hash_name,
            listing_id=o.listing_id,
            # Первая оценка — из снимка рынка Steam, если он есть: средняя
            # прайс-листа в среднем на треть выше самого дешёвого лота (см.
            # steam_snapshot). Живой Steam у финалистов всё равно её заменит.
            steam_price_cents=(
                (snapshot.price_cents(o.market_hash_name) if snapshot else None)
                or int(round((o.steam_price or 0) * 100))
            ),
            # Объём НЕ берём: у лотов CSFloat в steam_volume лежит
            # reference.quantity — запас на витрине, а не продажи в Steam (см.
            # _OrderCandidate.volume_per_day). Настоящий объём спросим у Steam
            # по короткому списку финалистов, в orders_cmd.
            volume_per_day=None,
            spread_pct=spread_by_name.get(o.market_hash_name),
            source="арбитраж",
            csfloat_ask_cents=int(round(o.csfloat_price * 100)),
            price_confirmed=confirmed_by_name.get(o.market_hash_name),
            month_avg_cents=_month_avg(o.market_hash_name),
        )
        for o in offers
    ], len(listings)


async def _order_candidates_from_dips(
    chat_id: int, *, skip: set[str] = frozenset(), limits: dict | None = None,
) -> list[_OrderCandidate]:
    """
    Кандидаты из /dips — предметы, просевшие ниже своей нормы.

    Лота на CSFloat у них нет: просадка считается по Steam. Поэтому listing_id
    оставляем пустым, а искать его будем только для тех, кто дошёл до стакана —
    иначе один прогон съел бы сотню запросов на предметы, которые всё равно
    отсеются по ликвидности.
    """
    saved = await get_dips_settings(chat_id)
    details = await get_csgotrader_price_details()
    if not details:
        return []

    def _setting(key, default=None):
        value = saved.get(key)
        return default if value is None else value

    found, _dropped = dips.find_dips(
        details,
        min_drop_pct=_setting("min_drop", DIPS_DEFAULT_DROP),
        min_price=_setting("min_price", dips.MIN_PRICE),
        max_price=saved.get("max_price"),
    )
    # До живых цен: на предмет с ордером запрос к Steam тратить незачем.
    found = [d for d in found if d.market_hash_name not in skip
             and not buy_orders.is_case_or_key(d.market_hash_name)]
    # Steam объём не отдаёт — без объёма в снимке просадка всё равно получит
    # отказ, а живой запрос цены на неё потрачен (см. _volumes_required).
    snapshot, _ = await steam_snapshot.current()
    if limits is not None and _volumes_required(snapshot, limits):
        before = len(found)
        found = [d for d in found if snapshot.volume(d.market_hash_name) is not None]
        if before != len(found):
            log.info("orders: просадки — %d из %d без объёма в снимке при закрытом "
                     "Steam, не беру", before - len(found), before)
    if not found:
        return []

    names = [d.market_hash_name for d in found[:ORDERS_PROBE_LIMIT * 2]]
    # need_volume: без объёма продаж buy_orders.plan откажет по любому
    # кандидату, так что неполная запись в кэше здесь бесполезна — лучше
    # потратить запрос и спросить.
    quotes = await _live_prices_for(
        chat_id, names, max_age=DIPS_MAX_QUOTE_AGE, need_volume=True
    )

    out: list[_OrderCandidate] = []
    for dip in found[:ORDERS_PROBE_LIMIT * 2]:
        quote = quotes.get(dip.market_hash_name)
        if quote is None or not quote.ask:
            continue
        found_price = details.get(dip.market_hash_name)
        out.append(_OrderCandidate(
            market_hash_name=dip.market_hash_name,
            listing_id=None,
            # Продавать будем в Steam по низу стакана, но не дороже медианы
            # сделок — одинокий завышенный лот не цена (см.
            # buy_orders.steam_sale_cents).
            steam_price_cents=(
                buy_orders.steam_sale_cents(quote.ask, quote.median)
                or int(round(quote.ask * 100))
            ),
            # Здесь объём настоящий: штук за сутки от Steam priceoverview.
            volume_per_day=quote.volume,
            spread_pct=getattr(found_price, "month_spread_pct", None),
            source="просадка",
            month_avg_cents=(
                int(round(found_price.windows["last_30d"] * 100))
                if found_price is not None and found_price.windows.get("last_30d")
                else None
            ),
        ))
    return out


def _stability_line(spread) -> str:
    """Строка про месячную стабильность цены для /setorders."""
    return (
        f"цена за месяц гуляет не больше <b>{spread:g}%</b> (разброс средних "
        "за сутки, неделю и месяц)"
    )


def _volume_line(volume) -> str:
    """
    Строка про порог ликвидности — с прямым предупреждением, когда он снят.

    Ноль здесь не «ещё один фильтр послабее», а снятая защита: бот начинает
    считать ордера по предметам, ликвидность которых НЕ ПОДТВЕРЖДЕНА. Разница
    существенная — выйти из неликвида потом будет не у кого, — и подавать её
    одним безобидным «0 шт/нед» нечестно.
    """
    if volume and volume > 0:
        return f"продаётся от <b>{volume:g} шт/нед</b> 🟢 проверка ликвидности включена"
    return (
        "🔴 <b>проверка ликвидности ВЫКЛЮЧЕНА</b> (порог 0)\n"
        "  ⚠️ ордера считаются и по предметам с неизвестным объёмом продаж — "
        "выйти из такого потом может быть не у кого. Вернуть: "
        "<code>/setorders - 21 - -</code>"
    )


# Сколько предметов каталога брать в проверку за один прогон.
#
# Больше не имеет смысла: каждый предмет стоит трёх запросов (живая цена
# Steam, поиск лота на CSFloat, чтение его стакана), и упирается это не в
# каталог, а в квоты обеих площадок.
ORDERS_CATALOG_BATCH = envcfg.env_int("ORDERS_CATALOG_BATCH", 30)


async def _order_candidates_from_catalog(
    chat_id: int, limits: dict, *, skip: set[str] = frozenset(),
) -> list[_OrderCandidate]:
    """
    Кандидаты из ВСЕГО каталога CS2 в заданной ценовой полосе.

    Почему это правильный источник для ордеров, а широкий скан лотов — нет.
    Ордер ставится на ПРЕДМЕТ (market_hash_name), а не на лот. Широкий скан
    отвечает на вопрос «что сейчас дёшево продаётся на CSFloat» — это вопрос
    арбитража, где покупают немедленно. Для ордера вопрос другой: «у каких
    предметов цена Steam такова, что выгодная заявка вообще возможна». На него
    отвечает прайс-лист csgotrader — весь каталог CS2 с ценовыми окнами, он у
    бота уже скачан и лежит на диске.

    Разница в цене вопроса огромная. Просмотреть всю полосу $1-$65 широким
    сканом — это десятки тысяч лотов, то есть часы при квоте 200 запросов в
    час. Просмотреть её по каталогу — ноль запросов и доли секунды, потому что
    отбор идёт локально. Сеть тратится только на ПРОВЕРКУ тех, кто отбор
    прошёл.

    Что отсеивается здесь, бесплатно:
      * вне ценовой полосы;
      * нет суточного окна — предмет сегодня не торговался вовсе, ставить на
        него заявку значит ждать неизвестно чего;
      * цена гуляет за месяц сильнее порога (разброс средних за сутки,
        неделю и месяц) или месячной истории нет вовсе — купить такой предмет
        под перепродажу через неделю значит гадать, почём продашь.

    Всё остальное — ликвидность и чужие ордера — требует живых запросов, и
    ими занимается общий конвейер /orders по короткому списку.

    ОБХОД С МЕТКОЙ. Живьём за прогон проверяются лишь десятки предметов, а в
    полосе их тысячи. Без метки каждый прогон разбирал бы одну и ту же
    верхушку, и до остальных очередь не дошла бы никогда. Метка двигается по
    кругу: прогон за прогоном полоса обходится целиком.
    """
    details = await get_csgotrader_price_details()
    if not details:
        return []

    low, high = limits["low"], limits["high"]
    max_spread = limits["stability"]

    # Цена для полосы и первой оценки — из снимка рынка Steam, если он есть
    # и не старше суток-трёх (см. steam_snapshot). Средняя прайс-листа в
    # среднем на треть выше самого дешёвого лота, а у части предметов задрана
    # одной дорогой продажей вдвое: по ней в полосу $1-65 попадали скины,
    # которые на рынке стоят $20, и живая проверка тратилась на них зря.
    snapshot, _ = await steam_snapshot.current()
    # Как у отбора по ценам CSFloat: в снимке есть медианы за месяц, а ручка
    # истории Steam на паузе — без медианы предмет в финале получит отказ, и
    # место ему не отдаём.
    now = time.time()
    with_medians = _medians_required(snapshot, now)
    with_volumes = _volumes_required(snapshot, limits)

    band: list[tuple[str, float, float | None, float | None, float]] = []
    skipped_quiet = skipped_jumpy = skipped_young = skipped_mismatch = skipped_ordered = 0
    skipped_no_median = skipped_no_volume = 0
    from_snapshot = 0
    for name, sp in details.items():
        # Наличие суточного окна само по себе значит, что сделки сегодня были.
        # Это единственный признак ликвидности, доступный бесплатно.
        day = sp.windows.get("last_24h")
        if day is None:
            skipped_quiet += 1
            continue
        now_cents = snapshot.price_cents(name) if snapshot else None
        price = now_cents / 100 if now_cents else day
        if not (low <= price <= high):
            continue
        if name in skip:
            skipped_ordered += 1
            continue
        if buy_orders.is_case_or_key(name):
            continue
        # Стабильность за месяц, а не сутки против недели: ордер исполнится
        # через часы, а продать предмет в Steam можно будет лишь через неделю
        # защиты трейда (см. pricing.SteamPrice.month_spread_pct).
        spread = sp.month_spread_pct
        if spread is None:
            skipped_young += 1
            continue
        if spread > max_spread:
            skipped_jumpy += 1
            continue
        month_avg = sp.windows.get("last_30d")
        if now_cents and month_avg and not (
            buy_orders.HISTORY_RATIO_MIN <= price / month_avg <= buy_orders.HISTORY_RATIO_MAX
        ):
            # Средние ровные, но сама цена из них выбивается — значит, средние
            # описывают чужие дорогие (или дешёвые) сделки, а не этот рынок.
            skipped_mismatch += 1
            continue
        median = _known_month_median(name, snapshot, now, details)
        if median is None and with_medians:
            skipped_no_median += 1
            continue
        if with_volumes and snapshot.volume(name, now) is None:
            skipped_no_volume += 1
            continue
        from_snapshot += 1 if now_cents else 0
        # Цена для оценки — не выше медианы сделок за месяц (см.
        # _with_month_median); полосу и порядок обхода она не меняет.
        estimate = min(price, median[0] / 100) if median else price
        band.append((name, price, spread, month_avg, estimate))

    if not band:
        return []

    # Порядок постоянный — иначе метка обхода теряет смысл. Дороже вперёд: при
    # равной марже в процентах дорогой предмет даёт больше денег на ордер.
    band.sort(key=lambda row: -row[1])

    cursor = int(limits.get("cursor") or 0) % len(band)
    window = band[cursor:cursor + ORDERS_CATALOG_BATCH]
    if len(window) < ORDERS_CATALOG_BATCH:
        # Хвост полосы короче партии — добираем с начала, но не дальше метки:
        # при полосе меньше партии иначе те же предметы шли по второму кругу.
        window += band[:min(ORDERS_CATALOG_BATCH - len(window), cursor)]
    try:
        await set_order_setting(
            chat_id, "catalog_cursor", (cursor + len(window)) % len(band)
        )
    except RuntimeError as e:
        # Хранилище не дало прочитать настройки — метку не двигаем, а
        # кандидатов всё равно отдаём: прогон от этого не хуже, просто
        # следующий начнёт с того же места.
        log.warning("orders: метку обхода каталога не сохранил — %s", e)

    log.info(
        "orders: каталог — в полосе $%g-$%g подходят %d предмет(ов) "
        "(пропущено: %d без сделок за сутки, %d без истории за месяц, "
        "%d с ценой, гуляющей за месяц больше %g%%, %d с историей, не сходящейся с "
        "ценой, %d с уже стоящим ордером, %d без медианы за месяц в снимке, %d без "
        "объёма в снимке при закрытом Steam). Цена "
        "из снимка Steam у %d. Беру %d начиная с %d",
        low, high, len(band), skipped_quiet, skipped_young, skipped_jumpy,
        max_spread, skipped_mismatch, skipped_ordered, skipped_no_median,
        skipped_no_volume, from_snapshot,
        len(window), cursor,
    )

    return [
        _OrderCandidate(
            market_hash_name=name,
            listing_id=None,
            steam_price_cents=int(round(estimate * 100)),
            # Объём спросим живым Steam по короткому списку — в прайс-листе
            # его нет ни у одного источника.
            volume_per_day=None,
            spread_pct=spread,
            source="каталог",
            month_avg_cents=int(round(month_avg * 100)) if month_avg else None,
        )
        for name, price, spread, month_avg, estimate in window
    ]


# Сколько кандидатов брать из цен CSFloat за прогон.
ORDERS_CSFLOAT_BATCH = envcfg.env_int("ORDERS_CSFLOAT_BATCH", 30)
# Предмет, которому /orders отказал, источник по ценам CSFloat не предлагает
# снова столько часов: список ранжирован, и без паузы каждый прогон разбирал
# бы одну и ту же верхушку.
ORDERS_REFUSED_PAUSE_SECONDS = envcfg.env_int("ORDERS_REFUSED_PAUSE_H", 6) * 3600
_orders_refused_at: dict[str, float] = {}


async def _order_candidates_from_csfloat(
    chat_id: int, limits: dict, price_list, *, skip: set[str] = frozenset(),
) -> list[_OrderCandidate]:
    """
    Кандидаты по ценам CSFloat со всего рынка (csfloat_prices): предметы, где
    ордер на шаг выше верхнего чужого укладывается в потолок прибыли.

    Чем это лучше обхода каталога. Каталог выбирает предметы по одной цене
    Steam, вслепую к CSFloat, и в прогоне 2026-10-24 из пятнадцати прочитанных
    стаканов девять оказались «перебить можно только выше потолка». Здесь
    верхний ордер и нижний лот CSFloat известны по всему рынку заранее, и в
    финал идут те, у кого выгодный ордер вообще возможен.

    Фильтры Steam — те же, что у каталога: полоса цены, сделки за сутки,
    ровный месяц, история сходится с ценой. Порядок — по ожидаемой прибыли в
    долларах, а не в процентах: при лимите бюджета и числа ордеров пятьдесят
    центов прибыли с доллара занимают место так же, как семь долларов с
    восьми.
    """
    if price_list is None:
        return []
    details = await get_csgotrader_price_details()
    if not details:
        return []
    snapshot, _ = await steam_snapshot.current()
    low, high = limits["low"], limits["high"]
    max_spread = limits["stability"]
    cap = int(round(high * 100))
    now = time.time()
    # Снимок с медианами за месяц, а ручка истории Steam на паузе: кому
    # медианы нет, тот в финале получит отказ (buy_orders.UNKNOWN_MONTH_MEDIAN)
    # — место в финале ему не отдаём. Ручка открыта — медиану финалисту даст
    # она; снимок без медиан (старый файл) тоже никого не отсеивает.
    with_medians = _medians_required(snapshot, now)
    with_volumes = _volumes_required(snapshot, limits)

    picked = []
    skipped = dict(quiet=0, jumpy=0, mismatch=0, costly=0, far=0, recent=0, thin=0,
                   ordered=0, no_median=0, no_volume=0)
    for name, cf in price_list.prices.items():
        sp = details.get(name)
        if sp is None or (cf.top_cents is None and cf.low_cents is None):
            continue
        day = sp.windows.get("last_24h")
        if day is None:
            skipped["quiet"] += 1
            continue
        now_cents = snapshot.price_cents(name) if snapshot else None
        price = now_cents / 100 if now_cents else day
        if not (low <= price <= high):
            continue
        if name in skip:
            skipped["ordered"] += 1
            continue
        if buy_orders.is_case_or_key(name):
            continue
        spread = sp.month_spread_pct
        if spread is None or spread > max_spread:
            skipped["jumpy"] += 1
            continue
        month_avg = sp.windows.get("last_30d")
        if now_cents and month_avg and not (
            buy_orders.HISTORY_RATIO_MIN <= price / month_avg <= buy_orders.HISTORY_RATIO_MAX
        ):
            skipped["mismatch"] += 1
            continue
        median = _known_month_median(name, snapshot, now, details)
        if median is None and with_medians:
            skipped["no_median"] += 1
            continue
        steam_cents = int(round(price * 100))
        if median is not None:
            # Нижний лот бывает пиком — прибыль считаем не выше медианы
            # сделок за месяц (см. _with_month_median).
            steam_cents = min(steam_cents, median[0])
        ceiling = min(buy_orders.ceiling_for(steam_cents, limits["profit"]), cap)
        # Та же цена, что посчитает buy_orders.plan: на шаг выше верхнего, а
        # без ордеров — по потолку; дотянулись до витрины — по цене лота.
        order = (buy_orders.above(cf.top_cents) if cf.top_cents
                 else buy_orders.floor_valid(ceiling))
        if cf.low_cents and order >= cf.low_cents:
            order = min(order, max(buy_orders.at_least(cf.low_cents),
                                   buy_orders.above(cf.top_cents) if cf.top_cents else 0))
        if order < 1 or order > ceiling:
            skipped["costly"] += 1
            continue
        if cf.low_cents and order / cf.low_cents < ORDERS_MIN_REACH:
            skipped["far"] += 1
            continue
        refused_at = _orders_refused_at.get(name)
        if refused_at and now - refused_at < ORDERS_REFUSED_PAUSE_SECONDS:
            skipped["recent"] += 1
            continue
        # Продажи за сутки из снимка: заведомо малый объём — не тратим на
        # предмет ни места в финале, ни запросов к Steam и CSFloat.
        known = snapshot.volume(name, now) if snapshot else None
        if known is not None and known[0] * 7 < limits["volume"]:
            skipped["thin"] += 1
            continue
        if known is None and with_volumes:
            skipped["no_volume"] += 1
            continue
        gain = order * buy_orders.profit_pct_at(order, steam_cents) / 100
        picked.append((gain, name, steam_cents, spread, month_avg, cf, known))

    picked.sort(key=lambda row: -row[0])
    batch = picked[:ORDERS_CSFLOAT_BATCH]
    log.info(
        "orders: цены CSFloat (%s) — выгодный ордер возможен у %d предмет(ов) в "
        "полосе $%g-$%g (пропущено: %d без сделок за сутки, %d без ровного "
        "месяца, %d с историей не по цене, %d где верхний ордер выше потолка, "
        "%d где заявка ниже витрины в разы, %d отказанных за последние %d ч, "
        "%d с малыми продажами по снимку, %d с уже стоящим ордером, %d без медианы "
        "за месяц в снимке, %d без объёма в снимке при закрытом Steam). Цена Steam "
        "из снимка: %s. Беру %d, объём из снимка у %d",
        price_list.describe(), len(picked), low, high, skipped["quiet"],
        skipped["jumpy"], skipped["mismatch"], skipped["costly"], skipped["far"],
        skipped["recent"], ORDERS_REFUSED_PAUSE_SECONDS // 3600, skipped["thin"],
        skipped["ordered"], skipped["no_median"], skipped["no_volume"],
        ("да, не выше медианы за месяц" if snapshot.medians else "да, медиан в нём нет")
        if snapshot and snapshot.prices else "нет, средние прайс-листа", len(batch),
        sum(1 for row in batch if row[6] is not None),
    )
    return [
        _OrderCandidate(
            market_hash_name=name,
            listing_id=None,
            steam_price_cents=steam_cents,
            spread_pct=spread,
            source="цены CSFloat",
            csfloat_ask_cents=cf.low_cents,
            month_avg_cents=int(round(month_avg * 100)) if month_avg else None,
            ask_from_list=cf.low_cents is not None,
            rank=gain,
            volume_per_day=known[0] if known else None,
            volume_age_seconds=known[1] if known else None,
            volume_from_snapshot=known is not None,
        )
        for gain, name, steam_cents, spread, month_avg, cf, known in batch
    ]


def _order_arg(raw: str, *, integer: bool = False):
    """
    Разобрать одно значение настройки. Прочерк — «не менять», как в /markets.

    Возвращает (значение, менять_ли). Ноль прочерку не равнозначен: ноль может
    быть осмысленной настройкой, а прочерк — это прямо сказанное «оставь как
    было».
    """
    if raw in ("-", "—", "_"):
        return None, False
    value = float(raw.replace(",", "."))
    return (int(value) if integer else value), True


async def setorders(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """
    /setorders <прибыль%> <шт/нед> <мин$> <макс$> — все пороги ордеров разом.

    Одной командой, потому что порознь их крутить бессмысленно: прибыль,
    ликвидность и диапазон цены задают одну картину, и менять их надо вместе,
    видя все четыре числа сразу.

    Ликвидность недельная — теми же единицами, что и в /dips. Две команды с
    разными единицами однажды обязательно сравнят друг с другом.
    """
    chat_id = update.effective_chat.id
    saved = await get_order_settings(chat_id)

    def _now(key, default):
        value = saved.get(key)
        return default if value is None else value

    profit = _now("min_profit", buy_orders.DEFAULT_MIN_PROFIT_PCT)
    volume = _now("min_week_volume", buy_orders.DEFAULT_MIN_VOLUME_PER_WEEK)
    low = _now("min_price", 0.0)
    high = _now("max_price", buy_orders.DEFAULT_MAX_ORDER_USD)
    stability = _now("max_month_spread", buy_orders.DEFAULT_MAX_MONTH_SPREAD_PCT)

    args = context.args or []
    if not args:
        await update.message.reply_text(
            "<b>Пороги ордеров</b>\n"
            f"• прибыль от <b>{profit:g}%</b> (после комиссии Steam)\n"
            f"• {_volume_line(volume)}\n"
            f"• цена предмета <b>${low:g}–${high:g}</b>\n"
            f"• {_stability_line(stability)}\n\n"
            "Задать всё разом: <code>/setorders 25 20 5 300 10</code>\n"
            "Оставить прежним — прочерк: <code>/setorders 25 - - 300</code>\n"
            "Пятое число (разброс за месяц, %) можно не писать.\n\n"
            "Верхняя граница — заодно потолок на один ордер.\n"
            "Бюджет и число ордеров: /orderbudget\n"
            "Найти и поставить: /orders",
            parse_mode="HTML",
        )
        return

    if len(args) not in (4, 5):
        await update.message.reply_text(
            "Нужно четыре значения: прибыль%, шт/нед, мин$, макс$ — и пятым, "
            "по желанию, разброс цены за месяц %\n"
            "Например: /setorders 25 20 5 300 10\n"
            "Прочерк оставляет значение прежним: /setorders 25 - - 300"
        )
        return

    try:
        new_profit, set_profit = _order_arg(args[0])
        new_volume, set_volume = _order_arg(args[1], integer=True)
        new_low, set_low = _order_arg(args[2])
        new_high, set_high = _order_arg(args[3])
        new_stability, set_stability = (
            _order_arg(args[4]) if len(args) == 5 else (None, False)
        )
    except ValueError:
        await update.message.reply_text(
            "Не разобрал числа. Пример: /setorders 25 20 5 300 10"
        )
        return
    if set_stability and new_stability <= 0:
        await update.message.reply_text(
            "Разброс за месяц должен быть больше нуля: ровно стоящих цен не "
            "бывает, и ноль отсеет всё."
        )
        return

    final_low = new_low if set_low else low
    final_high = new_high if set_high else high
    if final_high <= final_low:
        await update.message.reply_text(
            f"Верхняя граница (${final_high:g}) должна быть больше нижней "
            f"(${final_low:g}) — иначе под диапазон не попадёт ни один предмет."
        )
        return
    if set_profit and new_profit <= 0:
        await update.message.reply_text(
            "Прибыль должна быть больше нуля: ордер без маржи не нужен."
        )
        return

    if set_profit:
        await set_order_setting(chat_id, "min_profit", new_profit)
    if set_volume:
        await set_order_setting(chat_id, "min_week_volume", new_volume)
    if set_low:
        await set_order_setting(chat_id, "min_price", new_low)
    if set_high:
        await set_order_setting(chat_id, "max_price", new_high)
    if set_stability:
        await set_order_setting(chat_id, "max_month_spread", new_stability)

    await update.message.reply_text(
        "<b>Пороги ордеров обновлены</b>\n"
        f"• прибыль от <b>{(new_profit if set_profit else profit):g}%</b>\n"
        f"• {_volume_line(new_volume if set_volume else volume)}\n"
        f"• цена предмета <b>${final_low:g}–${final_high:g}</b>\n"
        f"• {_stability_line(new_stability if set_stability else stability)}\n\n"
        "Проверить на живом рынке: /orders",
        parse_mode="HTML",
    )


async def orders_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """
    /orders — план ордеров на покупку и кнопка, которая их ставит.

    Сама команда ничего не ставит и не тратит: читает стаканы и считает. Под
    отчётом — кнопка «Поставить» для планов, прошедших все проверки; деньги
    уходят только по её нажатию (см. _offer_order_batch и order_desk.place).

    Кандидаты берутся из двух источников сразу: широкий скан арбитража (лоты,
    которые дешевле Steam прямо сейчас) и /dips (предметы, просевшие ниже своей
    нормы). У первых уже есть лот на CSFloat, у вторых его надо найти — это
    лишний запрос, поэтому ищем только для тех, кто дошёл до стакана.
    """
    chat_id = update.effective_chat.id
    saved = await get_order_settings(chat_id)
    limits = {
        "profit": saved.get("min_profit") or buy_orders.DEFAULT_MIN_PROFIT_PCT,
        "volume": (saved.get("min_week_volume")
                   if saved.get("min_week_volume") is not None
                   else buy_orders.DEFAULT_MIN_VOLUME_PER_WEEK),
        "low": saved.get("min_price") or 0.0,
        "high": saved.get("max_price") or buy_orders.DEFAULT_MAX_ORDER_USD,
        "cursor": saved.get("catalog_cursor") or 0,
        "stability": (saved.get("max_month_spread")
                      if saved.get("max_month_spread") is not None
                      else buy_orders.DEFAULT_MAX_MONTH_SPREAD_PCT),
    }
    fresh_age = _orders_fresh_seconds(saved)
    # /fresh без: цены снимка Steam годятся любого возраста и в отборе.
    steam_snapshot.lift_price_limit(math.isinf(fresh_age))
    await update.message.reply_text(
        "Ищу ордера: смотрю арбитраж, просадки и цены CSFloat, читаю стаканы…\n"
        "Сам ничего не ставлю — только по кнопке под отчётом."
    )

    log.info("orders: chat_id=%s прогон начат, пороги %s", chat_id, limits)

    # Предметы, на которые ордер уже стоит (ботом или руками), не предлагаем:
    # постановка всё равно откажет («ордер уже стоит»), а место в финале и
    # запросы к Steam и CSFloat уйдут на них впустую.
    ordered, ordered_note = await order_desk.ordered_names(chat_id)
    log.info(
        "orders: chat_id=%s уже стоят ордера на %d предмет(ов) — в отбор не беру%s",
        chat_id, len(ordered), f" ({ordered_note})" if ordered_note else "",
    )

    # Прайс-лист греем ДО таймера, и это не мелочь.
    #
    # Он лежит в файле внутри контейнера, а контейнер пересоздаётся на каждом
    # деплое — значит первый прогон после деплоя качает его целиком: весь
    # каталог CS2 одним JSON, со своим тридцатисекундным таймаутом, плюс
    # разбор двадцати тысяч записей. На бесплатном тарифе это легко съедает
    # почти все сорок пять секунд, отведённые широкому скану.
    #
    # Раньше эта загрузка шла ВНУТРИ wait_for, и её время списывалось на
    # CSFloat. Сообщение при этом уверенно называло виновным прокси-сервис —
    # из-за чего мы искали поломку в прокси, когда её там не было. Работа эта
    # к тому же общая: просадкам прайс-лист нужен ровно так же, и греть его
    # под чужим таймером неправильно вдвойне.
    warm_started = time.monotonic()
    try:
        await get_csgotrader_price_details()
    except Exception as e:
        log.warning("orders: прайс-лист не подняли: %s", e)
    warm_took = time.monotonic() - warm_started
    log.info("orders: прайс-лист готов за %.1f с", warm_took)
    # Цены CSFloat по всему рынку (нижний лот и верхний ордер) — справка из
    # прайс-листа csgotrader, см. csfloat_prices. Не скачались — работаем
    # как раньше: каталог вместо отбора по ценам CSFloat.
    cf_prices = await csfloat_prices.load()

    from_arb = from_dips = from_catalog = from_csfloat = scanned = 0
    try:
        # Таймаут обязателен: без него команда зависит от того, как быстро
        # отвечает чужая сеть, а она может не отвечать вовсе — и тогда человек
        # видит только первое сообщение и тишину.
        scan_started = time.monotonic()
        candidates, scanned = await asyncio.wait_for(
            _order_candidates_from_arb(chat_id), timeout=ORDERS_ARB_TIMEOUT
        )
        from_arb = len(candidates)
        took = time.monotonic() - scan_started
        log.info("orders: широкий скан отработал за %.1f с, лотов %d, кандидатов %d",
                 took, scanned, from_arb)
        # Скан идёт минутами, поэтому о его исходе сообщаем сразу, не дожидаясь
        # конца всей команды: иначе человек несколько минут смотрит в одно
        # первое сообщение и не знает, жив ли прогон.
        await update.message.reply_text(
            f"Широкий скан: просмотрено {scanned} лот(ов) за {took:.0f} с, "
            f"кандидатов {from_arb}. Дальше проверяю их живым Steam и читаю стаканы…"
        )
    except asyncio.TimeoutError:
        # Причину НЕ называем. Прошлый текст утверждал «прокси CSFloat не
        # отвечает» — и врал: время уходило на прайс-лист. Таймаут знает
        # только то, что не успели; кто именно тормозил, видно в логе выше.
        log.info(
            "orders: широкий скан не уложился в %.0f с (прайс-лист до этого "
            "занял %.1f с) — беру только просадки",
            ORDERS_ARB_TIMEOUT, warm_took,
        )
        await update.message.reply_text(
            f"⚠️ Широкий скан не уложился в {ORDERS_ARB_TIMEOUT:.0f} с — беру "
            "кандидатов из просадок и прайс-листов. Чем именно занят, видно в логах."
        )
        candidates = []
    except (CSFloatRateLimited, CSFloatError) as e:
        log.info("orders: арбитраж пропущен — %s", scan_errors.scrub(str(e)))
        await update.message.reply_text(f"⚠️ {scan_errors.scrub(str(e))}")
        candidates = []
    try:
        dips_found = await _order_candidates_from_dips(chat_id, skip=ordered, limits=limits)
        from_dips = len(dips_found)
        candidates += dips_found
    except Exception as e:
        log.warning("orders: просадки не дали кандидатов: %s", e)
        await update.message.reply_text(f"⚠️ Просадки не дали кандидатов: {e}")

    # Третий источник — весь каталог в ценовой полосе.
    #
    # Он и отвечает на вопрос «какие вообще предметы от $1 до $65 годятся под
    # ордер»: широкий скан показывает лишь то, что прямо сейчас выставлено на
    # CSFloat, а заявку можно поставить на любой предмет. Стоит этот источник
    # ноль запросов — отбор идёт по уже скачанному прайс-листу.
    # Отбор по ценам CSFloat заменяет обход каталога: те же фильтры Steam,
    # но в финал идут только предметы, где выгодный ордер вообще возможен.
    # Каталог — запасной путь, когда прайс-лист CSFloat не скачался.
    try:
        if cf_prices is not None:
            csfloat_found = await _order_candidates_from_csfloat(
                chat_id, limits, cf_prices, skip=ordered,
            )
            from_csfloat = len(csfloat_found)
            candidates += csfloat_found
        else:
            catalog_found = await _order_candidates_from_catalog(chat_id, limits, skip=ordered)
            from_catalog = len(catalog_found)
            candidates += catalog_found
    except Exception as e:
        log.warning("orders: отбор по ценам CSFloat / каталогу упал: %s", e, exc_info=True)
        await update.message.reply_text(f"⚠️ Отбор кандидатов по ценам не сработал: {e}")

    log.info(
        "orders: chat_id=%s кандидатов — арбитраж %d, просадки %d, цены CSFloat %d, "
        "каталог %d", chat_id, from_arb, from_dips, from_csfloat, from_catalog,
    )

    if not candidates:
        await update.message.reply_text("Кандидатов нет — ни в арбитраже, ни в просадках.")
        return

    # Один предмет мог прийти из обоих источников — оставляем дороже, по нему и
    # прибыль считается щедрее. С уже стоящим ордером — мимо: источники с
    # лимитом отсеяли их сами, здесь страховка для остальных (арбитраж).
    best: dict[str, _OrderCandidate] = {}
    for cand in candidates:
        if cand.market_hash_name in ordered:
            continue
        if buy_orders.is_case_or_key(cand.market_hash_name):
            continue
        seen = best.get(cand.market_hash_name)
        if seen is None or cand.steam_price_cents > seen.steam_price_cents:
            best[cand.market_hash_name] = cand
    # Диапазон цены применяем ДО чтения стаканов: каждый стакан стоит запроса,
    # и тратить их на предметы, заведомо выпадающие из диапазона, незачем.
    # Верхнюю границу берём с запасом вдвое: предмет дороже потолка ордера ещё
    # может пройти — ордер-то ставится ниже, — а вот дешевле нижней границы уже
    # нет смысла считать.
    in_range = [
        c for c in best.values()
        if c.steam_price_cents >= limits["low"] * 100
    ]
    # Места в финале делим между источниками по кругу, а не отдаём дороже.
    #
    # Иначе каталог забирает финал целиком: он отсортирован по убыванию цены и
    # при полосе до $65 его верхушка заведомо дороже всего, что приносят
    # просадки и арбитраж. Те два источника тогда не проверялись бы вовсе —
    # притом что просадка это «цена упала ПРЯМО СЕЙЧАС», сигнал куда более
    # скоропортящийся, чем «предмет в принципе подходит под ордер».
    #
    # Внутри источника порядок прежний, по убыванию цены.
    by_source: dict[str, list[_OrderCandidate]] = {}
    for cand in sorted(
        in_range,
        key=lambda c: -(c.rank if c.rank is not None else c.steam_price_cents),
    ):
        by_source.setdefault(cand.source, []).append(cand)

    # Цена витрины CSFloat — у кого её нет (поиск лотов закрыт), из прайс-листа.
    # По ней решается, не ниже ли заявка витрины в разы и не купит ли она лот
    # сразу (см. buy_orders.plan, ask_cents).
    if cf_prices is not None:
        for queue in by_source.values():
            for i, cand in enumerate(queue):
                listed = cf_prices.prices.get(cand.market_hash_name)
                if cand.csfloat_ask_cents is None and listed and listed.low_cents:
                    queue[i] = cand._replace(
                        csfloat_ask_cents=listed.low_cents, ask_from_list=True,
                    )

    ranked: list[_OrderCandidate] = []
    while len(ranked) < ORDERS_PROBE_LIMIT and any(by_source.values()):
        for queue in by_source.values():
            if not queue:
                continue
            ranked.append(queue.pop(0))
            if len(ranked) >= ORDERS_PROBE_LIMIT:
                break

    # ПРОВЕРКА ФИНАЛИСТОВ ЖИВЫМ STEAM — и цены, и объёма, одним запросом.
    #
    # До сих пор цена Steam бралась из прайс-листа csgotrader. Это медиана
    # СДЕЛОК за сутки, а ордер исполнится по низу стакана СЕЙЧАС — разные
    # числа, и на тонком предмете они расходятся в разы. Прогон 2026-09-16
    # выдал «прибыль 163%» при верхнем чужом ордере $9.00: оценка была из
    # прайс-листа, а живой рынок думал иначе, и поверить следовало рынку.
    #
    # priceoverview отдаёт ровно то, что нужно, одним ответом: низ стакана,
    # медиану сделок и объём за сутки. Раньше из него брали только объём, а
    # цену — выбрасывали. Теперь цена финалиста ЗАМЕНЯЕТСЯ живой.
    #
    # Почему только финалисты. Пакетного эндпоинта у Steam нет, запрос идёт по
    # одному предмету, и за темп он банит на часы. Спрашивать про десять тысяч
    # просмотренных лотов невозможно; про два десятка, уже прошедших цену,
    # диапазон и устойчивость, — можно, и там запрос окупается: он решает,
    # ставить ли настоящие деньги.
    verified_names = [c.market_hash_name for c in ranked]
    fresh: dict[str, LiveQuote] = {}
    if verified_names:
        # СНАЧАЛА СТРАНИЦЫ ПРЕДМЕТОВ, ПОТОМ priceoverview.
        #
        # Страница отдаёт всё сразу: нижний лот, продажи и медиану за сутки
        # (то же, что priceoverview), а ещё сделки за месяц — по ним видно
        # настоящий недельный объём и стабильность по неделям (см.
        # steam_history). 2026-10-24 её спрашивали ПОСЛЕ тридцати запросов к
        # priceoverview, и первый же запрос получил 429: объём остался
        # суточным ×7, и одиннадцать кандидатов получили «продаётся 0 шт/нед»
        # лишь потому, что за последние сутки их не покупали. Теперь страница
        # первая, а priceoverview спрашивается только про тех, чью страницу
        # получить не вышло.
        # /fresh без: у кого цена Steam есть в файлах (котировки или основной
        # снимок), того живьём не спрашиваем — человек сам выбрал файл. Живой
        # Steam — только для тех, о ком в файлах нет ничего.
        ask_live = verified_names
        if math.isinf(fresh_age):
            snap = await steam_snapshot.latest()
            if snap is not None:
                ask_live = [n for n in verified_names
                            if snap.quote(n) is None and not snap.price_cents(n)]
                log.info("orders: /fresh без — цена из файлов у %d, живьём спрашиваю %d",
                         len(verified_names) - len(ask_live), len(ask_live))
        pages = await _steam_histories(ask_live) if ask_live else {}
        for name, page in pages.items():
            quote = _quote_from_page(page)
            if quote is not None and quote.age_seconds <= fresh_age:
                fresh[name] = quote
                await set_steam_price(name, quote.ask, quote.volume, quote.median)
        rest = [n for n in verified_names if n not in fresh]
        if rest:
            fresh.update(await _live_prices_for(
                chat_id, rest, max_age=fresh_age,
                need_volume=True, budget=ORDERS_STEAM_VERIFY_LIMIT,
                snapshot_ok=True,
            ))

        def _with_live(c: _OrderCandidate) -> _OrderCandidate:
            quote = fresh.get(c.market_hash_name)
            if quote is None or not quote.ask:
                return c
            # «Подтверждено» — это ответ Steam не старше ORDERS_STEAM_MAX_AGE,
            # и говорим мы именно это, а не «спросили живьём в этом прогоне».
            #
            # Первая версия помечала подтверждённой любую запись с ценой, и
            # отчёт врал: «живым Steam подтверждено 8» рядом с «кулдаун ещё 59
            # мин» — записи были многочасовые. Вторая требовала возраст до
            # минуты, но кэш при этом не перезапрашивал — и честная цена
            # получасовой давности выбрасывалась (см. ORDERS_STEAM_MAX_AGE).
            # Теперь возраст стоит в отчёте у каждой цены: свежему ответу
            # проставлен 0, записи из кэша — её настоящий возраст.
            #
            # Цена для расчёта — не голый нижний лот, а меньшее из него и
            # медианы сделок (buy_orders.steam_sale_cents): одинокая
            # завышенная заявка в Steam не должна поднимать нам потолок.
            live = quote.age_seconds <= fresh_age
            sale = buy_orders.steam_sale_cents(quote.ask, quote.median)
            ask = int(round(quote.ask * 100))
            return c._replace(
                steam_price_cents=sale if live and sale else c.steam_price_cents,
                volume_per_day=(
                    quote.volume if quote.volume is not None else c.volume_per_day
                ),
                steam_verified=live,
                steam_age_seconds=quote.age_seconds if live else None,
                steam_ask_cents=ask if live and sale and sale < ask else None,
                volume_age_seconds=(
                    quote.volume_age_seconds if quote.volume is not None
                    else c.volume_age_seconds
                ),
                volume_from_snapshot=c.volume_from_snapshot and quote.volume is None,
            )

        ranked = [_with_live(c) for c in ranked]
        ages = [c.volume_age_seconds for c in ranked
                if c.volume_age_seconds is not None]
        log.info(
            "orders: цена Steam не старше %s у %d из %d финалист(ов) "
            "(медиана сделок срезала нижний лот у %d), объём знаем у %d. "
            "Возраст замеров объёма: %s",
            _age_label(fresh_age),
            sum(1 for c in ranked if c.steam_verified), len(ranked),
            sum(1 for c in ranked if c.steam_ask_cents is not None),
            sum(1 for c in ranked if c.volume_per_day is not None),
            (f"свежих (<5 мин) {sum(1 for a in ages if a < 300)}, "
             f"до часа {sum(1 for a in ages if 300 <= a < 3600)}, "
             f"до суток {sum(1 for a in ages if 3600 <= a < 86400)}, "
             f"старше суток {sum(1 for a in ages if a >= 86400)}, "
             f"самый старый {max(ages) / 3600:.1f} ч") if ages else "замеров нет",
        )

        # СДЕЛКИ STEAM ЗА МЕСЯЦ — недельный объём и стабильность по неделям.
        #
        # Обе вещи до сих пор были оценками: объём — суточный из priceoverview
        # ×7, стабильность — разброс средних прайс-листа за сутки, неделю и
        # месяц. По сделкам со страницы предмета видно и сколько продано за
        # неделю, и как держалась цена каждую из четырёх недель.
        ranked = [_with_history(c, pages.get(c.market_hash_name)) for c in ranked]

        # Объём, который живой Steam так и не отдал, — из снимка (продажи за
        # сутки, снятые снаружи; см. steam_snapshot).
        volume_snapshot, _ = await steam_snapshot.current()
        ranked = [_with_snapshot_volume(c, volume_snapshot) for c in ranked]
        from_file = sum(1 for c in ranked if c.volume_from_snapshot)
        if from_file:
            log.info("orders: объём продаж из снимка у %d из %d финалист(ов)",
                     from_file, len(ranked))

        # Цена Steam — не выше месячной: нижний лот бывает пиком. Медиана
        # сделок, если она есть, иначе месячная цена из прайс-листа.
        pricelist = ((await get_csgotrader_price_details() or {})
                     if pricing.PRICELIST_MONTH_FACTOR > 0 else {})
        ranked = [_with_month_median(c, pages.get(c.market_hash_name), volume_snapshot,
                                     pricelist)
                  for c in ranked]
        log.info(
            "orders: месячная цена известна у %d из %d финалист(ов) (медиана сделок "
            "Steam у %d, из снимка у %d, из прайс-листа у %d), срезала цену у %d",
            sum(1 for c in ranked if c.month_median_cents), len(ranked),
            sum(1 for c in ranked if c.month_median_cents and not c.month_median_from_snapshot
                and not c.month_median_from_pricelist),
            sum(1 for c in ranked if c.month_median_from_snapshot),
            sum(1 for c in ranked if c.month_median_from_pricelist),
            sum(1 for c in ranked if c.steam_cut_by_month),
        )

    plans: list[tuple[_OrderCandidate, buy_orders.OrderPlan]] = []
    refused: list[tuple[str, str]] = []
    # Предметы, у которых стакан прочитать не вышло. Ордер по ним считается —
    # просто без оглядки на чужие. В отчёте это обязано отличаться от «стакан
    # пуст»: пустой стакан значит «перебивать некого», непрочитанный — «не
    # знаю, кого перебивать», и это разные новости.
    blind: dict[str, str] = {}
    # Маршрут до CSFloat либо есть, либо его нет.
    #
    # Раньше это выяснялось заново на КАЖДОМ предмете, и при закрытом маршруте
    # прогон 2026-09-15 выдал восемь одинаковых абзацев отказа на пол-экрана,
    # потратив на них по восемь попыток каждый. Одного ответа достаточно:
    # если дверь закрыта, она закрыта для всех десяти предметов.
    #
    # route_down — про поиск лотов (/listings), book_down — про ручки с
    # ключом, через которые читается стакан. Это разные двери: поиск с адреса
    # Render CSFloat не пускает никогда, а ручки с ключом — пускают.
    route_down: str | None = None
    book_down: str | None = None
    # book_down из-за того, что CSFloat не принял ключ, — это чинит только
    # человек, и совет «проверь прокси» тут уводит в сторону.
    key_rejected = False
    # История продаж CSFloat (номер проданного лота) — без ключа, и CSFloat
    # режет её по адресу отдельно от ручек с ключом.
    sale_down = False
    # Скольким кандидатам стакан прочитан по имени предмета и по номеру
    # последней продажи.
    via_name = 0
    via_sale = 0
    # Сколько кандидатов прошли всё, что от CSFloat не зависит.
    passed = 0

    async with aiohttp.ClientSession(headers={"User-Agent": "Mozilla/5.0"}) as session:
        for cand in ranked:
            # Два независимых источника цены Steam разошлись — считать по
            # такой цене прибыль нельзя.
            #
            # Прогон 2026-09-16 показал ровно этот случай: Tec-9 | Cut Out с
            # «прибылью 163%» при верхнем чужом ордере $9.00. Живой стакан —
            # это мнение рынка о цене, и когда наша оценка расходится с ним
            # втрое, вероятнее ошиблись мы, а не рынок. Проверка эта уже
            # считалась в _fill_steam_prices (прайс-лист против справки
            # CSFloat) и до сих пор никуда не шла.
            # Живой ответ Steam отменяет спор двух оценок.
            #
            # price_confirmed сравнивает прайс-лист csgotrader со справкой
            # CSFloat — ДВЕ ОЦЕНКИ между собой. К этому моменту у финалистов
            # уже есть третий источник, и он не оценка, а факт: живой запрос к
            # Steam. Отказывать по несогласию оценок, держа в руках факт, —
            # значит выбрасывать кандидата по слабейшему из имеющихся
            # свидетельств.
            #
            # Насколько это не исключение, видно по логу прогона:
            # «CSFloat подтвердил 5, разошёлся на 281» из 294 лотов. То есть
            # расхождение здесь норма, а не сигнал, и на нём отваливалось по
            # восемь кандидатов за прогон.
            if cand.price_confirmed is False and not cand.steam_verified:
                refused.append((
                    cand.market_hash_name,
                    "источники цены Steam разошлись — прибыль от такой цены "
                    "посчитать нельзя",
                ))
                continue

            # СНАЧАЛА ВСЁ, ЧТО ОТ CSFLOAT НЕ ЗАВИСИТ.
            #
            # Объём, стабильность и прибыль считаются по Steam, а стакан меняет
            # только цену: без него план встаёт по потолку, с ним — на шаг выше
            # соперника. Значит, кто не проходит без стакана, не пройдёт и со
            # стаканом, и спрашивать про него CSFloat незачем. Раньше
            # спрашивали: 2026-10-24 тридцать кандидатов с неизвестным объёмом
            # потратили по запросу истории продаж каждый, и адрес бота получил
            # 429 на всех тридцати.
            inputs = _plan_inputs(cand, limits)
            draft, why = buy_orders.plan(
                cand.market_hash_name, ask_cents=cand.csfloat_ask_cents, **inputs,
            )
            if draft is None:
                refused.append((cand.market_hash_name, why))
                continue
            passed += 1

            listing_id = cand.listing_id
            if listing_id is None and route_down is None:
                try:
                    # САМЫЙ ДЕШЁВЫЙ лот, а не самый свежий. По умолчанию
                    # поиск сортирует по новизне, и «на CSFloat просят $X»
                    # показывало цену случайного лота — а по ней решается,
                    # достаёт ли заявка до рынка и не купит ли она лот сразу.
                    lots, _ = await csfloat_client.fetch_listings_page(
                        session, limit=1, sort_by="lowest_price",
                        market_hash_name=cand.market_hash_name,
                    )
                except (CSFloatRateLimited, CSFloatError) as e:
                    route_down = scan_errors.reason(e)
                    log.info(
                        "orders: поиск лотов CSFloat закрыт (%s) — цену витрины "
                        "дальше не знаю", route_down,
                    )
                else:
                    if lots:
                        listing_id = lots[0].listing_id
                        # Тот же запрос отдаёт и цену продавца — берём, она
                        # решает, исполнима ли заявка вообще.
                        cand = cand._replace(
                            csfloat_ask_cents=int(round(lots[0].price * 100))
                        )

            # СТАКАН — сначала по имени предмета: номер лота для этого не
            # нужен (см. csfloat_client.order_book_by_name), а значит, не
            # нужен и поиск, который без прокси не работает.
            rivals: list[int] | None = None
            book_read = False
            if book_down is None:
                try:
                    book = await csfloat_client.order_book_by_name(
                        session, cand.market_hash_name,
                    )
                except (CSFloatRateLimited, CSFloatError) as e:
                    book_down = scan_errors.reason(e)
                    key_rejected = isinstance(e, csfloat_client.CSFloatKeyRejected)
                    log.info(
                        "orders: CSFloat не отвечает на ручки с ключом (%s) — "
                        "дальше считаю без стаканов", book_down,
                    )
                else:
                    if book is not None:
                        rivals = [o.price_cents for o in book if not o.conditional]
                        book_read = True
                        via_name += 1

            # Ручка по имени не ответила — по номеру лота, как раньше.
            if not book_read and book_down is None:
                if listing_id is None and not sale_down:
                    # Поиск закрыт или лотов сейчас нет. Стакан нужен про
                    # ПРЕДМЕТ, а не про лот, — годится и номер последней
                    # продажи из истории.
                    sold_id = await csfloat_client.recent_sale_listing_id(
                        session, cand.market_hash_name,
                    )
                    if sold_id:
                        listing_id = sold_id
                        cand = cand._replace(listing_sold=True)
                    elif csfloat_client.direct_pause_remaining(anonymous=True) > 0:
                        # Историю закрыли по адресу — у следующих предметов
                        # ответ будет тем же, а каждый вопрос продлевает отказ.
                        sale_down = True
                    elif route_down is None:
                        blind[cand.market_hash_name] = "на CSFloat ни лотов, ни продаж"
                if listing_id is not None:
                    rivals = await csfloat_client.buy_orders_for(session, listing_id)
                    book_read = rivals is not None
                    # Считаем по факту прочитанного стакана, а не по найденному
                    # номеру продажи: 2026-10-25 номер нашёлся у двух, стакан по
                    # нему не отдали обоим (401), а отчёт написал «стакан
                    # прочитан у 2 — по истории продаж» строкой ниже «не
                    # прочитан у 2 из 2».
                    if book_read and cand.listing_sold:
                        via_sale += 1

            if not book_read:
                # Стакан не прочитан, но план от него не зависит: потолок цены
                # считается от цены Steam и порога прибыли, а чужие ордера
                # нужны лишь чтобы встать на шаг выше верхнего. Такой план —
                # «столько мы готовы дать», и ставить его на деньги нельзя
                # (см. «что из планов можно ставить» ниже).
                #
                # Раньше непрочитанный стакан молча превращался в пустой
                # список — и отчёт писал «стакан пуст», то есть «перебивать
                # некого», про стакан, которого никто не видел.
                blind.setdefault(cand.market_hash_name, "стакан не прочитан")
                rivals = None

            plan, why = buy_orders.plan(
                cand.market_hash_name,
                rival_orders_cents=rivals,
                ask_cents=cand.csfloat_ask_cents,
                **inputs,
            )
            if plan is None:
                refused.append((cand.market_hash_name, why))
            else:
                plans.append((cand._replace(listing_id=listing_id), plan))

    # Отказанных отбор по ценам CSFloat какое-то время не предлагает снова
    # (см. ORDERS_REFUSED_PAUSE_SECONDS). Кроме отказов из незнания: объём или
    # история не пришли от Steam — это новость про Steam, а не про предмет.
    unknown = (buy_orders.UNKNOWN_VOLUME, buy_orders.UNKNOWN_STABILITY,
               buy_orders.UNKNOWN_MONTH_MEDIAN)
    stamp = time.time()
    for name, why in refused:
        if why not in unknown:
            _orders_refused_at[name] = stamp

    verified_by_name = {c.market_hash_name: c.steam_verified for c in ranked}
    checked = sum(1 for c in ranked if c.steam_verified)

    lines = ["<b>План ордеров</b> — пока ничего не поставлено"]
    if not _is_home_copy():
        # Значит, страховка WEBHOOK_HOME_URL не сработала (основная спала или
        # недоступна) — человеку стоит знать, чьи настройки и ключ он видит.
        lines.append(
            f"⚠️ <i>Ответила запасная копия бота ({_url_host(WEBHOOK_BASE_URL)}), "
            f"а не основная ({_url_host(WEBHOOK_HOME_URL)}): у неё свои пороги, "
            "своя база и свой ключ CSFloat. Лишний сервис лучше удалить в Render.</i>"
        )
    snapshot, snapshot_note = await steam_snapshot.current()
    if snapshot is not None:
        lines.append(f"<i>Отбор по ценам Steam: {html_module.escape(snapshot.describe())}</i>")
    elif snapshot_note:
        lines.append(f"⚠️ <i>{html_module.escape(snapshot_note)}</i>")
    else:
        lines.append(
            "<i>Снимка цен Steam нет — отбор по средним прайс-листа (обычно на "
            "треть выше рынка). Как загрузить: /steamprices</i>"
        )
    if cf_prices is not None:
        lines.append(f"<i>Цены CSFloat: {html_module.escape(cf_prices.describe())}</i>")
    if ordered:
        lines.append(
            f"<i>На {len(ordered)} предмет(ов) ордер уже стоит — их не предлагаю. "
            "Все ордера: /myorders</i>"
        )
    if ordered_note:
        lines.append(f"⚠️ <i>{html_module.escape(ordered_note)}</i>")
    lines.append("")
    # ЧТО ЗНАЧИТ «ЗАЯВКА ДОСТАЁТ ДО РЫНКА».
    #
    # Смысл ордера — купить дешевле, чем просят сейчас, и подождать. Но ждать
    # можно по-разному: заявка на 20% ниже витрины дождётся того, кто спешит
    # продать, а заявка в сто раз ниже витрины не дождётся никого. Разделяет
    # их отношение нашей цены к самой низкой цене продавца на CSFloat.
    #
    # Порог не отказ, а сортировка и пометка: заявка-лотерейный билет стоит
    # дёшево и вреда не делает, а вот стоять первой строкой отчёта с
    # «прибылью 8653%» она не должна — иначе именно её и поставят.
    def _reach(cand, plan) -> float | None:
        """Наша цена в долях от цены продавца. None — цену продавца не знаем."""
        if not cand.csfloat_ask_cents:
            return None
        return plan.price_cents / cand.csfloat_ask_cents

    def _order_rank(row):
        cand, plan = row
        reach = _reach(cand, plan)
        # Сначала те, что достают до рынка; внутри группы — по прибыли.
        plausible = reach is None or reach >= ORDERS_MIN_REACH
        return (0 if plausible else 1, -plan.profit_pct)

    if plans:
        for cand, plan in sorted(plans, key=_order_rank):
            if plan.rival_cents is not None:
                rival = f"перебиваем ${plan.rival_cents / 100:.2f}"
            else:
                rival = blind.get(plan.market_hash_name, "стакан пуст")
            lines.append(
                f"• <code>{html_module.escape(plan.market_hash_name)}</code> "
                f"({cand.source})"
            )
            # Цена без прочитанного стакана — не «почти готовый ордер», а
            # потолок: выше него прибыли нет. Помечаем это в самой строке, а
            # не сноской внизу, иначе число читается как решение.
            label = "потолок" if plan.market_hash_name in blind else "ордер"
            # Откуда цена Steam — важнее самой цены. Из прайс-листа это
            # медиана сделок за сутки, из живого запроса — низ стакана сейчас.
            # Ордер исполнится по второму, поэтому первое всегда помечаем.
            verified = verified_by_name.get(plan.market_hash_name, False)
            mark = "✅ Steam" if verified else "🟡 Steam (оценка)"
            # Возраст цены — прямо в строке: «актуальная» должно читаться как
            # число минут, а не как обещание.
            steam_age = cand.steam_age_seconds
            when = ""
            if verified and steam_age is not None:
                when = (" (только что)" if steam_age < 60
                        else f" ({steam_age / 60:.0f} мин назад)")
            lines.append(
                f"  {label} <b>${plan.price_cents / 100:.2f}</b> · "
                f"{mark} ${plan.steam_price_cents / 100:.2f}{when} · "
                f"прибыль <b>{plan.profit_pct:.0f}%</b> · {rival}"
            )
            # Стабильность — у каждой строки: план без неё не попадает в отчёт
            # вовсе (buy_orders.plan отказывает), и человеку важно видеть,
            # насколько ровно держится цена, а не только что она «прошла».
            if cand.history and cand.history_spread_pct is not None:
                # Медианы сделок по неделям — слева направо от ранней к
                # последней, как читается график.
                weeks = " → ".join(
                    f"${w:.2f}" for w in reversed(cand.history_weeks_usd) if w
                )
                lines.append(
                    f"  📊 цена за месяц ровная: разброс {cand.history_spread_pct:.0f}% "
                    f"(порог {limits['stability']:g}%)"
                    + (f", сделки Steam по неделям {weeks}" if weeks else "")
                )
            elif cand.spread_pct is not None:
                lines.append(
                    f"  📊 цена за месяц ровная: разброс {cand.spread_pct:.0f}% "
                    f"(порог {limits['stability']:g}%, по средним прайс-листа)"
                )
            if cand.sold_week is not None:
                lines.append(f"  📦 в Steam продано за 7 дней: {cand.sold_week} шт")
            # Откуда месячная цена и сколько ей — как у объёма из снимка.
            median_from = ""
            median_name, median_of, by_median = (
                "медиана сделок Steam за месяц", "медианы сделок за месяц", "по медиане")
            if cand.month_median_from_pricelist:
                median_name, median_of, by_median = (
                    "месячная цена", "месячной цены", "по ней")
                median_from = (f"{pricing.PRICELIST_MONTH_FACTOR * 100:.0f}% от цены "
                               "прайс-листа за 30 дней")
            elif cand.month_median_cents:
                median_age = cand.month_median_age_seconds or 0
                median_from = (
                    "со страницы Steam" if not cand.month_median_from_snapshot
                    else f"из снимка, замер {median_age / 3600:.0f} ч назад"
                    if median_age >= 3600 else "из снимка, замер меньше часа назад"
                )
            if cand.steam_cut_by_month:
                lines.append(
                    f"  ℹ️ {'нижний лот в Steam' if verified else 'оценка цены Steam'} "
                    f"${cand.steam_ask_cents / 100:.2f} выше {median_of} — "
                    f"считаю {by_median} ${plan.steam_price_cents / 100:.2f} ({median_from})"
                )
            elif cand.steam_ask_cents:
                period = "неделю" if cand.steam_cut_by_week else "сутки"
                lines.append(
                    f"  ℹ️ нижний лот в Steam ${cand.steam_ask_cents / 100:.2f}, но "
                    f"сделки за {period} шли по ${plan.steam_price_cents / 100:.2f} — "
                    "считаю по сделкам"
                )
            if cand.month_median_cents and not cand.steam_cut_by_month:
                lines.append(
                    f"  📉 {median_name} "
                    f"${cand.month_median_cents / 100:.2f} ({median_from}) — цена не выше неё"
                )
            age = cand.volume_age_seconds
            if cand.volume_from_snapshot and age is not None:
                lines.append(
                    f"  ℹ️ объём из снимка: {cand.volume_per_day} шт за сутки, замер "
                    f"{age / 3600:.0f} ч назад — живой Steam объём не отдал"
                )
            elif age is not None and age >= ORDERS_VOLUME_NOTE_SECONDS:
                lines.append(
                    f"  ℹ️ объём продаж замерен {age / 3600:.0f} ч назад — "
                    f"свежий Steam не отдал"
                )

            reach = _reach(cand, plan)
            if cand.listing_sold and cand.market_hash_name not in blind:
                lines.append(
                    "  ℹ️ стакан прочитан по последней продаже: поиск лотов "
                    "CSFloat закрыт"
                    + ("" if cand.csfloat_ask_cents else ", цену витрины сейчас не знаю")
                )
            # Цена витрины из прайс-листа — не живая, ей несколько часов.
            listed = " (по прайс-листу)" if cand.ask_from_list else ""
            if plan.instant:
                lines.append(
                    f"  ⚡ на CSFloat лот за ${cand.csfloat_ask_cents / 100:.2f}{listed} — "
                    "ордер купит его сразу, ждать продавца не придётся"
                )
            elif reach is not None and reach < ORDERS_MIN_REACH:
                lines.append(
                    f"  ⚠️ на CSFloat просят ${cand.csfloat_ask_cents / 100:.2f}{listed} — "
                    f"наша заявка ниже витрины в {1 / reach:.0f} раз(а). "
                    f"Прибыль настоящая, но исполнится такое едва ли."
                )
            elif cand.csfloat_ask_cents:
                lines.append(
                    f"  на CSFloat просят ${cand.csfloat_ask_cents / 100:.2f}{listed} — "
                    f"заявка ниже витрины на {(1 - reach) * 100:.0f}%"
                )
            lines.append(f"  {_order_links(cand)}")
    else:
        lines.append("Ни одного ордера не поставил бы.")

    if blind:
        # Сколько ИМЕННО кандидатов осталось без стакана, и отдельной строкой —
        # техническая причина.
        #
        # Прежний текст сливал их в одну фразу: «Стаканы не прочитаны: 126 не
        # отложены из 134, 8 из 8 отказал шлюз». Числа тут про ПУЛ ЛОГИНОВ, а
        # стояли в предложении про стаканы — и читались как «134 кандидата, у
        # 126 нет стакана». Именно так это и прочли. Кандидатов в том прогоне
        # было восемь.
        #
        # Считаем только прошедших проверку Steam: остальным стакан не
        # читали намеренно — им отказано раньше и по другой причине.
        lines.append("")
        lines.append(
            f"🟡 Стакан не прочитан у {len(blind)} из {passed} кандидат(ов), "
            "прошедших проверку Steam, — это «не знаем, кого перебивать», а НЕ "
            "«ордер плохой». Цена у них стоит по потолку прибыли: столько мы "
            "готовы дать, а не столько нужно, чтобы стоять первым."
        )
        cause = book_down or route_down
        if cause:
            lines.append(f"<i>Причина: {html_module.escape(cause)}</i>")
    if (via_name or via_sale) and route_down:
        lines.append("")
        lines.append(
            f"✅ Поиск лотов CSFloat закрыт, но стакан прочитан у "
            f"{via_name + via_sale} кандидат(ов) — "
            + ("по имени предмета" if via_name and not via_sale
               else "по истории продаж" if via_sale and not via_name
               else "по имени предмета и по истории продаж")
            + (". Цена витрины — по прайс-листу csgotrader." if cf_prices is not None
               else ". Цену витрины CSFloat у них не знаю.")
        )

    # Объём продаж отдают только два места Steam — priceoverview и график
    # сделок на странице предмета, — и оба бывают под 429. Тогда отказ «объём
    # неизвестен» это новость про Steam, а не про предмет. Без этой строки
    # человек читает её как «предмет неликвидный» и идёт крутить пороги,
    # которые тут ни при чём. Пишем, что с каждым из двух, — иначе непонятно,
    # ждать или нет.
    no_volume = sum(1 for _, why in refused if why == buy_orders.UNKNOWN_VOLUME)
    if no_volume:
        waits = []
        wait = steam_cooldown_remaining(scope="pricing")
        if wait > 0:
            waits.append(f"priceoverview на паузе ещё {wait / 60:.0f} мин")
        page_wait = steam_cooldown_remaining(scope=steam_history.active_scope())
        if page_wait > 0:
            waits.append(f"страница предмета на паузе ещё {page_wait / 60:.0f} мин")
        lines.append("")
        lines.append(
            f"⚠️ Объём продаж не пришёл у {no_volume} предмет(ов): Steam не "
            "ответил ни через priceoverview, ни страницей предмета"
            + (f" ({', '.join(waits)})" if waits else "")
            + ". Не ждать: <code>/setorders - 0 - -</code> выключит проверку "
            "ликвидности совсем."
        )

    # Медиана за месяц — из истории продаж Steam (ручка нового рынка), а
    # если её не дали — из снимка. Отказ из-за неё — новость про Steam.
    no_median = sum(1 for _, why in refused if why == buy_orders.UNKNOWN_MONTH_MEDIAN)
    if no_median and pricing.PRICELIST_MONTH_FACTOR > 0:
        # Месячная цена берётся из прайс-листа — нет её только у тех, кого
        # там нет за 30 дней.
        why = "в прайс-листе нет их цены за 30 дней — скорее всего, продаются редко"
        if snapshot is not None and snapshot.medians:
            why += (f"; в снимке медианы у них нет"
                    + (f" или замер старше {steam_snapshot.VOLUME_MAX_AGE_HOURS:.0f} ч"
                       if steam_snapshot.VOLUME_MAX_AGE_HOURS > 0 else ""))
        lines.append("")
        lines.append(
            f"⚠️ Месячной цены нет у {no_median} предмет(ов): {why}. "
            "Без неё цену не считаю — нижний лот бывает пиком."
        )
    elif no_median:
        api_wait = steam_history.history_api_wait()
        pause = f"429, пауза ещё {api_wait / 60:.0f} мин"
        if api_wait > 0 and steam_history.WORKER_URL:
            why = (f"Steam не отдаёт историю продаж ни с адреса бота, ни через "
                   f"воркер Cloudflare ({pause})")
        elif api_wait > 0:
            # Самое частое и единственное, что чинится настройкой, — говорим,
            # какой именно.
            why = (f"Steam не отдаёт историю продаж с адреса бота ({pause}), а "
                   f"запасной маршрут через воркер Cloudflare не подключён — "
                   f"нужен адрес воркера в <code>{steam_history.WORKER_ENV}</code> "
                   f"в настройках Render")
        else:
            why = "историю продаж Steam по ним прочитать не вышло"
        # Снимок поминаем, только если медианы в нём бывают: иначе это
        # отсылка к файлу, которого никто не присылал.
        if snapshot is not None and snapshot.medians:
            why += (f"; в снимке её у них нет"
                    + (f" или замер старше {steam_snapshot.VOLUME_MAX_AGE_HOURS:.0f} ч"
                       if steam_snapshot.VOLUME_MAX_AGE_HOURS > 0 else ""))
        lines.append("")
        lines.append(
            f"⚠️ Медианы сделок за месяц нет у {no_median} предмет(ов): {why}. "
            "Без медианы цену не считаю — нижний лот бывает пиком."
        )

    if refused:
        lines.append("")
        lines.append(f"<b>Отказы ({len(refused)}):</b>")
        # По одной причине, а не по одному предмету: при закрытом маршруте все
        # отказы одинаковые, и восемь копий одного абзаца — это не отчёт.
        by_reason: dict[str, list[str]] = {}
        for name, why in refused:
            by_reason.setdefault(why, []).append(name)
        for why, names in sorted(by_reason.items(), key=lambda kv: -len(kv[1])):
            shown = ", ".join(names[:3])
            if len(names) > 3:
                shown += f" …и ещё {len(names) - 3}"
            lines.append(f"• {html_module.escape(why)} — {len(names)} шт.")
            lines.append(f"  {html_module.escape(shown)}")

    log.info(
        "orders: chat_id=%s итог — планов %d, отказов %d, прошли проверку Steam "
        "%d, без стакана %d, стакан по имени %d, по истории продаж %d%s%s",
        chat_id, len(plans), len(refused), passed, len(blind), via_name, via_sale,
        f", поиск закрыт: {route_down}" if route_down else "",
        f", ручки с ключом закрыты: {book_down}" if book_down else "",
    )
    lines.append("")
    lines.append(
        f"Просмотрено лотов: {scanned}. Кандидатов: арбитраж {from_arb}, "
        f"просадки {from_dips}, "
        + (f"по ценам CSFloat {from_csfloat}. " if cf_prices is not None
           else f"каталог {from_catalog}. ")
        + f"В финал вышло {len(ranked)}, "
        + (f"цена Steam (из файлов, без срока) у {checked}." if math.isinf(fresh_age)
           else f"свежая цена Steam (до {_age_label(fresh_age)}) у {checked}.")
    )
    lines.append(
        f"Пороги: прибыль от {limits['profit']:g}%, "
        f"продаж от {limits['volume']:g} шт/нед, "
        f"цена ${limits['low']:g}–${limits['high']:g}, "
        f"цена за месяц гуляет не больше {limits['stability']:g}%. Менять: /setorders"
    )
    # Режем на куски. Telegram не обрезает длинные сообщения, а отказывается их
    # принимать с «Message is too long», и отчёт пропал бы целиком.
    #
    # Раньше это не грозило: строк было немного. Со ссылками стало: адрес
    # предмета с закодированными «★», «™» и «|» тянет под две сотни символов,
    # у плана их две-три, и десяток планов переваливает за лимит сам по себе.
    for chunk in _chunk_lines(lines):
        await update.message.reply_text(
            scan_errors.scrub(chunk), parse_mode="HTML",
            disable_web_page_preview=True,
        )

    # ЧТО ИЗ ПЛАНОВ МОЖНО СТАВИТЬ НА ДЕНЬГИ.
    #
    # Отчёт показывает всё, что посчиталось, но ставить можно не всё. Три
    # условия, и каждое закрывает свой способ потерять деньги:
    #   * стакан прочитан — иначе цена «по потолку» стоит вслепую и может
    #     переплатить соперникам вдвое;
    #   * цена Steam свежая (не старше ORDERS_STEAM_MAX_AGE) — прайс-лист
    #     это средняя сделок за сутки и больше, а продавать будем по
    #     сегодняшнему стакану;
    #   * заявка достаёт до рынка — лотерейный билет в сто раз ниже витрины
    #     не исполнится и только займёт место в бюджете и лимите.
    tickets: list[order_desk.Ticket] = []
    held: dict[str, int] = {}
    for cand, plan in sorted(plans, key=_order_rank):
        reach = _reach(cand, plan)
        if plan.market_hash_name in blind:
            why = "стакан не прочитан — не знаю, кого перебивать"
        elif not verified_by_name.get(plan.market_hash_name, False):
            why = ("цены Steam нет ни живой, ни в файлах — только оценка прайс-листа"
                   if math.isinf(fresh_age) else
                   f"цены Steam моложе {_age_label(fresh_age)} нет — "
                   "только оценка прайс-листа")
        elif not plan.instant and reach is not None and reach < ORDERS_MIN_REACH:
            why = "заявка ниже витрины в разы — не исполнится"
        else:
            tickets.append(order_desk.Ticket(
                market_hash_name=plan.market_hash_name,
                price_cents=plan.price_cents,
                ceiling_cents=plan.ceiling_cents,
                steam_price_cents=plan.steam_price_cents,
                profit_pct=plan.profit_pct,
                listing_id=cand.listing_id,
                source=cand.source,
                instant=plan.instant,
            ))
            continue
        held[why] = held.get(why, 0) + 1
    if plans:
        await _offer_order_batch(
            update, chat_id, tickets, held,
            route_down=route_down, book_down=book_down, key_rejected=key_rejected,
        )


# ---------------------------------------------------------------------------
# Настоящие ордера: кнопка «Поставить», /myorders, /cancelorders,
# /orderbudget, /autoorders и поддержка по расписанию.
#
# Сама логика — в order_desk (постановка, перестановка, отмена) и buy_orders
# (цена). Здесь только чат: показать, спросить, доложить.
# ---------------------------------------------------------------------------

# Префикс кнопок ордеров. Свой, а не menu.ACT: у этих кнопок своя жизнь —
# они живут минуты и ссылаются на план, которого в меню нет.
ORDER_CB = "ord"

# Сколько живёт кнопка «Поставить». Стакан меняется за минуты, и план,
# посчитанный час назад, — уже не тот план: цена соперника ушла, Steam
# подвинулся. Пятнадцать минут — запас на то, чтобы прочитать отчёт.
ORDERS_TICKET_TTL_SECONDS = envcfg.env_float("ORDERS_TICKET_TTL", 900.0)

ORDERS_JOB_PREFIX = "orders_maintain_"


class _OrderBatch(NamedTuple):
    chat_id: int
    created_at: float
    tickets: list


# План, ждущий кнопки. В памяти процесса намеренно: после рестарта кнопка
# должна умереть, а не поставить ордера по ценам из прошлой жизни.
_order_batches: dict[str, _OrderBatch] = {}

# Что показал последний /myorders — по этому списку /cancelorders N понимает,
# какой ордер «второй». Без снимка номер означал бы позицию в списке на
# момент отмены, а список мог успеть поменяться.
_myorders_view: dict[int, list[str]] = {}


async def _order_limits(chat_id: int) -> tuple[int, int, int]:
    """(бюджет в центах, лимит ботовых ордеров, интервал поддержки в мин; 0 — выкл)."""
    saved = await get_order_settings(chat_id)
    budget = saved.get("budget")
    if budget is None:
        budget = order_desk.DEFAULT_BUDGET_USD
    max_count = saved.get("max_count") or order_desk.DEFAULT_MAX_COUNT
    auto = saved.get("auto_minutes")
    auto_minutes = order_desk.DEFAULT_AUTO_MINUTES if auto is None else int(auto)
    return int(round(float(budget) * 100)), int(max_count), auto_minutes


def _usd(cents: int | None) -> str:
    return "—" if cents is None else f"${cents / 100:.2f}"


async def _offer_order_batch(
    update, chat_id: int, tickets: list, held: dict[str, int], *,
    route_down: str | None = None, book_down: str | None = None,
    key_rejected: bool = False,
) -> None:
    """Сообщение с кнопкой «Поставить» под отчётом /orders."""
    held_lines = [
        f"• {html_module.escape(why)} — {n} шт."
        for why, n in sorted(held.items(), key=lambda kv: -kv[1])
    ]
    if not tickets:
        lines = ["<b>Ставить нечего</b> — ни один план не прошёл проверки:"] + held_lines
        blind_held = any(why.startswith("стакан не прочитан") for why in held)
        if blind_held and (book_down or route_down):
            # Самая частая причина «нечего» — не рынок, а закрытый CSFloat:
            # без стакана бот не ставит. Говорим это прямо, иначе «стакан не
            # прочитан» читается как беда с предметами.
            if key_rejected:
                cause = (
                    f"{html_module.escape(book_down)}. Без ключа стакан не "
                    "прочитать, и само это не пройдёт: в Render → Environment "
                    "этого сервиса нужен рабочий CSFLOAT_API_KEY, потом Save "
                    "и передеплой."
                )
            elif book_down:
                cause = (
                    "CSFloat не отвечает боту даже на запросы с ключом — "
                    f"{html_module.escape(book_down)}. Обычно это проходит само "
                    "за несколько минут; если нет — CSFloat закрыл адрес бота, "
                    "и помогут только живые прокси (/proxycheck)."
                )
            else:
                cause = (
                    "поиск лотов CSFloat закрыт (прокси отказывают, прямой адрес "
                    "CSFloat не пускает), а стакан ни по имени предмета, ни по "
                    "истории продаж не прочитался. Проверь прокси: /proxycheck."
                )
            lines += ["", f"Главная причина — {cause}"]
        await update.message.reply_text("\n".join(lines), parse_mode="HTML")
        return

    budget_cents, max_count, auto_minutes = await _order_limits(chat_id)
    now = time.time()
    for key in [k for k, b in _order_batches.items()
                if now - b.created_at > ORDERS_TICKET_TTL_SECONDS]:
        _order_batches.pop(key, None)
    token = secrets.token_hex(4)
    _order_batches[token] = _OrderBatch(chat_id, now, tickets)

    total = sum(t.price_cents for t in tickets)
    instant = sum(1 for t in tickets if t.instant)
    lines = [
        f"<b>Можно поставить: {len(tickets)} ордер(ов) на {_usd(total)}</b>",
        f"Прошли все проверки: цена Steam не старше "
        f"{_age_label(_orders_fresh_seconds(await get_order_settings(chat_id)))}, "
        "прочитанный стакан, заявка достаёт до рынка. Перед постановкой "
        "стакан перечитаю и встану на шаг выше верхнего ордера, но не выше "
        "потолка прибыли.",
    ]
    if instant:
        lines.append(
            f"⚡ {instant} из них купят лот сразу — это покупка, а не ожидание."
        )
    lines.append(
        f"Предохранители: в ботовых ордерах всего не больше {_usd(budget_cents)} "
        f"и не больше {max_count} шт. — что не влезет, не поставлю "
        "(менять: /orderbudget)."
    )
    lines.append(
        f"Дальше бот раз в {auto_minutes} мин сверяет свои ордера со стаканом: "
        "обошли — встаёт на шаг выше, но не выше потолка прибыли; исполнился — "
        "сообщит. Выключить: /autoorders выкл"
        if auto_minutes else
        "Автоподдержка выключена (/autoorders) — обойдённые ордера так и "
        "останутся стоять."
    )
    if held_lines:
        lines += ["", "Не ставлю (только показал):"] + held_lines
    lines += ["", f"<i>Кнопка действует {ORDERS_TICKET_TTL_SECONDS / 60:.0f} мин.</i>"]
    keyboard = InlineKeyboardMarkup([[InlineKeyboardButton(
        f"✅ Поставить ({len(tickets)} шт., {_usd(total)})",
        callback_data=f"{ORDER_CB}|place|{token}",
    )]])
    await update.message.reply_text(
        "\n".join(lines), parse_mode="HTML", reply_markup=keyboard,
    )


def _schedule_orders_job(job_queue, chat_id: int, minutes: float, *, delay_minutes: float | None = None) -> None:
    """Следующая сверка ботовых ордеров — одноразовой джобой, как у арбитража."""
    if job_queue is None:
        return
    for job in job_queue.get_jobs_by_name(f"{ORDERS_JOB_PREFIX}{chat_id}"):
        job.schedule_removal()
    if not minutes:
        return
    job_queue.run_once(
        orders_maintain_job,
        when=(minutes if delay_minutes is None else delay_minutes) * 60,
        data={"chat_id": chat_id},
        name=f"{ORDERS_JOB_PREFIX}{chat_id}",
    )


_EVENT_MARKS = {
    order_desk.FILLED: "🎉",
    order_desk.GONE: "❔",
    order_desk.RAISED: "⬆️",
    order_desk.LOWERED: "⬇️",
    order_desk.CANCELLED: "🗑",
    order_desk.OUTBID: "⚠️",
    order_desk.FAILED: "❌",
}


async def _orders_round(chat_id: int) -> order_desk.Round:
    """Прогон поддержки с текущими порогами чата."""
    saved = await get_order_settings(chat_id)
    budget_cents, _, _ = await _order_limits(chat_id)
    profit = saved.get("min_profit") or buy_orders.DEFAULT_MIN_PROFIT_PCT
    high = saved.get("max_price") or buy_orders.DEFAULT_MAX_ORDER_USD
    return await order_desk.maintain(
        chat_id,
        min_profit_pct=float(profit),
        max_order_cents=int(round(float(high) * 100)),
        budget_cents=budget_cents,
    )


# Будничная перестановка цены (перебили — встали на шаг выше, или опустились
# к потолку) в фоновой сверке в чат не пишется: на 15 ордерах это сообщение
# каждые полчаса, за которым теряется «ордер исполнен». Видно в /myorders и логах.
_QUIET_EVENTS = frozenset({order_desk.RAISED, order_desk.LOWERED})


def _round_lines(rnd: order_desk.Round, *, title: str, quiet: bool = False) -> list[str]:
    lines = [f"<b>{title}</b>"]
    events = [e for e in rnd.events if not (quiet and e.kind in _QUIET_EVENTS)]
    moved = len(rnd.events) - len(events)
    for e in events:
        lines.append(
            f"{_EVENT_MARKS.get(e.kind, '•')} <code>{html_module.escape(e.name)}</code> — "
            f"{html_module.escape(e.text)}"
            + (
                f' · <a href="{html_module.escape(_steam_market_url(e.name))}">в Steam</a>'
                if e.kind == order_desk.FILLED and e.name != "?" else ""
            )
        )
    if rnd.problem:
        lines.append(f"⚠️ {html_module.escape(scan_errors.scrub(rnd.problem))}")
    if moved:
        lines.append(f"Цену переставил у {moved} ордер(ов) — как обычно, после перебивки.")
    lines.append(
        f"Ботовых ордеров: {rnd.active} на {_usd(rnd.committed_cents)}. "
        f"Проверено стаканов: {rnd.checked}"
        + (f", не прочитано {rnd.blind}" if rnd.blind else "")
        + ". Все ордера: /myorders"
    )
    return lines


async def _owns_updates(bot) -> bool:
    """
    Эта ли копия бота принимает апдейты Telegram.

    Зачем. 2026-10-24 в логах нашлись три сервиса Render с одним и тем же
    ботом: каждый при старте ставит вебхук на себя, апдейты получает
    последний, а фоновые задания крутятся во всех трёх. Для ордеров это
    тройной расход квоты CSFloat и тройные сообщения — поэтому сверку делает
    только та копия, на которую сейчас смотрит вебхук. Одновременную работу
    с ордерами двух копий закрывает ещё и общий замок (order_desk._guard),
    это — про то, чтобы лишние копии не работали вовсе.

    На long-polling копия заведомо одна: второго читателя getUpdates Telegram
    не пускает. Не смогли спросить Telegram — считаем, что наша: от
    одновременной работы и так защищает замок.
    """
    if not _tg_webhook_path:
        return True
    try:
        info = await bot.get_webhook_info()
    except Exception:
        log.warning("orders: не узнал, на кого смотрит вебхук", exc_info=True)
        return True
    return (info.url or "") == f"{WEBHOOK_BASE_URL}/{_tg_webhook_path}"


# Сторож вебхука: как часто проверять и насколько свежей должна быть ошибка
# доставки, чтобы считать адрес мёртвым.
WEBHOOK_WATCH_JOB_NAME = "webhook_watch"
WEBHOOK_WATCH_SECONDS = envcfg.env_int("WEBHOOK_WATCH_SECONDS", 120)
WEBHOOK_DEAD_AFTER_SECONDS = 600
# Сколько раз пробовать setWebhook при flood control на старте.
WEBHOOK_SET_ATTEMPTS = 5
# Вебхук снят, а апдейты копятся — видели ли это на прошлой проверке.
_webhook_orphan_seen = False


async def webhook_watch_job(context: ContextTypes.DEFAULT_TYPE):
    """
    Вебхук смотрит на копию бота, которой больше нет, — забираем его себе.

    Вебхук ставит та копия, что стартовала последней. 2026-10-24 из трёх
    сервисов Render удалили два, а вебхук остался на одном из удалённых:
    живая копия работала, но апдейтов не получала, и бот молчал бы до её
    перезапуска.

    Мёртвый адрес видно по самому Telegram: getWebhookInfo отдаёт ошибку
    последней доставки и число недоставленных апдейтов. Свежая ошибка при
    непустой очереди и чужом адресе — вебхук забираем, и Telegram отдаёт
    накопленное уже сюда. Живую чужую копию это не задевает: у неё доставки
    проходят, ошибки нет.

    Вебхук снят вовсе — значит, какая-то копия работает на long-polling (она
    при старте снимает вебхук). Пока она жива, апдейты она и забирает, и
    очередь пустая — тогда не трогаем. А если очередь растёт две проверки
    подряд, забирать некому: копию на polling удалили, и вебхук ставим себе.
    """
    global _webhook_orphan_seen
    try:
        if not _tg_webhook_path:
            return
        mine = f"{WEBHOOK_BASE_URL}/{_tg_webhook_path}"
        info = await context.bot.get_webhook_info()
        current = info.url or ""
        if current == mine:
            _webhook_orphan_seen = False
            return
        if WEBHOOK_HOME_URL and _is_home_copy():
            # Основная копия: вебхук у запасной забираем сразу, ошибок
            # доставки не ждём — Render будит спящую копию на апдейт сам, и
            # Telegram ошибок так и не увидел бы (см. WEBHOOK_HOME_URL).
            await context.bot.set_webhook(
                url=mine,
                secret_token=TG_WEBHOOK_SECRET or None,
                allowed_updates=Update.ALL_TYPES,
            )
            _webhook_orphan_seen = False
            log.warning(
                "webhook: вебхук смотрел на %s, а основная копия — эта (%s) — "
                "забрал вебхук",
                _url_host(current) if current else "никуда (снят)",
                _url_host(mine),
            )
            return
        if not current:
            orphan = bool(info.pending_update_count)
            take = orphan and _webhook_orphan_seen
            _webhook_orphan_seen = orphan
            if take and await _may_take_webhook():
                await context.bot.set_webhook(
                    url=mine,
                    secret_token=TG_WEBHOOK_SECRET or None,
                    allowed_updates=Update.ALL_TYPES,
                )
                _webhook_orphan_seen = False
                log.warning(
                    "webhook: вебхук снят, а апдейты копятся (недоставленных %d) — "
                    "забирать их некому, поставил вебхук на эту копию",
                    info.pending_update_count,
                )
                await _start_chat_jobs(context.application)
            return
        _webhook_orphan_seen = False
        failed_at = info.last_error_date
        if failed_at is None:
            return
        failed_ts = (
            float(failed_at) if isinstance(failed_at, (int, float))
            else failed_at.timestamp()
        )
        if time.time() - failed_ts > WEBHOOK_DEAD_AFTER_SECONDS or not info.pending_update_count:
            return
        if not await _may_take_webhook():
            # Основная жива — доставку к ней чинит она сама, а не запасная.
            return
        await context.bot.set_webhook(
            url=mine,
            secret_token=TG_WEBHOOK_SECRET or None,
            allowed_updates=Update.ALL_TYPES,
        )
        # Только хост: в пути вебхука секрет.
        log.warning(
            "webhook: вебхук смотрел на %s, а Telegram туда не доставляет (%s, "
            "недоставленных %d) — забрал вебхук на эту копию",
            _url_host(current),
            scan_errors.scrub(info.last_error_message or "без текста"),
            info.pending_update_count,
        )
        await _start_chat_jobs(context.application)
    except Exception:
        log.warning("webhook: проверка вебхука не удалась", exc_info=True)
    finally:
        context.job_queue.run_once(
            webhook_watch_job, when=WEBHOOK_WATCH_SECONDS, name=WEBHOOK_WATCH_JOB_NAME,
        )


async def orders_maintain_job(context: ContextTypes.DEFAULT_TYPE):
    chat_id = context.job.data["chat_id"]
    _, _, auto_minutes = await _order_limits(chat_id)
    rnd = None
    if not await _owns_updates(context.bot):
        log.info(
            "orders: chat_id=%s эта копия бота апдейты не получает (вебхук "
            "смотрит на другую) — сверку ордеров пропускаю", chat_id,
        )
        if auto_minutes:
            _schedule_orders_job(context.job_queue, chat_id, auto_minutes)
        return
    try:
        rnd = await _orders_round(chat_id)
        log.info(
            "orders: chat_id=%s поддержка — событий %d, проверено %d, без стакана %d, "
            "активных %d%s", chat_id, len(rnd.events), rnd.checked, rnd.blind,
            rnd.active, f", проблема: {rnd.problem}" if rnd.problem else "",
        )
        # Пишем только когда есть что сказать: «всё стоит как стояло» каждые
        # полчаса — это шум, за которым потеряется «ордер исполнен».
        if any(e.kind not in _QUIET_EVENTS for e in rnd.events):
            for chunk in _chunk_lines(_round_lines(rnd, title="Ордера CSFloat", quiet=True)):
                await context.bot.send_message(
                    chat_id=chat_id, text=chunk, parse_mode="HTML",
                    disable_web_page_preview=True,
                )
    except Exception:
        log.exception("orders: поддержка chat_id=%s упала", chat_id)
    finally:
        # Ботовых ордеров не осталось — расписание засыпает до следующей
        # постановки, а не дёргает CSFloat вхолостую. Если прогон не
        # состоялся (сбой сети, хранилища), ордера могли остаться — тогда
        # повторяем.
        alive = rnd is None or rnd.active > 0 or rnd.problem is not None
        if auto_minutes and alive:
            _schedule_orders_job(context.job_queue, chat_id, auto_minutes)


async def _place_batch(query, context, chat_id: int, token: str, send) -> None:
    batch = _order_batches.pop(token, None)
    if batch is None or batch.chat_id != chat_id:
        await send("Эта кнопка уже нажата или устарела. Свежий план: /orders")
        return
    age = time.time() - batch.created_at
    if age > ORDERS_TICKET_TTL_SECONDS:
        await send(
            f"План посчитан {age / 60:.0f} мин назад — цены уже могли уйти. "
            "Ничего не ставлю. Свежий план: /orders"
        )
        return
    try:
        await query.edit_message_reply_markup(reply_markup=None)
    except Exception:
        pass

    budget_cents, max_count, auto_minutes = await _order_limits(chat_id)
    await send(f"Ставлю {len(batch.tickets)} ордер(ов) на CSFloat…")
    outcome = await order_desk.place(
        chat_id, batch.tickets, budget_cents=budget_cents, max_count=max_count,
    )

    lines = ["<b>Ордера на CSFloat</b>"]
    if outcome.placed:
        lines.append(f"✅ Поставлено {len(outcome.placed)}:")
        for t, order in outcome.placed:
            # Перед постановкой стакан перечитан (order_desk._price_now), и
            # цена могла сдвинуться против плана — говорим об этом прямо.
            moved = (
                f", в плане было {_usd(t.price_cents)} — стакан сдвинулся"
                if order.price_cents != t.price_cents else ""
            )
            profit = buy_orders.profit_pct_at(order.price_cents, t.steam_price_cents)
            lines.append(
                f"• <code>{html_module.escape(t.market_hash_name)}</code> — "
                f"{_usd(order.price_cents)} (потолок {_usd(t.ceiling_cents)}, "
                f"прибыль {profit:.0f}%{moved})"
            )
    if outcome.filled_now:
        lines.append(f"⚡ Купилось сразу {len(outcome.filled_now)}:")
        for t in outcome.filled_now:
            lines.append(
                f"• <code>{html_module.escape(t.market_hash_name)}</code> — до "
                f"{_usd(t.price_cents)}. Продавец пришлёт трейд в Steam — прими его"
            )
    if outcome.refused:
        lines.append(f"⏭ Не поставлено {len(outcome.refused)}:")
        for t, why in outcome.refused:
            lines.append(
                f"• <code>{html_module.escape(t.market_hash_name)}</code> — "
                f"{html_module.escape(why)}"
            )
    if outcome.stopped:
        lines.append(f"⛔ Остановился: {html_module.escape(outcome.stopped)}")
    lines.append("")
    lines.append(
        f"В ботовых ордерах теперь {_usd(outcome.committed_cents)} "
        f"({outcome.count} шт.) из бюджета {_usd(budget_cents)}. "
        f"Баланс CSFloat: {_usd(outcome.balance_cents)}."
    )
    if outcome.placed:
        lines.append(
            f"Сверка со стаканом — раз в {auto_minutes} мин." if auto_minutes
            else "Автоподдержка выключена: /autoorders 30 — включить."
        )
    lines.append("Все ордера: /myorders · снять: /cancelorders")
    for chunk in _chunk_lines(lines):
        await send(scan_errors.scrub(chunk), parse_mode="HTML",
                   disable_web_page_preview=True)

    if outcome.placed and auto_minutes:
        _schedule_orders_job(context.application.job_queue, chat_id, auto_minutes)


async def orders_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Кнопки ордеров: поставить план, сверить сейчас, снять."""
    query = update.callback_query
    await query.answer()
    chat_id = query.message.chat.id
    parts = (query.data or "").split("|", 2)
    parts += [""] * (3 - len(parts))
    _, action, arg = parts

    # Отвечаем в чат напрямую, а не ответом на сообщение с кнопкой: кнопку
    # «Сверить сейчас» могут нажать через пару суток, а на сообщения старше
    # 48 часов Telegram отвечать уже не даёт.
    async def send(text: str, **kwargs):
        return await context.bot.send_message(chat_id=chat_id, text=text, **kwargs)

    if order_desk.busy(chat_id):
        await send(
            "С ордерами уже идёт работа (постановка или сверка) — подожди, "
            "пока она закончится."
        )
        return
    if action == "place":
        await _place_batch(query, context, chat_id, arg, send)
    elif action == "check":
        await send("Сверяю ботовые ордера со стаканом…")
        rnd = await _orders_round(chat_id)
        if not rnd.events and not rnd.problem and rnd.active == 0:
            await send("Ботовых ордеров нет — сверять нечего.")
            return
        lines = _round_lines(rnd, title="Сверка ордеров")
        if not rnd.events and not rnd.problem:
            lines.insert(1, "Всё стоит как надо — переставлять нечего.")
        for chunk in _chunk_lines(lines):
            await send(chunk, parse_mode="HTML", disable_web_page_preview=True)
    elif action == "cancel":
        try:
            await query.edit_message_reply_markup(reply_markup=None)
        except Exception:
            pass
        await send("Снимаю ордера…")
        if arg == "all":
            result = await order_desk.cancel(chat_id, include_manual=True)
        elif arg == "bot":
            result = await order_desk.cancel(chat_id)
        else:
            result = await order_desk.cancel(chat_id, ids=[arg])
        await send("\n".join(_cancel_lines(result)), parse_mode="HTML")


def _cancel_lines(result: order_desk.CancelOutcome) -> list[str]:
    lines = []
    if result.cancelled:
        lines.append(f"🗑 Снято {len(result.cancelled)}:")
        lines += [
            f"• <code>{html_module.escape(o.market_hash_name or o.order_id)}</code> — "
            f"{_usd(o.price_cents)}" for o in result.cancelled
        ]
    if result.failed:
        lines.append(f"❌ Не снялось {len(result.failed)}:")
        lines += [
            f"• <code>{html_module.escape(o.market_hash_name or o.order_id)}</code> — "
            f"{html_module.escape(why)}" for o, why in result.failed
        ]
    if result.problem:
        lines.append(f"⚠️ {html_module.escape(scan_errors.scrub(result.problem))}")
    if not lines:
        lines.append("Снимать нечего — таких ордеров нет.")
    return lines


async def trades_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """/trades — выгрузить все сделки CSFloat (покупки и продажи) файлом CSV."""
    await update.message.reply_text("Читаю сделки с CSFloat…")
    rows: list[dict] = []
    notes: list[str] = []
    async with aiohttp.ClientSession() as session:
        for role, word in (("buyer", "покупки"), ("seller", "продажи")):
            part, problem = await csfloat_client.my_trades(session, role)
            rows.extend(part)
            if problem:
                notes.append(f"⚠️ {word} прочитаны не все: {scan_errors.scrub(problem)}")
    if not rows:
        await update.message.reply_text(
            "\n".join(notes) or "Сделок на CSFloat не нашлось."
        )
        return
    rows.sort(key=lambda r: str(r["создана_utc"]))
    text = io.StringIO()
    writer = csv.DictWriter(text, fieldnames=csfloat_client.TRADE_COLUMNS)
    writer.writeheader()
    writer.writerows(rows)
    bought = sum(1 for r in rows if r["сторона"] == "покупка")
    caption = f"Сделки CSFloat: покупок {bought}, продаж {len(rows) - bought}."
    if notes:
        caption += "\n" + "\n".join(notes)
    await update.message.reply_document(
        # utf-8-sig — чтобы Excel открыл кириллицу без кракозябр.
        document=io.BytesIO(text.getvalue().encode("utf-8-sig")),
        filename="csfloat_trades.csv",
        caption=caption[:1000],
    )


async def myorders(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """/myorders — все ордера на CSFloat: ботовые и ручные, баланс, бюджет."""
    chat_id = update.effective_chat.id
    try:
        snap = await order_desk.snapshot(chat_id)
    except (CSFloatError, CSFloatRateLimited) as e:
        await update.message.reply_text(
            f"⚠️ Ордера с CSFloat не прочитаны: {scan_errors.scrub(str(e))}"
        )
        return

    budget_cents, max_count, auto_minutes = await _order_limits(chat_id)
    registry = snap.registry or {}
    now = time.time()
    _myorders_view[chat_id] = [o.order_id for o in snap.orders]

    bot_cents = sum(o.price_cents * o.qty for o in snap.orders if o.order_id in registry)
    bot_count = sum(1 for o in snap.orders if o.order_id in registry)
    all_cents = sum(o.price_cents * o.qty for o in snap.orders)
    lines = [
        f"<b>Ордера на CSFloat</b> — {len(snap.orders)} шт. на {_usd(all_cents)}",
        f"Ботовых {bot_count} на {_usd(bot_cents)} из бюджета {_usd(budget_cents)} "
        f"(лимит {max_count} шт.). Баланс CSFloat: {_usd(snap.balance_cents)}.",
    ]
    if snap.registry is None:
        lines.append("⚠️ Реестр бота не прочитан — какие ордера ботовые, сейчас не видно.")
    if not snap.orders:
        lines.append("")
        lines.append("Ордеров нет. Найти, что поставить: /orders")
    for i, o in enumerate(snap.orders, 1):
        entry = registry.get(o.order_id)
        name = html_module.escape(o.market_hash_name or "ордер с условиями")
        qty = f" ×{o.qty}" if o.qty > 1 else ""
        if entry:
            age_h = (now - float(entry.get("placed_at") or now)) / 3600
            moved = int(entry.get("reprices") or 0)
            # Потолок — с последней сверки (с медианой за месяц), а не с
            # постановки: тот бывал посчитан от пика и выше цены, по которой
            # бот ордер на самом деле держит.
            median = entry.get("month_median")
            basis = ""
            if median:
                basis = (" (от месячной цены прайс-листа " if
                         entry.get("month_median_from") == order_desk.PRICELIST
                         else " (от медианы Steam ") + f"{_usd(median)})"
            lines.append(
                f"{i}. 🤖 <code>{name}</code> — {_usd(o.price_cents)}{qty} · "
                f"потолок {_usd(entry.get('ceiling_now') or entry.get('ceiling'))}{basis}"
                f" · стоит {age_h:.0f} ч"
                + (f" · переставлен {moved} раз" if moved else "")
                + (" · ⚠️ обошли выше потолка" if entry.get("outbid_noted") else "")
            )
        else:
            lines.append(
                f"{i}. ✋ <code>{name}</code> — {_usd(o.price_cents)}{qty} (ручной — "
                "бот его не трогает)"
            )
    next_in = _next_run_in(context.job_queue, f"{ORDERS_JOB_PREFIX}{chat_id}")
    lines.append("")
    if auto_minutes:
        lines.append(
            f"Сверка со стаканом раз в {auto_minutes} мин"
            + (f", следующая через {next_in / 60:.0f} мин." if next_in is not None
               else " — сейчас не запланирована (ботовых ордеров не было).")
        )
    else:
        lines.append("Автоподдержка выключена: /autoorders 30 — включить.")
    lines.append(
        "Снять: /cancelorders — все ботовые, /cancelorders 2 — один по номеру, "
        "/cancelorders все — вообще все, и ручные."
    )

    keyboard = None
    if bot_count:
        keyboard = InlineKeyboardMarkup([[
            InlineKeyboardButton("🔄 Сверить сейчас", callback_data=f"{ORDER_CB}|check|"),
        ]])
    chunks = _chunk_lines(lines)
    for n, chunk in enumerate(chunks):
        await update.message.reply_text(
            chunk, parse_mode="HTML", disable_web_page_preview=True,
            reply_markup=keyboard if n == len(chunks) - 1 else None,
        )


async def cancelorders(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """
    /cancelorders — снять ботовые ордера (с подтверждением).
    /cancelorders 2 — снять второй из последнего /myorders.
    /cancelorders все — снять вообще все, и ручные тоже (с подтверждением).
    """
    chat_id = update.effective_chat.id
    args = [a.lower() for a in (context.args or [])]
    if order_desk.busy(chat_id):
        await update.message.reply_text(
            "С ордерами уже идёт работа — подожди, пока она закончится."
        )
        return

    if args and args[0].isdigit():
        view = _myorders_view.get(chat_id)
        index = int(args[0])
        if not view:
            await update.message.reply_text(
                "Номер берётся из списка /myorders — открой его сначала."
            )
            return
        if not 1 <= index <= len(view):
            await update.message.reply_text(
                f"В последнем /myorders номера от 1 до {len(view)}."
            )
            return
        result = await order_desk.cancel(chat_id, ids=[view[index - 1]])
        await update.message.reply_text(
            "\n".join(_cancel_lines(result)), parse_mode="HTML",
        )
        return

    include_manual = bool(args) and args[0] in ("все", "всё", "all")
    try:
        snap = await order_desk.snapshot(chat_id)
    except (CSFloatError, CSFloatRateLimited) as e:
        await update.message.reply_text(
            f"⚠️ Ордера с CSFloat не прочитаны: {scan_errors.scrub(str(e))}"
        )
        return
    registry = snap.registry or {}
    targets = (snap.orders if include_manual
               else [o for o in snap.orders if o.order_id in registry])
    if not include_manual and snap.registry is None:
        await update.message.reply_text(
            "⚠️ Реестр бота не прочитан — не знаю, какие ордера ботовые. "
            "Снять конкретный: /myorders, потом /cancelorders <номер>."
        )
        return
    if not targets:
        await update.message.reply_text(
            "Снимать нечего: " + ("ордеров на CSFloat нет." if include_manual
                                  else "ботовых ордеров нет. Все ордера: /myorders")
        )
        return
    total = sum(o.price_cents * o.qty for o in targets)
    what = "ВСЕ ордера, включая ручные" if include_manual else "все ботовые ордера"
    keyboard = InlineKeyboardMarkup([[InlineKeyboardButton(
        f"🗑 Снять {len(targets)} шт. на {_usd(total)}",
        callback_data=f"{ORDER_CB}|cancel|{'all' if include_manual else 'bot'}",
    )]])
    await update.message.reply_text(
        f"Снять {what}: {len(targets)} шт. на {_usd(total)}?",
        reply_markup=keyboard,
    )


async def fresh_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """/fresh [часы] — сколько часов цена Steam считается свежей для постановки ордеров."""
    chat_id = update.effective_chat.id
    saved = await get_order_settings(chat_id)
    args = context.args or []
    if not args:
        window = _orders_fresh_seconds(saved)
        snapshot = await steam_snapshot.latest()
        quotes = snapshot.quotes if snapshot else None
        lines = [f"<b>Окно свежести цены Steam:</b> {_age_label(window)}"
                 + (" (умолчание)" if not saved.get("fresh_hours") else "")]
        if math.isinf(window) and snapshot is not None and snapshot.prices:
            lines.append(f"Цены основного снимка тоже годятся: {len(snapshot.prices)} "
                         f"предметов, снят {snapshot.age_hours():.0f} ч назад")
        if quotes:
            now = time.time()
            ages = sorted(now - row[2] for row in quotes.values())
            inside = sum(1 for a in ages if a <= window)
            lines.append(
                f"Котировок из файла: {len(quotes)}, самые свежие {_age_label(ages[0])} "
                f"назад; в окне сейчас {inside}"
            )
        else:
            lines.append("Файла свежих котировок в боте нет.")
        lines += [
            "",
            "Это про то, по какой цене Steam бот ставит ордера. Живой ответ Steam "
            "всегда подходит; если его нет (Steam блокирует адрес бота), берутся "
            "котировки из присланного файла, пока они не старше окна.",
            f"Поменять: <code>/fresh 3</code> — три часа (до {steam_snapshot.MAX_AGE_HOURS:.0f} ч). "
            "Без ограничений по времени: <code>/fresh без</code>. "
            "Вернуть полчаса: <code>/fresh сброс</code>",
        ]
        await update.message.reply_text("\n".join(lines), parse_mode="HTML")
        return
    word = args[0].lower()
    if word in _FRESH_UNLIMITED_WORDS:
        await set_order_setting(chat_id, "fresh_hours", FRESH_UNLIMITED)
        await update.message.reply_text(
            "Готово: ограничений по времени нет. /orders берёт цену Steam любого "
            "возраста — живую, из файла котировок или из основного снимка, — а объём "
            "продаж и медиану из файла тоже без срока.\n"
            "⚠️ Старая цена Steam может сильно отличаться от сегодняшней: ордер "
            "встанет по расчёту на неё. Вернуть полчаса: /fresh сброс"
        )
        return
    if word in _OFF_WORDS or word in ("сброс", "reset", "default"):
        await set_order_setting(chat_id, "fresh_hours", None)
        await update.message.reply_text(
            f"Окно свежести сброшено: снова {_age_label(ORDERS_STEAM_MAX_AGE)}."
        )
        return
    try:
        hours = float(word.replace(",", ".").rstrip("чh"))
    except ValueError:
        await update.message.reply_text(
            "Не разобрал. Напиши число часов: /fresh 3, /fresh без или /fresh сброс."
        )
        return
    if not 0.1 <= hours <= steam_snapshot.MAX_AGE_HOURS:
        await update.message.reply_text(
            f"Окно — от 0.1 до {steam_snapshot.MAX_AGE_HOURS:.0f} часов: дальше цены "
            "снимка бот всё равно не использует."
        )
        return
    await set_order_setting(chat_id, "fresh_hours", hours)
    await update.message.reply_text(
        f"Готово: цена Steam для ордеров считается свежей {_age_label(hours * 3600)}. "
        "Чем больше окно, тем старее цена, по которой ставятся деньги. "
        "Искать ордера: /orders"
    )


async def orderbudget(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """/orderbudget [$всего] [макс шт] — предохранители настоящих ордеров."""
    chat_id = update.effective_chat.id
    args = context.args or []
    budget_cents, max_count, _ = await _order_limits(chat_id)
    if not args:
        await update.message.reply_text(
            f"<b>Предохранители ордеров</b>\n"
            f"• всего в ботовых ордерах — не больше <b>{_usd(budget_cents)}</b>\n"
            f"• ботовых ордеров разом — не больше <b>{max_count}</b>\n"
            f"• один ордер — не дороже верхней границы /setorders\n\n"
            f"Задать: <code>/orderbudget 150 15</code> — $150 на всё, до 15 ордеров.\n"
            f"Бюджет считает и поднятия цен при перестановке: обойдённый ордер не "
            f"поднимется, если не влезает.",
            parse_mode="HTML",
        )
        return
    try:
        new_budget, set_budget = _order_arg(args[0])
        new_count, set_count = (
            _order_arg(args[1], integer=True) if len(args) > 1 else (None, False)
        )
    except ValueError:
        await update.message.reply_text("Не разобрал числа. Пример: /orderbudget 150 15")
        return
    if set_budget and new_budget < 0:
        await update.message.reply_text("Бюджет не бывает отрицательным.")
        return
    if set_count and new_count < 1:
        await update.message.reply_text("Ордеров нужно хотя бы 1. Остановить всё: /cancelorders")
        return
    if set_budget:
        await set_order_setting(chat_id, "budget", float(new_budget))
    if set_count:
        await set_order_setting(chat_id, "max_count", int(new_count))
    budget_cents, max_count, _ = await _order_limits(chat_id)
    await update.message.reply_text(
        f"Готово: в ботовых ордерах не больше {_usd(budget_cents)}, "
        f"разом не больше {max_count} шт. Уже стоящие ордера не снимаются — "
        f"предохранитель действует на новые и на подъём цен."
    )


async def autoorders(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """/autoorders [минут|выкл|сейчас] — сверка ботовых ордеров со стаканом."""
    chat_id = update.effective_chat.id
    args = [a.lower() for a in (context.args or [])]
    _, _, auto_minutes = await _order_limits(chat_id)
    jq = context.application.job_queue

    if not args:
        next_in = _next_run_in(jq, f"{ORDERS_JOB_PREFIX}{chat_id}")
        state = (
            f"раз в {auto_minutes} мин"
            + (f", следующая через {next_in / 60:.0f} мин" if next_in is not None
               else " (ждёт первой постановки)")
            if auto_minutes else "выключена"
        )
        await update.message.reply_text(
            f"<b>Автоподдержка ордеров</b>: {state}.\n\n"
            "Что делает: сверяет ботовые ордера со стаканом. Обошли — встаёт на "
            "шаг выше, но не выше потолка прибыли и бюджета; переплачиваем — "
            "снижает; Steam подешевел — снижает до нового потолка; исполнился — "
            "сообщает. Ручные ордера не трогает.\n\n"
            "<code>/autoorders 30</code> — раз в 30 мин (от "
            f"{order_desk.MIN_AUTO_MINUTES})\n"
            "<code>/autoorders сейчас</code> — сверить прямо сейчас\n"
            "<code>/autoorders выкл</code> — выключить",
            parse_mode="HTML",
        )
        return

    if args[0] in _OFF_WORDS:
        await set_order_setting(chat_id, "auto_minutes", 0)
        _schedule_orders_job(jq, chat_id, 0)
        await update.message.reply_text(
            "⏹ Автоподдержка ордеров выключена. Ордера стоят как стоят; "
            "обойдённые бот больше не переставит. Включить: /autoorders 30"
        )
        return

    if args[0] in ("сейчас", "now"):
        if order_desk.busy(chat_id):
            await update.message.reply_text("Сверка уже идёт — подожди.")
            return
        await update.message.reply_text("Сверяю ботовые ордера со стаканом…")
        rnd = await _orders_round(chat_id)
        if not rnd.events and not rnd.problem and rnd.active == 0:
            await update.message.reply_text("Ботовых ордеров нет — сверять нечего.")
            return
        lines = _round_lines(rnd, title="Сверка ордеров")
        if not rnd.events and not rnd.problem:
            lines.insert(1, "Всё стоит как надо — переставлять нечего.")
        for chunk in _chunk_lines(lines):
            await update.message.reply_text(chunk, parse_mode="HTML",
                                            disable_web_page_preview=True)
        return

    try:
        minutes = float(args[0].replace(",", "."))
    except ValueError:
        await update.message.reply_text(
            "Не разобрал. Примеры: /autoorders 30, /autoorders выкл, /autoorders сейчас"
        )
        return
    if minutes < order_desk.MIN_AUTO_MINUTES:
        await update.message.reply_text(
            f"Не чаще раза в {order_desk.MIN_AUTO_MINUTES} мин: каждая сверка — "
            "запрос к CSFloat на каждый ордер, а квота у ключа общая со сканом."
        )
        return
    await set_order_setting(chat_id, "auto_minutes", int(minutes))
    _schedule_orders_job(jq, chat_id, int(minutes))
    await update.message.reply_text(
        f"Автоподдержка: раз в {int(minutes)} мин. Первая сверка — через "
        f"{int(minutes)} мин; прямо сейчас: /autoorders сейчас"
    )


async def csfloatapi(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """
    /csfloatapi — что из API CSFloat доступно нашему ключу.

    Зачем команда. В документации CSFloat описаны три ручки (список лотов, один
    лот, выставить лот на продажу) — покупки среди них нет. Но на
    /me/buy-orders сервер отвечает кодом 27 «authorization not set», а не 404,
    то есть ручка есть, просто недокументированная. Пустит ли туда наш ключ,
    можно узнать одним живым запросом — и сделать его больше некому: у CSFloat
    закрыт доступ из среды разработки, а браузер телефона не умеет выставлять
    заголовок Authorization.

    Только чтение: GET и ничего кроме. Ордера не создаются, покупки не
    совершаются, баланс не тратится.
    """
    await update.message.reply_text("Спрашиваю CSFloat, что доступно ключу…")
    try:
        results = await csfloat_client.probe()
    except CSFloatError as e:
        await update.message.reply_text(f"⚠️ {e}")
        return

    lines = [f"<b>Ключ:</b> {csfloat_client.key_fingerprint()}", ""]
    verdicts: list[str] = []
    for path, why, status, body, route, limits in results:
        if status is None:
            mark = "⚠️"
        elif status == 200:
            mark = "✅"
        elif status in (401, 403):
            mark = "🔒"
        elif status == 404:
            mark = "❌"
        else:
            mark = "❔"
        lines.append(f"{mark} <code>{html_module.escape(path)}</code> — {why}")
        lines.append(f"   HTTP {status if status is not None else '—'} "
                     f"({route}, {html_module.escape(limits)}): "
                     f"{html_module.escape(body[:160])}")

        # 429 читается только вместе с остатком квоты.
        #
        # CSFloat отвечает «Please disable your VPN or try a different
        # network, too many requests» — и это ДВА разных обвинения в одной
        # фразе. Первое лечится только сменой адреса, второе проходит само за
        # час, и выводы из них противоположные. Пока мы гадали, чинили не то.
        if status == 429:
            if "остаток 0 " in limits or limits.startswith("остаток 0"):
                verdicts.append(
                    f"<code>{html_module.escape(path)}</code>: 429 при "
                    f"<b>нулевом остатке</b> — это КВОТА, а не репутация "
                    f"адреса. Окно выбрано (его почти целиком съедает автоскан "
                    f"арбитража), надо ждать сброса или освободить квоту: "
                    f"реже прогон либо меньше ARB_TARGET_LISTINGS. Смена "
                    f"адреса тут не поможет вообще."
                )
            elif limits.startswith("остаток"):
                verdicts.append(
                    f"<code>{html_module.escape(path)}</code>: 429 при "
                    f"<b>целом окне</b> ({html_module.escape(limits)}) — "
                    f"значит дело не в частоте, а в РЕПУТАЦИИ адреса: "
                    f"датацентровый IP Render считают VPN. Лечится только "
                    f"другим исходящим адресом, то есть рабочим прокси."
                )
            else:
                verdicts.append(
                    f"<code>{html_module.escape(path)}</code>: 429 без "
                    f"заголовков лимита — по такому ответу отличить квоту от "
                    f"репутации нельзя, но отсутствие заголовков само по себе "
                    f"чаще встречалось у антибота, а не у честной квоты."
                )

    if verdicts:
        lines.append("")
        lines.append("<b>Что это значит:</b>")
        lines.extend(f"• {v}" for v in verdicts)

    lines.append("")
    lines.append(
        "✅ — ключа хватает. 🔒 — ручка есть, но нужен другой способ входа "
        "(скорее всего куки сессии). ❌ — ручки нет вовсе."
    )
    await update.message.reply_text(
        scan_errors.scrub("\n".join(lines)), parse_mode="HTML",
        disable_web_page_preview=True,
    )


_PROFILE_WORDS = {"профиль", "profile", "замер", "-p"}


async def scanall(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """
    /scanall — сканировать весь вотчлист прямо сейчас, не дожидаясь расписания.
    /scanall профиль — то же самое плюс разбивка по фазам и счётчики запросов.
    /scanall заново — забыть просмотренное и открыть лоты у всех предметов снова
    (нужно, если изменились пороги: уже просмотренные лоты сами не перепроверяются).

    Замер идёт ВСЕГДА (это несколько счётчиков, они ничего не стоят), «профиль»
    только показывает его в чат. Так разбивка есть и у автосканов — в журнале,
    — и её не приходится специально воспроизводить, когда что-то тормозит.
    """
    chat_id = update.effective_chat.id
    want_profile = bool(context.args) and context.args[0].lower() in _PROFILE_WORDS
    restart = bool(context.args) and context.args[0].lower() == "заново"
    # ОДНО чтение на всю команду — и объявленное число, и план, и подсказка
    # про /hot берутся из него. См. storage.get_watchlist_bundle о том, почему
    # шесть независимых походов за одной записью давали три разных ответа.
    bundle = await get_watchlist_bundle(chat_id)
    if bundle.get("degraded"):
        await update.message.reply_text(
            "Не удалось прочитать список из хранилища — скан отменён, чтобы не "
            "отчитаться по неполной копии. Попробуй ещё раз."
        )
        return
    sticker_items, st_a = _drop_stattrak(bundle["items"])
    float_items, st_b = _drop_stattrak(bundle["float_items"])
    items = set(sticker_items) | set(float_items)
    if not items and (st_a or st_b):
        await update.message.reply_text(
            f"В списках только StatTrak-предметы ({st_a + st_b} шт.), а они сейчас "
            "исключены из сканов. Сканировать нечего."
        )
        return
    if not items:
        await update.message.reply_text(
            "Оба списка пусты. Добавь предметы: /watch <предмет1>, <предмет2>, ... "
            "(охота по стикерам) или /float <предмет> (охота за флоатом)."
        )
        return
    if chat_id in _watchlist_running:
        await update.message.reply_text(SCAN_RUNNING_TEXT)
        return
    cooldown = blocking_cooldown()
    if cooldown > 0:
        # Без этого лога отказ был неотличим в Render от штатного sendMessage —
        # ровно то, что сбивало с толку при разборе "почему /scanall ничего не
        # делает": в логе не было ни слова "Steam", ни слова "кулдаун".
        log.info(
            "scanall: chat_id=%s отказ — кулдаун Steam (listings) ещё %.0f мин",
            chat_id, cooldown / 60,
        )
        await update.message.reply_text(
            f"Steam на кулдауне после 429 (это временный бан IP, который продлевается от новых "
            f"попыток) — ещё {cooldown / 60:.0f} мин. Попробуй после этого.\n"
            f"{COOLDOWN_HINT}"
        )
        return

    if restart:
        market_watch.state(chat_id).items.clear()
    log.info(
        "scanall: chat_id=%s начинаю скан %s предмет(ов)%s",
        chat_id, len(items), " (с профилем)" if want_profile else "",
    )
    # Про профиль говорим СРАЗУ. Он приходит только после прогона, а прогон
    # идёт минуты — без этой строки нельзя отличить «флаг не распознан» от
    # «ещё не досчитал», и выглядит это как будто профиль не работает.
    note = (
        f"Начинаю скан {len(items)} предмет(ов): сначала цены у всех, потом лоты там, "
        "где появилось новое."
    )
    unfinished = sum(1 for name in items if not market_watch.state(chat_id).is_done(name))
    if unfinished:
        note += f"\nПервый глубокий проход: осталось {unfinished}, он займёт несколько прогонов."
    if want_profile:
        note += "\n📊 Профиль пришлю в конце, вместе с «Готово»."
    await update.message.reply_text(note)
    # Ручной запуск: пауза короче фоновой — человек ждёт ответа, а разовый
    # всплеск на пару минут Steam переносит (в отличие от круглосуточного
    # потока, см. MANUAL_REQUEST_INTERVAL).
    report = await _run_watchlist_scan(
        context.bot, chat_id, request_interval=MANUAL_REQUEST_INTERVAL, mode=SCAN_ALL,
        # Тот же набор, по которому только что объявлено число предметов.
        bundle=bundle,
    )
    # None сюда дойти не должен: списки непустые и "уже идёт" отсеяно выше,
    # но проверка дешёвая, а падать на отчёте о завершении не хочется.
    await update.message.reply_text(_format_scan_done(report) if report is not None else "Готово.")
    if want_profile and report is not None and report.profile is not None:
        text = report.profile.render(
            wall=report.wall, workers=report.workers,
            interval=report.interval, throttle=report.throttle,
            lanes=report.lanes, retries=report.retries,
            lock_wait=report.lock_wait,
        )
        for chunk in _chunk_lines(text.split("\n")):
            try:
                await update.message.reply_text(chunk, parse_mode="HTML")
            except Exception:
                # Разметку Telegram может не принять (незакрытый тег, спецсимвол
                # в имени предмета). Замер важнее оформления: шлём как есть.
                # Молча проглотить нельзя — снаружи это выглядит как «профиль
                # не работает», и именно так мы этот случай и нашли.
                log.exception("scanall: профиль не ушёл с разметкой, шлю текстом")
                await update.message.reply_text(chunk)


# Слова, которыми просят только проблемы, а не весь лог.
_LOG_PROBLEM_WORDS = {"ошибки", "ошибка", "проблемы", "errors", "error", "warn", "warnings"}

# Сколько строк отдавать по умолчанию. Полный файл бывает в мегабайты, а
# отвечает на вопрос обычно хвост — с него и начинают.
LOG_DEFAULT_LINES = 2000


async def logs_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """
    /logs                — последние строки лога файлом
    /logs 500            — последние 500 строк
    /logs ошибки         — только WARNING и выше (с трейсбеками)
    /logs ошибки 200     — то же, последние 200 строк
    /logs всё            — весь файл целиком

    Зачем команда. Бот живёт на Render, и до сих пор единственным способом
    посмотреть, что случилось, была панель Render: открыть, найти нужный
    кусок глазами, скопировать руками. Панель показывает хвост и режет
    длинные строки, поэтому диагностика регулярно приходила обрезанной.

    Секреты из лога вычищаются на выходе (logsetup): файл уходит в чат, то
    есть наружу, а в логи попадают адреса прокси вместе с паролями.
    """
    args = [a.lower() for a in context.args]

    if args and args[0] in ("github", "гитхаб", "гит", "выгрузи", "push"):
        if not logship.enabled():
            # Печатаем именно status(): он говорит, КАКАЯ из двух переменных
            # не видна и не подобралась ли похожая с опечаткой в имени. Общая
            # фраза «не настроена» на этот вопрос не отвечает, а он и есть
            # единственный интересный.
            await update.message.reply_text(
                f"{logship.status()}\n\n"
                f"Репозиторий обязан быть ПРИВАТНЫМ: в логе id чата, весь "
                f"вотчлист, хосты прокси и трейсбеки, а история git хранит все "
                f"версии.\n"
                f"Токену нужно право Contents: Read and write именно на него.\n"
                f"Ключ присылать сюда не надо — он задаётся только на Render."
            )
            return
        try:
            note = await logship.ship(logsetup.dump(), note="по команде")
        except logship.LogShipError as e:
            await update.message.reply_text(str(e))
            return
        await update.message.reply_text(note, disable_web_page_preview=True)
        return

    min_level = logging.WARNING if any(a in _LOG_PROBLEM_WORDS for a in args) else None
    everything = any(a in ("всё", "все", "all", "полный") for a in args)

    lines = None if everything else LOG_DEFAULT_LINES
    for a in args:
        if a.isdigit():
            lines = int(a)
            break

    payload = logsetup.dump(lines=lines, min_level=min_level)
    body = payload.decode("utf-8", "replace").strip()
    if not body:
        st = logsetup.stats()
        await update.message.reply_text(
            "Лог пуст.\n"
            + ("Только ошибки не нашлись — это хорошая новость."
               if min_level else
               f"Файл {st['file']}, в памяти {st['ring_lines']} строк.")
        )
        return

    st = logsetup.stats()
    what = "только предупреждения и ошибки" if min_level else "все строки"
    caption = (
        f"Лог: {what}, {body.count(chr(10)) + 1} строк.\n"
        f"Файл на диске {st['file_bytes'] / 1024:.0f} КБ, в памяти "
        f"{st['ring_lines']} из {st['ring_capacity']} строк."
    )

    buf = io.BytesIO(payload)
    buf.name = "dextrade.log"
    await update.message.reply_document(document=buf, filename="dextrade.log", caption=caption)


LOG_SHIP_JOB_NAME = "logship"


async def log_ship_job(context: ContextTypes.DEFAULT_TYPE):
    """
    Выгрузка лога ПО СОБЫТИЮ: проснулись, посмотрели, были ли новые строки.

    Раньше выгрузка шла по таймеру и коммитила независимо от того, случилось
    что-нибудь или нет. Теперь просыпаемся часто, но пишем только когда есть
    что писать — тихий бот не оставляет в репозитории ни одного коммита, а
    шумный доносит новости в пределах минуты.

    Пауза между пробуждениями и есть верхняя граница задержки. Меньше минуты
    ставить незачем: каждая выгрузка — коммит, а строки всё равно копятся.

    Сбой выгрузки НЕ должен ничего ронять и не должен спамить в чат: это
    вспомогательная функция, и её поломка не повод мешать работе бота.
    """
    try:
        if logsetup.has_new_records():
            new_text = logsetup.unshipped()
            if new_text.strip():
                note = await logship.append(new_text, note="новые строки")
                # Отмечаем только после успешной записи: упади она сейчас,
                # эти строки должны уехать со следующей попыткой, а не
                # пропасть навсегда.
                logsetup.mark_shipped()
                log.info("logship: %s", note)
    except logship.LogShipError as e:
        log.warning("logship: %s", e)
    except Exception:
        log.exception("logship: непредвиденная ошибка выгрузки")
    finally:
        context.job_queue.run_once(
            log_ship_job,
            when=logship.MIN_GAP_SECONDS,
            name=LOG_SHIP_JOB_NAME,
        )


async def pricefile(update: Update, context: ContextTypes.DEFAULT_TYPE):
    chat_id = update.effective_chat.id
    _pricefile_mode.add(chat_id)
    await update.message.reply_text(
        "Ок, жду прайс-лист стикеров — присылай JSON-файл(ы) с "
        "market/search/render (категория стикеров). Каждый файл сразу сольётся "
        "в общий прайс-лист.\n"
        f"Сейчас в прайс-листе {manual_prices_count()} цен.\n"
        "Когда закончишь — пришли /scan или /scanfile, чтобы вернуться к обычному сканированию."
    )


async def clearprices(update: Update, context: ContextTypes.DEFAULT_TYPE):
    count = clear_manual_prices()
    await update.message.reply_text(f"Прайс-лист стикеров очищен (было {count} записей). Можно загружать заново через /pricefile.")


# Куда вернуть файл со списком имён. Ключ — начало имени файла, ровно того,
# который бот сам и выдаёт (_send_names_file): watchlist_635.txt,
# floatlist_12.txt, hotlist_3.txt.
_NAMES_FILE_ROUTES = {
    "watchlist": ("watch", "обычный вотчлист"),
    "floatlist": ("floatadd", "список охоты за флоатом"),
    "hotlist": ("hot", "приоритетный список"),
}


def _is_csfloat_table(text: str) -> bool:
    """Таблица цен CSFloat (cs2_*_csfloat*.csv) — её шапка называет колонки CSFloat."""
    first = next((line for line in text.lstrip("\ufeff").splitlines() if line.strip()), "")
    head = first.lower()
    return "market_hash_name" in head and "csfloat" in head


def _names_from_file(text: str) -> list[str] | None:
    """
    Имена предметов из текстового файла — или None, если это не он.

    Формат тот же, что выдаёт _send_names_file: одно имя в строке, без
    номеров и шапки. Файл, выгруженный ботом, возвращается в него же без
    единой правки — это и есть перенос списка между базами.

    Как отличаем от JSON. Признак простой и надёжный: в JSON есть фигурные
    скобки, в списке имён их нет никогда. Ошибиться в безопасную сторону тут
    важнее точности: приняв JSON за список имён, мы насоздавали бы мусорных
    записей, а приняв список за JSON — всего лишь покажем прежнюю ошибку.
    """
    if "{" in text or "}" in text:
        return None
    names = [line.strip() for line in text.splitlines()]
    names = [n for n in names if n and not n.startswith("#")]
    if not names:
        return None
    # Таблица (CSV через «;» или табуляцию) — не список имён: в market_hash_name
    # таких символов не бывает. Без этой проверки присланная таблица цен ушла бы
    # в вотчлист целиком — полторы тысячи «предметов» с ценами в названии.
    if sum(1 for n in names if ";" in n or "\t" in n) >= max(1, len(names) // 2):
        return None
    # У market_hash_name всегда есть степень износа в скобках либо «|» —
    # случайный текстовый файл под это не подойдёт.
    looks_right = sum(1 for n in names if "|" in n or "(" in n)
    return names if looks_right >= max(1, len(names) // 2) else None


async def _absorb_names_file(update, context, filename: str, names: list[str]) -> None:
    """
    Добавить имена из файла в нужный список.

    Куда — решает имя файла, а имя файла бот выдал сам: watchlist_635.txt
    уходит в вотчлист, floatlist_*.txt в охоту за флоатом, hotlist_*.txt в
    приоритетные. То есть выгруженный файл возвращается туда, откуда взят,
    без единого аргумента от человека. Незнакомое имя — в обычный вотчлист,
    и мы прямо говорим, куда положили.

    Добавляем ЧУЖИМИ руками: подставляем имена в context.args и зовём ту же
    команду, что и при вводе с клавиатуры. Иначе пришлось бы повторить всю её
    логику — разбор названий, степень износа, дубликаты, отчёт, — и две копии
    разошлись бы на первой же правке. Сцепка «склеить через запятую, потом
    разрезать по пробелам» точная: " ".join(x.split(" ")) == x.
    """
    stem = filename.rsplit("/", 1)[-1].lower()
    handler_name, human = "watch", "обычный вотчлист"
    for prefix, (name, label) in _NAMES_FILE_ROUTES.items():
        if stem.startswith(prefix):
            handler_name, human = name, label
            break

    handler = globals()[handler_name if handler_name != "hot" else "hot_cmd"]

    await update.message.reply_text(
        f"Файл распознан: {len(names)} предмет(ов) -> {human}. Добавляю…"
    )
    context.args = (", ".join(names)).split(" ")
    await handler(update, context)


async def _snapshot_stability(chat_id: int, snapshot) -> tuple[dict[str, int], float]:
    """Сколько скинов снимка стабильны за месяц по порогу чата — и сам порог."""
    saved = await get_order_settings(chat_id)
    threshold = (saved.get("max_month_spread")
                 if saved.get("max_month_spread") is not None
                 else buy_orders.DEFAULT_MAX_MONTH_SPREAD_PCT)
    details = await get_csgotrader_price_details() or {}
    counts = {"стабильных": 0, "гуляют": 0, "история не сходится с ценой": 0,
              "нет истории за месяц": 0}
    for name, (cents, _) in snapshot.prices.items():
        sp = details.get(name)
        spread = sp.month_spread_pct if sp else None
        month_avg = sp.windows.get("last_30d") if sp else None
        if spread is None:
            counts["нет истории за месяц"] += 1
        elif month_avg and not (buy_orders.HISTORY_RATIO_MIN <= cents / 100 / month_avg
                                <= buy_orders.HISTORY_RATIO_MAX):
            counts["история не сходится с ценой"] += 1
        elif spread <= threshold:
            counts["стабильных"] += 1
        else:
            counts["гуляют"] += 1
    return counts, threshold


def _snapshot_lines(snapshot, counts: dict[str, int], threshold: float) -> list[str]:
    usable = snapshot.age_hours() <= steam_snapshot.MAX_AGE_HOURS
    lines = [
        f"• {html_module.escape(snapshot.describe())}",
        f"• стабильность за месяц (разброс средних за сутки, неделю и месяц до "
        f"{threshold:g}%): " + ", ".join(f"{k} {v}" for k, v in counts.items()),
    ]
    if usable:
        lines.append(
            "• /orders выбирает кандидатов по этим ценам; перед постановкой "
            "цена всё равно проверяется живым запросом к Steam"
        )
    # Объём и медиана работают и при старых ценах (steam_snapshot.current).
    if snapshot.volumes:
        lines.append(
            f"• продажи за сутки — у {len(snapshot.volumes)} предметов: /orders "
            "берёт их, когда живой Steam объём не отдаёт, и сразу отсеивает "
            "малопродаваемые (годятся "
            f"{steam_snapshot.volume_limit_text()})"
        )
    if snapshot.medians:
        lines.append(
            f"• медиана сделок за месяц — у {len(snapshot.medians)} предметов: "
            "/orders и поддержка ордеров считают цену Steam не выше неё (годится "
            f"{steam_snapshot.volume_limit_text()})"
        )
    else:
        lines.append(
            "• ⚠️ медиан сделок за месяц в файле нет (колонка «медиана_30д_$») — "
            "без них /orders планов не строит: нижний лот бывает пиком"
        )
    if usable:
        lines.append(
            f"• цены годятся ещё {steam_snapshot.MAX_AGE_HOURS - snapshot.age_hours():.0f} ч, "
            "потом цену Steam бот возьмёт из прайс-листа, а объём и медиана "
            "из файла останутся"
        )
    elif snapshot.volumes or snapshot.medians:
        lines.append(
            f"• цены в файле старше {steam_snapshot.MAX_AGE_HOURS:.0f} ч — цену Steam "
            "бот берёт из прайс-листа, объём и медиана из файла работают"
        )
    else:
        lines.append(
            f"⚠️ старше {steam_snapshot.MAX_AGE_HOURS:.0f} ч, а объёма и медиан в "
            "файле нет — для отбора не используется. Пришли свежий файл"
        )
    return lines


async def _absorb_steam_quotes(update, quotes: dict) -> None:
    """Принять файл свежих котировок Steam: дописать к снимку и сказать, как их использовать."""
    chat_id = update.effective_chat.id
    snapshot = await steam_snapshot.latest()
    if snapshot is None:
        await update.message.reply_text(
            "Файл котировок читается, но дописать его не к чему: в боте нет "
            "основного снимка цен Steam. Сначала пришли cs2_skins_steam_prices_history.csv."
        )
        return
    merged = steam_snapshot.merge_quotes(snapshot, quotes)
    try:
        await steam_snapshot.save(merged)
    except StorageUnavailable as e:
        await update.message.reply_text(
            f"⚠️ Файл прочитан ({len(quotes)} котировок), но не сохранён: "
            f"{scan_errors.scrub(str(e))}. Попробуй прислать ещё раз."
        )
        return
    now = time.time()
    ages = sorted((now - row[3]) for row in quotes.values())
    window = _orders_fresh_seconds(await get_order_settings(chat_id))
    lines = [
        f"✅ <b>Принял свежие котировки Steam: {len(quotes)} предметов</b>",
        f"• снятые {_age_label(ages[0])}–{_age_label(ages[-1])} назад",
        f"• /orders возьмёт их как свежую цену Steam, пока они не старше окна — "
        f"сейчас оно <b>{_age_label(window)}</b>",
    ]
    if ages[0] > window:
        lines.append(
            "• ⚠️ даже самая свежая уже старше окна — поставь окно побольше, "
            f"например <code>/fresh {max(1, int(ages[-1] / 3600) + 1)}</code>"
        )
    elif ages[-1] > window:
        lines.append(
            f"• часть котировок старше окна и не пригодится: <code>/fresh "
            f"{max(1, int(ages[-1] / 3600) + 1)}</code> возьмёт все"
        )
    lines.append("Окно: /fresh. Искать ордера: /orders")
    await update.message.reply_text("\n".join(lines), parse_mode="HTML")


async def _absorb_steam_snapshot(update, snapshot) -> None:
    """Принять присланный снимок цен Steam и сказать, что в нём."""
    chat_id = update.effective_chat.id
    try:
        await steam_snapshot.save(snapshot)
    except StorageUnavailable as e:
        await update.message.reply_text(
            f"⚠️ Файл прочитан ({len(snapshot.prices)} цен), но не сохранён: "
            f"{scan_errors.scrub(str(e))}. Попробуй прислать ещё раз."
        )
        return
    counts, threshold = await _snapshot_stability(chat_id, snapshot)
    await update.message.reply_text(
        "\n".join(["✅ <b>Принял снимок цен Steam</b>"]
                  + _snapshot_lines(snapshot, counts, threshold)),
        parse_mode="HTML",
    )


async def steamprices(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """/steamprices — какой снимок цен Steam у бота и насколько он свежий."""
    chat_id = update.effective_chat.id
    snapshot = await steam_snapshot.latest()
    if snapshot is None:
        await update.message.reply_text(
            "Снимка цен Steam нет — /orders отбирает кандидатов по средним "
            "прайс-листа, а они обычно на треть выше рынка.\n\n"
            "Как загрузить: перешли сюда файл cs2_skins_steam_prices_history.csv "
            "(полный, со всеми скинами). Бот сам посчитает стабильность цен "
            "за месяц по каждому."
        )
        return
    counts, threshold = await _snapshot_stability(chat_id, snapshot)
    await update.message.reply_text(
        "\n".join(["<b>Снимок цен Steam</b>"]
                  + _snapshot_lines(snapshot, counts, threshold)
                  + ["", "Обновить: перешли свежий cs2_skins_steam_prices_history.csv"]),
        parse_mode="HTML",
    )


# Файл цен Steam весит 2–3 МБ: за стандартные 5 секунд на чтение Telegram его
# не всегда успевает отдать — человек получал «Не смог прочитать файл как
# JSON: Timed out». Даём минуту и одну повторную попытку.
DOCUMENT_DOWNLOAD_TIMEOUT = 60


async def _download_document(bot, file_id: str) -> bytes:
    for attempt in (1, 2):
        try:
            tg_file = await bot.get_file(file_id, read_timeout=DOCUMENT_DOWNLOAD_TIMEOUT)
            return bytes(await tg_file.download_as_bytearray(
                read_timeout=DOCUMENT_DOWNLOAD_TIMEOUT))
        except TimedOut:
            if attempt == 2:
                raise
            log.warning("файл из Telegram не скачался за %d с — пробую ещё раз",
                        DOCUMENT_DOWNLOAD_TIMEOUT)
    raise AssertionError("unreachable")


async def _restore_from_rdb(update, raw: bytes) -> None:
    """
    Перенос базы из резервной копии Upstash (.rdb) — см. rdb_restore.

    Пишем только в пустую базу и только копию, где есть данные самого
    отправителя: бот открыт всем, и иначе любой мог бы прислать свой файл и
    затереть чужие ордера и настройки.
    """
    chat_id = update.effective_chat.id
    try:
        data = rdb_restore.restorable(rdb_restore.parse(raw))
    except rdb_restore.RdbError as e:
        await update.message.reply_text(f"Похоже на резервную копию Upstash, но разобрать не вышло: {e}")
        return
    mine = [f"{p}{chat_id}".encode() for p in (
        storage.DEFAULTS_KEY_PREFIX, storage.BOT_ORDERS_KEY_PREFIX, storage.WATCHLIST_KEY_PREFIX)]
    if not any(k in data for k in mine):
        await update.message.reply_text(
            "В этой резервной копии нет данных этого чата — восстанавливать её отсюда не буду."
        )
        return
    try:
        if await storage.has_chat_data():
            await update.message.reply_text(
                "База бота уже не пустая — копию поверх живых данных не пишу. "
                "Восстановление — только в новую, пустую базу."
            )
            return
        written = await storage.restore_keys(data)
    except Exception as e:
        await update.message.reply_text(f"⚠️ Восстановить не вышло: {e}")
        return
    orders_raw = data.get(f"{storage.BOT_ORDERS_KEY_PREFIX}{chat_id}".encode())
    try:
        orders = len(json.loads(orders_raw[1])) if orders_raw else 0
    except (ValueError, TypeError):
        orders = 0
    log.info("rdb: восстановлено %d ключей из резервной копии (чат %s)", written, chat_id)
    await update.message.reply_text(
        f"✅ Восстановил базу из резервной копии: {written} ключей — ордера бота "
        f"({orders}), настройки, вотчлист, снимок цен Steam.\n\n"
        "Перезапусти сервис в Render (Manual Deploy → Restart service), чтобы бот "
        "заново подхватил ордера и расписания."
    )


async def handle_document(update: Update, context: ContextTypes.DEFAULT_TYPE):
    chat_id = update.effective_chat.id
    document = update.message.document
    filename = (document.file_name or "").lower()
    try:
        raw = await _download_document(context.bot, document.file_id)
        if raw[:5] == b"REDIS":
            await _restore_from_rdb(update, raw)
            return

        # PDF (частый случай на мобильных: "Печать -> Сохранить как PDF"
        # вместо обычного скачивания файла) — вытаскиваем текст через pdftotext
        # и склеиваем строки, разорванные печатным макетом, перед парсингом JSON.
        is_pdf = raw[:4] == b"%PDF" or filename.endswith(".pdf")
        if is_pdf:
            # Асинхронно и с таймаутом: subprocess.run держал весь бот, пока
            # pdftotext работал, а на кривом файле мог не вернуться вовсе.
            with tempfile.NamedTemporaryFile(suffix=".pdf") as tmp_pdf:
                tmp_pdf.write(raw)
                tmp_pdf.flush()
                proc = await asyncio.create_subprocess_exec(
                    "pdftotext", "-raw", tmp_pdf.name, "-",
                    stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
                )
                try:
                    out, err = await asyncio.wait_for(proc.communicate(), timeout=PDFTOTEXT_TIMEOUT)
                except asyncio.TimeoutError:
                    proc.kill()
                    await proc.wait()
                    raise ValueError(
                        f"PDF не разобрался за {PDFTOTEXT_TIMEOUT:.0f} с — пришли файл JSON"
                    ) from None
            if proc.returncode != 0:
                raise ValueError(f"не удалось извлечь текст из PDF: {err.decode(errors='replace')}")
            text = out.decode("utf-8", errors="replace")
            # pdftotext переносит длинные строки — склеиваем всё в одну строку,
            # JSON без переносов внутри строковых значений парсится нормально
            text = "".join(line.strip() for line in text.splitlines())
            # при печати страницы с встроенным JSON-viewer'ом браузера (Chrome/Firefox)
            # плавающая панель инструментов ("Автоформатировать", "Копировать" и т.п.)
            # попадает в текстовый слой PDF прямо посреди JSON-строк, ломая парсинг —
            # вычищаем известные подписи этой панели
            for artifact in (
                "Автоформатировать", "Свернуть все", "Развернуть все",
                "Развернуть всё", "Свернуть всё", "Необработанные данные",
                "Отфильтровать JSON", "Скопировать", "Копировать", "Сохранить как",
                "Заголовки", "Pretty Print", "Raw Data", "Save As", "Copy",
                "Collapse All", "Expand All", "Filter JSON",
            ):
                text = text.replace(artifact, "")
        else:
            text = None
            for enc in ("utf-8", "utf-8-sig", "cp1251", "latin-1"):
                try:
                    text = raw.decode(enc)
                    break
                except UnicodeDecodeError:
                    continue
            if text is None:
                raise ValueError("не удалось определить кодировку файла")
            text = text.strip()

        # Снимок цен Steam (cs2_skins_steam_prices_history.csv/.json) — ДО
        # разбора списка имён. В строках снимка есть «|», и разбор списка
        # принял бы пятнадцать тысяч строк цен за предметы для вотчлиста.
        if not is_pdf:
            try:
                quotes = steam_snapshot.parse_quotes(text)
            except steam_snapshot.SnapshotError as e:
                await update.message.reply_text(
                    f"Похоже на файл котировок Steam, но принять его не могу: {e}"
                )
                return
            if quotes is not None:
                await _absorb_steam_quotes(update, quotes)
                return
            try:
                snapshot = steam_snapshot.parse(text)
            except steam_snapshot.SnapshotError as e:
                await update.message.reply_text(
                    f"Похоже на файл цен Steam, но принять его не могу: {e}"
                )
                return
            if snapshot is not None:
                await _absorb_steam_snapshot(update, snapshot)
                return
            if _is_csfloat_table(text):
                await update.message.reply_text(
                    "Это таблица цен CSFloat — боту её присылать не нужно: цены "
                    "CSFloat он сам скачивает раз в 30 минут из того же "
                    "прайс-листа (возраст видно в шапке отчёта /orders). "
                    "Таблица — чтобы смотреть глазами.\n\n"
                    "Боту нужен только файл цен Steam — "
                    "cs2_skins_steam_prices_history.csv."
                )
                return

        # Список имён — это не JSON, и разбирать его как JSON не надо.
        #
        # Проверяем ДО извлечения JSON-объекта: иначе файл со списком уходил
        # в ветку «в файле не найден JSON-объект», и единственный способ
        # вернуть выгруженный список был скопировать его руками.
        pending_names = _names_from_file(text)
        if pending_names is not None:
            data = None
        else:
            # если файл (HTML-страница целиком или PDF с шапкой браузера) содержит
            # что-то до/после JSON — вытаскиваем именно JSON-объект
            if not text.startswith("{"):
                start = text.find("{")
                end = text.rfind("}")
                if start == -1 or end == -1 or end <= start:
                    raise ValueError("в файле не найден JSON-объект (похоже, это не тот файл)")
                text = text[start:end + 1]

            data = json.loads(text)
    except TimedOut:
        await update.message.reply_text(
            "Telegram не отдал файл и за минуту — перешли его ещё раз."
        )
        return
    except Exception as e:
        await update.message.reply_text(
            f"Не смог прочитать файл как JSON: {e}\n\n"
            f"Присылай либо сохранённый .json (Ctrl+S -> Текстовый файл), либо "
            f"PDF, сохранённый через «Печать -> Сохранить как PDF» с той же страницы, "
            f"либо .txt со списком предметов (одно имя в строке) — такой файл "
            f"выдают /watchlist файл, /float файл и /hot файл."
        )
        return

    # Файл со списком имён добавляем в тот список, из которого он выгружен.
    if pending_names is not None:
        await _absorb_names_file(update, context, filename, pending_names)
        return

    # Режим "жду прайс-лист стикеров" включается командой /pricefile —
    # больше не гадаем по форме JSON, пользователь явно говорит, что сейчас пришлёт.
    if chat_id in _pricefile_mode:
        results_list = data.get("results")
        if not (isinstance(results_list, list) and results_list and isinstance(results_list[0], dict)):
            await update.message.reply_text(
                f"Включён режим /pricefile, но в файле нет списка \"results\" с записями. "
                f"Ключи верхнего уровня в файле: {list(data.keys())}\n"
                f"Убедись, что это именно market/search/render (категория стикеров), не листинги."
            )
            return

        sample = results_list[0]
        log.info("handle_document(pricefile): поля первого элемента: %s", list(sample.keys()))

        items = {}
        skipped = 0
        for r in results_list:
            name = (
                r.get("hash_name")
                or r.get("market_hash_name")
                or (r.get("asset_description") or {}).get("market_hash_name")
                or r.get("name")
            )
            price = None
            if r.get("sell_price") is not None:
                price = r["sell_price"] / 100.0
            elif r.get("sell_price_text"):
                digits = "".join(c for c in r["sell_price_text"] if c.isdigit() or c == ".")
                try:
                    price = float(digits)
                except ValueError:
                    price = None

            if name and price is not None:
                items[html_module.unescape(name)] = price
            else:
                skipped += 1

        if not items:
            await update.message.reply_text(
                f"Не смог вытащить имя/цену ни из одной из {len(results_list)} записей. "
                f"Поля первого элемента: {list(sample.keys())}\n"
                f"Перешли это разработчику для донастройки парсинга."
            )
            return

        merged = ingest_manual_prices(items)
        total_count = data.get("total_count", len(results_list))
        start = data.get("start", 0)
        msg = (
            f"Прайс-лист стикеров: сохранено {len(items)} цен ({merged} новых/изменённых), "
            f"всего в прайс-листе теперь {manual_prices_count()}. "
            f"Это позиции {start}-{start + len(results_list)} из {total_count} по этому запросу.\n"
            f"Пришли следующую страницу (start={start + len(results_list)}) — режим /pricefile всё ещё активен.\n"
            f"Закончил — пришли /scan или /scanfile, чтобы вернуться к обычному сканированию."
        )
        if skipped:
            msg += f"\n({skipped} записей пропущено — не нашлось имени/цены)"
        await update.message.reply_text(msg)
        return

    total_count = data.get("total_count", 0)
    html = data.get("results_html", "")
    # используем start/pagesize, которые прислал сам Steam в файле — так можно
    # стартовать с любой страницы, а не только с первой (start=0)
    page_start = data.get("start", 0)
    page_size = data.get("pagesize", RENDER_COUNT)
    new_listings = _parse_listings_html(html)

    session = _file_sessions.get(chat_id)
    if session is None:
        # файл прислан без /scanfile — заводим сессию сама на лету, доставая
        # название предмета прямо из присланного HTML (нужно только для
        # ссылки на следующую страницу; параметры фильтра — по умолчанию)
        name_m = re.search(r'market_listing_item_name"[^>]*>([^<]+)<', html)
        market_hash_name = html_module.unescape(name_m.group(1)).strip() if name_m else None
        def_min, def_max = await _get_defaults(chat_id)
        session = {
            "market_hash_name": market_hash_name,
            "min_value": def_min,
            "max_markup": def_max,
            "listings": [],
            "next_start": 0,
            "total_count": None,
        }
        _file_sessions[chat_id] = session
        await update.message.reply_text(
            f"Файл принят без команды, начинаю сбор «{market_hash_name or 'предмет'}» "
            f"с параметрами по умолчанию (мин$ стикеров={def_min:.0f}, макс наценка={def_max:.0f}%).\n"
            f"Сменить пороги: /start → Пороги → Стикеры. "
            f"Или задать разово: /scanfile <ссылка> [мин$] [макс%]."
        )

    session["listings"].extend(new_listings)
    session["total_count"] = total_count
    session["next_start"] = page_start + page_size

    got = len(session["listings"])

    # парсим сразу же, не дожидаясь остальных страниц — с каждым новым файлом
    # список офферов пересчитывается заново на всех собранных к этому моменту лотах
    await _run_analysis(
        update, session["listings"], session["min_value"], session["max_markup"], session["market_hash_name"]
    )

    if session["next_start"] >= total_count:
        await update.message.reply_text(f"Все лоты собраны ({got} из {total_count}).")
        del _file_sessions[chat_id]
    elif session["market_hash_name"]:
        next_url = render_url(session["market_hash_name"], session["next_start"])
        second_start = session["next_start"] + RENDER_COUNT
        lines = [f"Собрано {got} из {total_count}. Когда будет время — вот следующая страница:\n{next_url}"]
        if second_start < total_count:
            second_url = render_url(session["market_hash_name"], second_start)
            lines.append(f"\nИ ещё одна следом, чтобы не бегать по одной:\n{second_url}")
        lines.append("\n(необязательно сразу — можно прислать в любой момент).")
        await update.message.reply_text("".join(lines))
    else:
        await update.message.reply_text(
            f"Собрано {got} из {total_count}, но не смог понять название предмета из файла, "
            f"чтобы дать ссылку на следующую страницу. Начни через /scanfile <ссылка>."
        )


def _fmt_mins(seconds: float) -> str:
    """Человеческая длительность: секунды не нужны, часы читаются лучше минут."""
    if seconds <= 0:
        return "сейчас"
    minutes = seconds / 60
    if minutes < 60:
        return f"{minutes:.0f} мин"
    return f"{minutes / 60:.1f} ч"


def _next_run_in(job_queue, name: str) -> float | None:
    """Сколько секунд до следующего запуска джобы, либо None если её нет."""
    jobs = job_queue.get_jobs_by_name(name) if job_queue else []
    if not jobs:
        return None
    try:
        return max(0.0, (jobs[0].next_t - dt.datetime.now(dt.timezone.utc)).total_seconds())
    except Exception:
        return None


async def status(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """/status — старое имя, живёт как алиас. Смысл — в разделе «Состояние» меню /start."""
    for chunk in _chunk_lines(await _status_lines(update.effective_chat.id, context.job_queue)):
        await update.message.reply_text(chunk, parse_mode="HTML")


async def _status_lines(chat_id: int, jq) -> list[str]:
    """
    Одна сводка: что запущено, что на паузе, что на кулдауне, какие пороги
    отбора действуют.

    Появилась потому, что почти все вопросы при отладке были вида "почему
    ничего не приходит", а ответ приходилось собирать из логов Render: списки —
    в одной команде, пауза — во второй, кулдауны — вообще нигде. Здесь всё
    сразу и в одном месте.

    Возвращает строки, а не шлёт их: то же самое показывает раздел «Состояние»
    в меню, и рисовать его надо правкой существующего сообщения, а не новым.
    """
    sticker_items = await get_watchlist(chat_id)
    float_items = await get_float_watchlist(chat_id)
    paused = await get_watch_paused(chat_id)
    interval = await _get_watch_interval(chat_id)
    arb = await get_arb_settings(chat_id)
    def_min, def_max = await _get_defaults(chat_id)
    streak = await get_streak_markup(chat_id)
    p_lo, p_hi = await get_price_filter(chat_id)
    fn_from, f_lo, f_hi, bs_to = await get_float_ranges(chat_id)
    f_markup = await get_float_markup(chat_id)

    # Версия первой строкой: вопрос «а новая правка вообще доехала?» возникает
    # раньше всех прочих, а ответ на него до сих пор приходилось добывать
    # косвенно — по тому, изменился ли текст какого-нибудь сообщения.
    lines = [
        "📊 <b>Состояние</b>",
        f"<i>версия: {html_module.escape(deployed_version())}</i>",
        "",
    ]

    # --- Списки и автоскан -------------------------------------------------
    lines.append("<b>Списки</b>")
    lines.append(f"  Вотчлист (стикеры): {len(sticker_items)}")
    lines.append(f"  Охота за флоатом: {len(float_items)}")
    if not sticker_items and not float_items:
        lines.append("  ⚠️ оба пусты — сканировать нечего (/watch, /float)")

    lines.append("")
    lines.append("<b>Автоскан Steam</b>")
    if paused:
        lines.append("  ⏸ на паузе — /watch старт чтобы включить")
    else:
        nxt = _next_run_in(jq, f"{WATCHLIST_JOB_PREFIX}{chat_id}")
        when = f"следующий прогон через {_fmt_mins(nxt)}" if nxt is not None else "прогон не запланирован"
        lines.append(f"  ▶️ включён, {when} (интервал {interval:g} мин)")

    # --- Арбитраж ----------------------------------------------------------
    lines.append("")
    lines.append("<b>Арбитраж CSFloat</b>")
    if arb["min_discount"] is None:
        lines.append("  ⏹ выключен — /setarb 5 чтобы включить")
    else:
        nxt = _next_run_in(jq, f"{ARB_JOB_PREFIX}{chat_id}")
        when = f"проверка через {_fmt_mins(nxt)}" if nxt is not None else "проверка не запланирована"
        lines.append(f"  ▶️ включён: дешевле Steam на {arb['min_discount']:g}%+, {when}")
        if arb["sticker_markup"] is not None:
            lines.append(f"  наклейки: наценка ≤{arb['sticker_markup']:g}%")
        if arb["min_price"] is not None or arb["max_price"] is not None:
            lo = f"${arb['min_price']:.2f}" if arb["min_price"] is not None else "—"
            hi = f"${arb['max_price']:.2f}" if arb["max_price"] is not None else "—"
            lines.append(f"  цена лота: {lo} … {hi}")
        if arb["min_volume"] is not None:
            lines.append(f"  ликвидность: от {arb['min_volume']} продаж на Steam")

    # --- Доступ к площадкам ------------------------------------------------
    # Ровно то, чего не хватало: "почему /scanall отказывает" и "почему
    # арбитраж молчит" — оба ответа тут.
    lines.append("")
    lines.append("<b>Доступ к площадкам</b>")
    for scope, label in (("listings", "Steam, листинги"), ("pricing", "Steam, цены стикеров")):
        cd = steam_cooldown_remaining(scope)
        lines.append(
            f"  {label}: "
            + (f"⏸ кулдаун ещё {_fmt_mins(cd)} (/reset)" if cd > 0 else "✅ свободен")
        )
    cf = csfloat_client.cooldown_remaining()
    if not csfloat_client.csfloat_enabled():
        lines.append("  CSFloat: ⚠️ нет ключа (CSFLOAT_API_KEY)")
    else:
        lines.append("  CSFloat: " + (f"⏸ кулдаун ещё {_fmt_mins(cf)} (/setarb сброс)" if cf > 0 else "✅ свободен"))
        lines.append(f"  маршрут CSFloat: {csfloat_client.route_description()}")
        proxy_problem = csfloat_client.http_proxy_problem()
        if proxy_problem:
            lines.append(f"  ⚠️ прокси настроен неверно: {proxy_problem}")
        if STEAM_POOL.enabled():
            lines.append(f"  прокси для Steam: {STEAM_POOL.describe()}")
        # Остаток квоты — то самое число, которое отличает «порог слишком
        # строгий» от «скан не дошёл до данных». Пока его не было видно, эти
        # два случая выглядели в чате одинаково: бот просто молчал.
        budget = csfloat_client.budget_description()
        if budget:
            lines.append(f"  квота CSFloat: {budget}")
        # Отдельной строкой: общий ли счётчик у ручек ордеров с поиском лотов,
        # ещё не выяснено (см. csfloat_client._orders_budget).
        orders_budget = csfloat_client.orders_budget_description()
        if orders_budget:
            lines.append(f"  лимит ручек ордеров: {orders_budget}")
        next_check = _next_run_in(jq, f"{ORDERS_JOB_PREFIX}{chat_id}")
        if next_check is not None:
            lines.append(
                f"  ордера CSFloat: сверка через {_fmt_mins(next_check)} (/myorders)"
            )

    # --- Пороги отбора -----------------------------------------------------
    lines.append("")
    lines.append("<b>Пороги отбора</b>")
    lines.append(f"  Стикеры: от ${def_min:.0f}, наценка ≤{def_max:g}%")
    if streak is not None:
        lines.append(f"  Стрик ({STREAK_THRESHOLD}+ подряд): наценка ≤{streak:g}%")
    ratio = await get_sticker_ratio(chat_id)
    if ratio is not None:
        lines.append(f"  Вес наклеек: дороже скина в {ratio:g} раз")
    if p_lo is not None or p_hi is not None:
        lo = f"${p_lo:.2f}" if p_lo is not None else "—"
        hi = f"${p_hi:.2f}" if p_hi is not None else "—"
        lines.append(f"  Цена лота: {lo} … {hi}")
    if f_lo is None or f_hi is None:
        lines.append("  Флоат: ⚠️ порог не задан — охота за флоатом не идёт (/setfloatfilter 0.01 0.99)")
    else:
        extra = f", наценка ≤{f_markup:g}%" if f_markup is not None else ""
        lines.append(f"  Флоат: {_float_condition(fn_from, f_lo, f_hi, bs_to)}{extra}")

    # --- Площадки ----------------------------------------------------------
    lines.append("")
    lines.append("<b>Площадки (/markets)</b>")
    mk = await get_market_settings(chat_id)
    if mk["interval"]:
        nxt = _next_run_in(jq, f"{MARKETS_JOB_PREFIX}{chat_id}")
        when = f"прогон через {_fmt_mins(nxt)}" if nxt is not None else "прогон не запланирован"
        lines.append(f"  ▶️ автопрогон раз в {mk['interval']:g} мин, {when}")
    else:
        lines.append("  ⏹ автопрогон выключен — /markets 30 - 60 чтобы включить")
    mk_disc = mk["min_discount"] if mk["min_discount"] is not None else MARKETS_DEFAULT_DISCOUNT
    lines.append(f"  порог: дешевле Steam на {mk_disc:g}%+")
    if mk.get("max_count"):
        lines.append(f"  не больше {mk['max_count']:g} лотов на площадке")
    lines.append(f"  источник цен: {'SIH' if sih_client.enabled() else 'csgotrader'}")

    # --- Приоритет ---------------------------------------------------------
    # Отдельным блоком, потому что отвечает на вопрос, которого раньше не было
    # видно нигде: раз во сколько РЕАЛЬНО проверяется предмет. «Интервал 2 мин»
    # из блока автоскана — это пауза МЕЖДУ прогонами, а не период проверки.
    lines.append("")
    lines.append("<b>Приоритет (/hot)</b>")
    hot_items = await get_hot_watchlist(chat_id)
    lines.append(f"  приоритетных: {len(hot_items)}")
    for line in await _hot_status_lines(chat_id):
        lines.append("  " + line.strip())

    # --- Просадки ----------------------------------------------------------
    # Историю копит один общий процесс, а не чат, и растёт она неделями. Без
    # этой строки «почему /dips не показывает минимум» никак не выяснить:
    # снаружи накопление ничем себя не проявляет.
    lines.append("")
    lines.append("<b>Просадки (/dips)</b>")
    dip_settings = await get_dips_settings(chat_id)
    dip_drop = dip_settings["min_drop"] if dip_settings["min_drop"] is not None else DIPS_DEFAULT_DROP
    if dip_settings["interval"]:
        nxt = _next_run_in(jq, f"{DIPS_JOB_PREFIX}{chat_id}")
        when = f"прогон через {_fmt_mins(nxt)}" if nxt is not None else "прогон не запланирован"
        lines.append(f"  ▶️ автопрогон раз в {dip_settings['interval']:g} мин, {when}")
    else:
        lines.append("  ⏹ автопрогон выключен — /dips 30 60 чтобы включить")
    lines.append(f"  порог: дешевле месячной нормы на {dip_drop:g}%+")
    try:
        records = price_history.decode(await get_price_history())
    except Exception:
        records = {}
    tracked, mature, best_days = price_history.coverage(records, HISTORY_MATURE_DAYS)
    if mature:
        lines.append(f"  история цен: минимум готов у {mature} из {tracked} предметов")
    elif tracked:
        lines.append(
            f"  история цен: {tracked} предметов, накоплено {best_days} дн. "
            f"из {HISTORY_MATURE_DAYS} — минимума ещё нет"
        )
    else:
        lines.append("  история цен: пусто, первый срез — в течение суток")

    return lines


# ---------------------------------------------------------------------------
# Меню на кнопках
#
# Разделение простое: действия остались командами, пороги переехали сюда.
# Команду выигрывает частота — набрать /scanall быстрее, чем открыть меню и
# ткнуть. Кнопку выигрывает редкость плюс числовой параметр: пороги трогают
# раз в месяц, их восемнадцать, и синтаксис к следующему разу забывается.
# Подпись с примером в долларах прямо на экране объясняет порог так, как
# позиционные аргументы /setdefaults 5 7 не объяснят никогда.
#
# Старые команды никуда не делись и работают как раньше (см.
# _build_application) — меню их не заменяет, а даёт второй путь.
# ---------------------------------------------------------------------------

# Чат ждёт, что следующим сообщением придёт значение порога: chat_id -> key.
# Отдельно от _pending_search, потому что это разные ожидания и путать их
# нельзя: там ждут номер варианта предмета, здесь — число.
_pending_setting: dict[int, str] = {}

# Чат ждёт текст для операции меню: chat_id -> ключ из _MENU_INPUT.
# Третье ожидание, и снова отдельное. Все три просят «пришли сообщение», но
# ждут разного: номер варианта, число порога, название предмета. Свести их в
# одно поле означало бы применять ввод не туда при любой накладке.
_pending_input: dict[int, str] = {}


class MenuInput(NamedTuple):
    """
    Что делать с текстом, который пришёл после нажатия кнопки.

    handler — существующий обработчик команды, args — как из введённого текста
    собрать его context.args. Смысл в том, что кнопка НЕ несёт своей логики:
    она только спрашивает и передаёт в ту же команду, которую человек мог бы
    набрать руками. Поэтому меню нельзя рассинхронизировать с командами — это
    один и тот же код.
    """

    handler: object
    prompt: str
    args: object          # str -> list[str]
    back: str             # куда вернуть меню после выполнения


def _as_one_arg(text: str) -> list[str]:
    """Весь текст одним аргументом — так имена скинов с пробелами не рассыпаются."""
    return [text]


def _as_words(text: str) -> list[str]:
    return text.split()


def _as_removal(text: str) -> list[str]:
    """
    Номер предмета для удаления. Пользователь наверняка пришлёт просто «3»,
    а обработчик удаления как раз этого и ждёт, так что преобразование
    тривиальное — но оставлено явным, чтобы формат ввода был виден в таблице.
    """
    return text.split()


# Кнопка -> вопрос -> существующая команда. Ни одной новой бизнес-логики:
# меню только спрашивает и зовёт то же, что человек набрал бы руками.
_MENU_INPUT: dict[str, MenuInput] = {
    "w_add": MenuInput(
        watchadd,
        "Что добавить в вотчлист?\n\n"
        "Названия через запятую. Степень износа можно указать один раз "
        "последним элементом.\n"
        "Пример: <code>AK-47 | Redline, AWP | Asiimov, FT</code>",
        _as_one_arg, "watch",
    ),
    "w_del": MenuInput(
        watchdel,
        "Какой предмет убрать? Пришли его номер из списка.\n"
        "Пример: <code>3</code>",
        _as_removal, "watch",
    ),
    "f_add": MenuInput(
        floatadd,
        "Что добавить в список охоты за флоатом?\n\n"
        "Названия через запятую.\n"
        "Пример: <code>AWP | Asiimov (Field-Tested)</code>",
        _as_one_arg, "float",
    ),
    "f_del": MenuInput(
        floatdel,
        "Какой предмет убрать из списка флоата? Пришли его номер.\n"
        "Пример: <code>2</code>",
        _as_removal, "float",
    ),
    "f_check": MenuInput(
        floatcheck,
        "Какой скин проверить?\n\n"
        "Отвечает на вопрос, платят ли вообще за низкий флоат именно на нём — "
        "до того, как добавлять его в список.\n"
        "Пример: <code>AWP | Asiimov (Field-Tested)</code>",
        _as_one_arg, "float",
    ),
    "i_link": MenuInput(
        inv,
        "Пришли ссылку на профиль Steam.\n\n"
        "Инвентарь должен быть открыт.\n"
        "Пример: <code>https://steamcommunity.com/id/username</code>",
        _as_words, "inv",
    ),
    "i_watch": MenuInput(
        invwatch,
        "На сколько процентов должен подорожать предмет, чтобы сообщить?\n"
        "Пример: <code>15</code> (или <code>off</code>, чтобы выключить)",
        _as_words, "inv",
    ),
    "p_add": MenuInput(
        proxyadd,
        "Пришли адреса прокси.\n\n"
        "Сколько угодно за раз — через запятую, пробел или с новой строки.\n"
        "Формат: <code>http://логин:пароль@хост:порт</code>",
        _as_one_arg, "proxy",
    ),
}


class _MenuMessage:
    """
    Подменяет update.message для команд, запущенных кнопкой.

    Обработчики написаны под update.message.reply_text, а у callback-запроса
    message — это сообщение с самим меню, отвечать в которое неправильно:
    ответ должен прийти новым сообщением, а меню остаться на месте.
    """

    def __init__(self, chat_id: int, bot):
        self.chat_id = chat_id
        self.text = ""
        self._bot = bot

    async def reply_text(self, text, **kwargs):
        return await self._bot.send_message(chat_id=self.chat_id, text=text, **kwargs)

    async def reply_document(self, document, **kwargs):
        """
        Файлом умеют отвечать не только /logs, но и «список файлом» у /watch и
        /float. Без этого метода любая такая команда, запущенная КНОПКОЙ,
        падала бы на AttributeError — и падала бы тихо: у обработчиков есть
        общий except, который списывает сбой на «предмет не проверился».
        """
        return await self._bot.send_document(chat_id=self.chat_id, document=document, **kwargs)


class _MenuUpdate:
    """Переходник Update -> обработчик команды, когда команду запустили кнопкой."""

    def __init__(self, query, bot):
        self.callback_query = query
        self.effective_chat = query.message.chat
        self.effective_user = query.from_user
        self.message = _MenuMessage(query.message.chat.id, bot)


def _fmt_money(value) -> str:
    return "не задано" if value is None else f"${value:,.2f}".replace(",", " ")


def _fmt_pct(value) -> str:
    return "выключено" if value is None else f"{value:g}%"


async def _settings_snapshot(chat_id: int) -> dict[str, str]:
    """Текущее значение каждого порога человеческой строкой, по ключам menu.SETTINGS."""
    def_min, def_max = await _get_defaults(chat_id)
    streak = await get_streak_markup(chat_id)
    ratio = await get_sticker_ratio(chat_id)
    p_lo, p_hi = await get_price_filter(chat_id)
    fn_from, f_lo, f_hi, bs_to = await get_float_ranges(chat_id)
    f_markup = await get_float_markup(chat_id)
    arb = await get_arb_settings(chat_id)
    mk = await get_market_settings(chat_id)
    dp = await get_dips_settings(chat_id)
    watch_interval = await _get_watch_interval(chat_id)

    def pair(lo, hi, fmt=_fmt_money) -> str:
        if lo is None and hi is None:
            return "выключено"
        return f"{fmt(lo)} … {fmt(hi)}"

    def mk_value(key, default, fmt):
        value = mk[key] if mk[key] is not None else default
        return fmt(value)

    return {
        "st_min": _fmt_money(def_min),
        "st_markup": f"{def_max:g}% их цены",
        "st_streak": _fmt_pct(streak),
        "st_ratio": "выключено" if ratio is None else f"×{ratio:g}",
        "st_price": pair(p_lo, p_hi),
        "fl_range": (
            "выключено"
            if f_lo is None or f_hi is None
            else _float_condition(fn_from, f_lo, f_hi, bs_to)
        ),
        "fl_markup": _fmt_pct(f_markup),
        "ar_disc": _fmt_pct(arb["min_discount"]),
        "ar_int": f"{_arb_interval(arb):g} мин",
        "ar_price": pair(arb["min_price"], arb["max_price"]),
        "ar_vol": (
            "выключено"
            if arb["min_volume"] is None
            else f"от {arb['min_volume']} продаж"
        ),
        "ar_stick": _fmt_pct(arb["sticker_markup"]),
        "mk_disc": mk_value("min_discount", MARKETS_DEFAULT_DISCOUNT, _fmt_pct),
        "mk_max": mk_value("max_discount", market_prices.MAX_SANE_DISCOUNT_PCT, _fmt_pct),
        "mk_vol": mk_value("min_volume", MARKETS_MIN_VOLUME, lambda v: f"от {v:g} продаж"),
        "mk_profit": mk_value("min_profit", market_prices.MIN_NET_PROFIT, _fmt_money),
        "mk_price": mk_value("min_price", market_prices.MIN_MARKET_PRICE, _fmt_money),
        "mk_count": (
            "выключено" if mk["max_count"] is None
            else f"не больше {mk['max_count']:g}"
        ),
        "mk_interval": (
            "выключен" if not mk["interval"] else f"раз в {mk['interval']:g} мин"
        ),
        "dp_drop": f"{dp['min_drop'] if dp['min_drop'] is not None else DIPS_DEFAULT_DROP:g}%",
        # Ноль показываем как «выключено», а не как «от 0 шт/нед»: это и есть
        # выключенный фильтр, и человек должен видеть именно это слово.
        "dp_vol": (
            "выключено" if dp["min_volume"] == 0
            else f"от {dp['min_volume'] if dp['min_volume'] is not None else dips.DEFAULT_MIN_WEEK_VOLUME:g} шт/нед"
        ),
        "dp_price": pair(
            dp["min_price"] if dp["min_price"] is not None else dips.MIN_PRICE,
            dp["max_price"],
        ),
        "dp_int": (
            "выключен" if not dp["interval"] else f"раз в {dp['interval']:g} мин"
        ),
        "wt_int": f"{watch_interval:g} мин",
    }


def _parse_setting(setting: menu.Setting, raw: str):
    """
    Разобрать введённое значение. Бросает ValueError с человеческим текстом —
    он и уйдёт пользователю, поэтому формулировки тут не отладочные.

    Возвращает готовое к записи значение: число, пару чисел или None для
    «выключить».
    """
    text = raw.strip().lower().replace(",", ".").replace("$", "").replace("%", "")

    if text in ("off", "выкл", "выключить", "убрать", "-"):
        if not setting.can_off:
            raise ValueError(f"«{setting.label}» нельзя выключить — нужно число.")
        return None

    parts = text.split()

    if setting.kind in ("pair_money", "pair_float"):
        # Флоат принимает и четыре числа: FN от, FN до, BS от, BS до. Держать
        # для этого отдельный вид настройки незачем — форма та же, просто
        # границ вдвое больше.
        allowed = (2, 4) if setting.kind == "pair_float" else (2,)
        if len(parts) not in allowed:
            need = "два или четыре числа" if len(allowed) > 1 else "два числа"
            raise ValueError(f"Нужно {need} через пробел. Пример: {setting.example}")
        try:
            values = [float(x.replace(",", ".")) for x in parts]
        except ValueError:
            raise ValueError(f"Все значения должны быть числами. Пример: {setting.example}")
        if setting.kind == "pair_float":
            if any(not (0.0 <= v <= 1.0) for v in values):
                raise ValueError("Флоат — число от 0 до 1.")
            if len(values) == 2:
                fn_from, (fn_to, bs_from), bs_to = None, values, None
            else:
                fn_from, fn_to, bs_from, bs_to = values
                if fn_from >= fn_to:
                    raise ValueError("У FN нижняя граница должна быть меньше верхней.")
                if bs_from >= bs_to:
                    raise ValueError("У BS нижняя граница должна быть меньше верхней.")
            if fn_to >= bs_from:
                raise ValueError(
                    "Верхняя граница FN должна быть меньше нижней границы BS, "
                    "иначе диапазоны сливаются в один и фильтр ничего не отсекает."
                )
            return (fn_from, fn_to, bs_from, bs_to)
        lo, hi = values
        if lo > hi:
            raise ValueError("Минимум не может быть больше максимума.")
        return (lo, hi)

    if len(parts) != 1:
        raise ValueError(f"Нужно одно число. Пример: {setting.example}")
    try:
        value = float(parts[0])
    except ValueError:
        raise ValueError(f"{raw.strip()!r} — не число. Пример: {setting.example}")

    if setting.kind == "int":
        if value < 0:
            raise ValueError("Число не может быть отрицательным.")
        return int(value)
    if setting.kind in ("minutes", "ratio"):
        if value <= 0:
            raise ValueError("Значение должно быть больше нуля.")
        return value
    if value < 0:
        raise ValueError("Отрицательное значение не имеет смысла.")
    return value


async def _apply_setting(chat_id: int, key: str, value, context) -> str:
    """
    Записать порог и вернуть подтверждение.

    Здесь же — побочные эффекты расписания: интервалы и включение арбитража
    меняют джобы, и без пересоздания новое значение вступило бы в силу только
    после следующего прогона, то есть через старый интервал. На этом уже
    обжигались в /setinterval, поэтому повторяем то же и тут.
    """
    setting = menu.BY_KEY[key]
    jq = context.application.job_queue

    if key in ("st_min", "st_markup"):
        cur_min, cur_max = await _get_defaults(chat_id)
        if key == "st_min":
            await set_chat_defaults(chat_id, value, cur_max)
            return f"✅ Минимум наклеек на лоте: {_fmt_money(value)}"
        await set_chat_defaults(chat_id, cur_min, value)
        return (
            f"✅ Доплата за наклейки: не больше {value:g}% их цены.\n"
            f"Например: наклеек на $40 — берём лот, если он дороже голого скина "
            f"не больше чем на ${40 * value / 100:.2f}."
        )

    if key == "st_streak":
        await set_streak_markup(chat_id, value)
        return (
            "✅ Стрик-лоты снова по общему порогу."
            if value is None
            else f"✅ Доплата для стрик-лотов ({STREAK_THRESHOLD}+ подряд): ≤{value:g}%"
        )

    if key == "st_ratio":
        await set_sticker_ratio(chat_id, value)
        return (
            "✅ Фильтр по весу наклеек выключен."
            if value is None
            else f"✅ Наклейки должны быть дороже голого скина в {value:g} раз."
        )

    if key == "st_price":
        lo, hi = (None, None) if value is None else value
        await set_price_filter(chat_id, lo, hi)
        return (
            "✅ Фильтр цены лота убран."
            if value is None
            else f"✅ Цена лота: {_fmt_money(lo)} … {_fmt_money(hi)}"
        )

    if key == "fl_range":
        bounds = (None, None, None, None) if value is None else value
        await set_float_ranges(chat_id, *bounds)
        return (
            "✅ Охота за флоатом выключена."
            if value is None
            else f"✅ Ищу флоат: {_float_condition(*bounds)}."
        )

    if key == "fl_markup":
        await set_float_markup(chat_id, value)
        return (
            "✅ Ограничение по цене для флоат-находок убрано."
            if value is None
            else f"✅ Флоат-находка проходит, если дороже дешёвого лота не более чем на {value:g}%."
        )

    if key == "ar_disc":
        await set_arb_setting(chat_id, "min_discount", value)
        if value is None:
            for job in jq.get_jobs_by_name(f"{ARB_JOB_PREFIX}{chat_id}"):
                job.schedule_removal()
            return "✅ Арбитраж выключен."
        _schedule_arb_job(jq, chat_id, delay_minutes=0.2)
        return f"✅ Арбитраж включён: дешевле Steam минимум на {value:g}%. Первый прогон — сейчас."

    if key == "ar_int":
        await set_arb_setting(chat_id, "interval", value)
        arb = await get_arb_settings(chat_id)
        text = f"✅ Интервал автоскана арбитража: {value:g} мин."
        if arb["min_discount"] is not None:
            _schedule_arb_job(jq, chat_id, value)
            text += "\nРасписание обновлено."
        problem = _arb_budget_problem(value)
        if problem:
            text += "\n\n" + problem
        return text

    if key == "ar_price":
        lo, hi = (None, None) if value is None else value
        await set_arb_setting(chat_id, "min_price", lo)
        await set_arb_setting(chat_id, "max_price", hi)
        return (
            "✅ Ограничение по цене в арбитраже снято."
            if value is None
            else f"✅ Арбитраж: лоты {_fmt_money(lo)} … {_fmt_money(hi)}"
        )

    if key == "ar_vol":
        await set_arb_setting(chat_id, "min_volume", value)
        return (
            "✅ Фильтр ликвидности в арбитраже снят."
            if value is None
            else f"✅ Арбитраж: только предметы с {value}+ продаж на Steam."
        )

    if key == "ar_stick":
        await set_arb_setting(chat_id, "sticker_markup", value)
        return (
            "✅ Отбор по наклейкам в арбитраже выключен."
            if value is None
            else f"✅ Арбитраж: плюс лоты с доплатой за наклейки ≤{value:g}%."
        )

    if key == "mk_count":
        await set_market_setting(chat_id, "max_count", value)
        return (
            "✅ Фильтр по числу лотов снят."
            if value is None
            else f"✅ Площадки: только находки, где выставлено не больше {value} лотов."
        )

    if key == "mk_interval":
        await set_market_setting(chat_id, "interval", value)
        _reschedule_markets_job(jq, chat_id, value)
        return (
            "✅ Автопрогон площадок выключен."
            if value is None
            else f"✅ Площадки проверяются сами раз в {value:g} мин. "
                 "Присылаю только новые находки."
        )

    if key.startswith("mk_"):
        storage_key = {
            "mk_disc": "min_discount", "mk_max": "max_discount",
            "mk_vol": "min_volume", "mk_profit": "min_profit",
            "mk_price": "min_price",
        }[key]
        await set_market_setting(chat_id, storage_key, value)
        return f"✅ {setting.label}: {value:g}\n\nПроверить прямо сейчас: /markets"

    if key == "dp_int":
        await set_dips_setting(chat_id, "interval", value)
        _reschedule_dips_job(jq, chat_id, value)
        return (
            "✅ Автопрогон просадок выключен."
            if value is None
            else f"✅ Просадки проверяются сами раз в {value:g} мин. "
                 "Присылаю только новые находки."
        )

    if key == "dp_price":
        lo, hi = value if value is not None else (None, None)
        await set_dips_setting(chat_id, "min_price", lo)
        await set_dips_setting(chat_id, "max_price", hi)
        return (
            "✅ Фильтр цены для просадок снят."
            if value is None
            else f"✅ Просадки: только предметы {_fmt_money(lo)} … {_fmt_money(hi)}."
        )

    if key == "dp_vol":
        # None здесь означает «выключить», и записываем именно 0, а не None:
        # None в хранилище читается как «не задано» и вернул бы умолчание,
        # то есть кнопка «Выключить» молча включала бы фильтр обратно.
        await set_dips_setting(chat_id, "min_volume", 0 if value is None else value)
        return (
            "✅ Фильтр ликвидности выключен — покажу и то, что почти не торгуется."
            if value is None
            else f"✅ Просадки: только предметы, продающиеся от {value:g} шт/нед.\n"
                 f"<i>Steam отдаёт объём за сутки, недельный считается как "
                 f"суточный × 7 — это оценка по одному дню.</i>"
        )

    if key == "dp_drop":
        await set_dips_setting(chat_id, "min_drop", value)
        return f"✅ Просадка от нормы: {value:g}%\n\nПроверить прямо сейчас: /dips"

    if key == "wt_int":
        await set_watch_gap(chat_id, value)
        text = f"✅ Пауза между прогонами автоскана: {value:g} мин."
        if not await get_watch_paused(chat_id):
            _schedule_watchlist_job(jq, chat_id, value)
            text += "\nРасписание обновлено."
        return text

    raise ValueError(f"Неизвестный порог {key!r}")


# Сколько предметов сверять. Двадцати хватает с запасом: если расхождение
# систематическое (а отношение 2.3-2.7 держалось на 1290 предметах подряд —
# рынки так не расходятся, их разногласия случайны), постоянный множитель
# виден уже на десятке точек, а случайный разброс на них же рассыпается.
PRICECHECK_SAMPLE = envcfg.env_int("PRICECHECK_SAMPLE", 20)


# Насколько медиана может отойти от единицы, оставаясь объяснимой.
#
# Величины сравниваются РАЗНЫЕ, и небольшой перекос тут норма, а не поломка:
# в прайс-листе медиана состоявшихся продаж за сутки, а priceoverview отдаёт
# самую низкую заявку в стакане. Нижняя заявка по определению ниже медианы
# сделок, поэтому оценка систематически выше живой цены на ширину стакана.
# Замер 2026-08-28 на двадцати предметах дал ровно это: медиана 1.13.
RATIO_EXPLAINABLE_BIAS = 0.25

# А вот отход в полтора раза и больше ширину стакана уже не объясняет.
RATIO_BROKEN_SCALE = 1.5


def _ratio_verdict(ratios: list[float]) -> str:
    """
    Что означает набор отношений «оценка / живая цена».

    Различаем три вещи, которые по одному предмету неразличимы:
      * оценка сходится;
      * есть systematic перекос понятного размера — он объясняется разницей
        измеряемых величин и лечится поправкой, а не заменой источника;
      * шкала сдвинута — множитель такой, что шириной стакана его не
        объяснить. Это арифметика: валюта, единицы, не то окно.

    Пороги стоили отдельной правки. Сначала «сходится» кончалось на 1.1, и
    живой замер с медианой 1.13 провалился мимо него в «шкала сдвинута» —
    вердикт формально сработал, а по смыслу соврал. Ширина стакана в 13%
    совершенно обычна, и называть её поломкой значит отправлять чинить
    исправное.
    """
    if not ratios:
        return "Сверить не удалось ни одного предмета."

    median = statistics.median(ratios)
    within = sum(1 for r in ratios if 0.9 <= r <= 1.1)
    low, high = min(ratios), max(ratios)
    off = abs(median - 1.0)
    tail = f"Разброс {low:.2f}…{high:.2f}, в пределах ±10% — {within} из {len(ratios)}."

    # Кучность вокруг медианы, а не только сама медиана.
    #
    # Без этой проверки набор вроде 0.4, 0.7, 1.0, 1.1, 2.8, 3.5 давал медиану
    # 1.10 и объявлялся «исправным с небольшим смещением» — хотя источник тут
    # не смещён, а просто врёт как попало. Медиана к разбросу слепа, и любой
    # вывод про систематику без неё недостоверен.
    clustered = sum(1 for r in ratios if abs(r - median) <= median * 0.2)
    consistent = clustered >= len(ratios) * 0.6
    if not consistent:
        return (
            f"❓ Оценка неточная: медиана ×{median:.2f}, но кучности нет — "
            f"вокруг неё лежит лишь {clustered} из {len(ratios)}.\n{tail}\n"
            "На системную ошибку не похоже: источник врёт по-разному на "
            "разных предметах, и одной поправкой это не чинится."
        )

    if off <= 0.05:
        return f"✅ Оценка сходится с живой ценой: медиана ×{median:.2f}.\n{tail}"

    if off <= RATIO_EXPLAINABLE_BIAS:
        side = "выше" if median > 1 else "ниже"
        return (
            f"✅ Источник исправен, но систематически {side} на "
            f"{off * 100:.0f}%: медиана ×{median:.2f}.\n{tail}\n"
            "Это ожидаемо: в прайс-листе медиана состоявшихся продаж, а живая "
            "цена — самая низкая заявка в стакане. Нижняя заявка по определению "
            "ниже медианы сделок, так что перекос такого размера — ширина "
            "стакана, а не ошибка. Лечится поправкой, а не заменой источника."
        )

    if median >= RATIO_BROKEN_SCALE or median <= 1 / RATIO_BROKEN_SCALE:
        return (
            f"⚠️ Шкала сдвинута: медиана ×{median:.2f}.\n{tail}\n"
            "Шириной стакана такой множитель не объясняется. Похоже на "
            "арифметику: валюта, единицы или не то окно."
        )

    return (
        f"❓ Оценка смещена на {off * 100:.0f}%: медиана ×{median:.2f}.\n{tail}\n"
        "Для ширины стакана многовато, для сбитой шкалы маловато — "
        "стоит посмотреть, не мешаются ли разные степени износа или валюты."
    )


async def _pricecheck_sample(chat_id: int, prices: dict, limit: int) -> list[str]:
    """
    Какие предметы сверять.

    Сначала свои списки: по ним бот и работает, и врущая на них оценка — это
    прямо испорченные уведомления. Если их мало, добираем из каталога, но не
    подряд: соседние по алфавиту предметы — это десяток вариантов одного
    оружия, и на них ошибка источника выглядит одинаково. Идём с шагом, чтобы
    выборка размазалась по каталогу.
    """
    def usable(name: str) -> bool:
        found = prices.get(name)
        if not found:
            return False
        price = found.windows.get(ARB_PRICE_WINDOW)
        # Копеечные предметы для сверки бесполезны: там процент огромен от
        # любого шума в пару центов.
        return bool(price and price >= 1.0)

    chosen: list[str] = []
    seen: set[str] = set()
    for name in list(await get_watchlist(chat_id)) + list(await get_float_watchlist(chat_id)):
        if name not in seen and usable(name):
            seen.add(name)
            chosen.append(name)
            if len(chosen) >= limit:
                return chosen

    catalog = sorted(n for n in prices if n not in seen and usable(n))
    if not catalog:
        return chosen
    stride = max(1, len(catalog) // max(1, limit - len(chosen)))
    for i in range(0, len(catalog), stride):
        chosen.append(catalog[i])
        if len(chosen) >= limit:
            break
    return chosen


async def _pricecheck_reference(session, names: set[str]) -> tuple[dict[str, float], str]:
    """
    Справочные цены CSFloat для тех же предметов — по возможности.

    Возвращает (цены, почему не вышло). Ошибки НЕ поднимаются наверх
    намеренно: CSFloat здесь третий участник спора, а не условие проверки.
    """
    if not csfloat_client.csfloat_enabled():
        return {}, "не задан CSFLOAT_API_KEY"
    try:
        proxy = csfloat_client.CSFLOAT_POOL.next() or None
        lots, _ = await csfloat_client.fetch_listings_page(session, proxy=proxy)
    except (CSFloatError, CSFloatRateLimited) as e:
        log.info("pricecheck: справка CSFloat недоступна — %s", e)
        return {}, str(e)
    except Exception as e:
        log.info("pricecheck: справка CSFloat не получена — %s", e)
        return {}, f"{type(e).__name__}: {e}"

    found = {
        lot.market_hash_name: lot.reference_price
        for lot in lots
        if lot.market_hash_name in names and lot.reference_price
    }
    if not found:
        return {}, f"из {len(lots)} лотов ни один не совпал с выборкой"
    return found, ""


async def pricecheck(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """
    /pricecheck [сколько] — сверить оценки цен с живой ценой Steam.

    Зачем. Арбитраж месяц не подтверждал ни одного кандидата, а два источника
    оценки — прайс-лист csgotrader и справка CSFloat — расходились на 97%
    предметов с отношением, устойчиво державшимся около 2.3-2.7. Разрешить
    спор двоих нечем: нужен третий, и притом настоящий.

    Настоящий у нас есть — живой priceoverview, тот самый, которым
    _verify_against_steam проверяет находки. Дорог он только по запросам,
    поэтому целый каталог им не сверить. Но целый и не нужен: систематический
    сдвиг виден на выборке, случайный разброс на ней же рассыпается.

    Берём одну страницу CSFloat (один запрос — там сразу и справочная цена, и
    market_hash_name), пересекаем с прайс-листом и спрашиваем Steam про
    несколько предметов. Так воспроизводится ровно та ситуация, в которой
    расхождение и наблюдалось.
    """
    chat_id = update.effective_chat.id
    try:
        sample = int(context.args[0]) if context.args else PRICECHECK_SAMPLE
    except ValueError:
        await update.message.reply_text("Нужно число. Пример: /pricecheck 20")
        return
    sample = max(3, min(sample, 40))

    await update.message.reply_text(
        f"Сверяю до {sample} предметов с живой ценой Steam.\n"
        f"Пауза между запросами {pricing.PRICE_REQUEST_INTERVAL:g} с, "
        f"это примерно {sample * pricing.PRICE_REQUEST_INTERVAL / 60:.0f}-"
        f"{sample * pricing.PRICE_REQUEST_INTERVAL / 60 + 1:.0f} мин."
    )

    async with aiohttp.ClientSession(headers={"User-Agent": "Mozilla/5.0"}) as session:
        # Прайс-лист — главный подозреваемый, без него сверять нечего.
        prices = await get_csgotrader_price_details()
        if not prices:
            await update.message.reply_text("⚠️ Прайс-лист csgotrader пуст — сверять не с чем.")
            return

        names = await _pricecheck_sample(chat_id, prices, sample)
        if not names:
            await update.message.reply_text(
                f"В прайс-листе не нашлось предметов с окном {ARB_PRICE_WINDOW} — "
                "сверять нечего."
            )
            return

        # Справка CSFloat — ЖЕЛАТЕЛЬНАЯ, но не обязательная.
        #
        # Сначала было наоборот, и это была ошибка: главное сравнение —
        # прайс-лист против живого Steam — в CSFloat не нуждается вовсе, а
        # команда падала из-за мёртвых прокси, к ценам отношения не имеющих.
        # Диагностика не должна зависеть от самого хрупкого узла системы.
        reference, csfloat_note = await _pricecheck_reference(session, set(names))

        rows = [
            (name, prices[name].windows[ARB_PRICE_WINDOW], reference.get(name))
            for name in names
        ]

        # 3. Живая цена Steam — эталон.
        semaphore = asyncio.Semaphore(pricing.PRICE_CONCURRENCY)

        async def live(name: str):
            async with semaphore:
                try:
                    return await get_steam_market_price_retrying(session, name)
                except Exception as e:
                    log.info("pricecheck: %s — Steam не ответил (%s)", name, e)
                    return None

        results = await asyncio.gather(*(live(name) for name, *_ in rows))

    lines = [
        f"🔬 <b>Сверка источников цен</b> ({len(rows)} предметов)\n"
        "<i>ПЛ — прайс-лист csgotrader, CSF — справка CSFloat, "
        "Steam — живая цена сейчас.</i>"
    ]
    pl_ratios: list[float] = []
    csf_ratios: list[float] = []
    unchecked = 0

    for (name, listed, ref), live_price in zip(rows, results):
        if not live_price or not live_price.lowest:
            unchecked += 1
            continue
        real = live_price.lowest
        pl_ratios.append(listed / real)
        csf = ""
        if ref:
            csf_ratios.append(ref / real)
            csf = f"CSF ${ref:.2f} (×{ref / real:.2f}) | "
        lines.append(
            f"<code>{html_module.escape(name[:42])}</code>\n"
            f"  ПЛ ${listed:.2f} (×{listed / real:.2f}) | "
            f"{csf}<b>Steam ${real:.2f}</b>"
        )

    lines.append("")
    lines.append("<b>Прайс-лист csgotrader против живого Steam</b>")
    lines.append(_ratio_verdict(pl_ratios))
    if csf_ratios:
        lines.append("")
        lines.append("<b>Справка CSFloat против живого Steam</b>")
        lines.append(_ratio_verdict(csf_ratios))
    elif csfloat_note:
        lines.append("")
        lines.append(f"<i>Справку CSFloat взять не вышло: {csfloat_note}</i>")
    if unchecked:
        lines.append("")
        lines.append(
            f"<i>{unchecked} предмет(ов) Steam не подтвердил — они в выводах не учтены.</i>"
        )

    for chunk in _chunk_lines(lines, sep="\n"):
        await update.message.reply_text(chunk, parse_mode="HTML", disable_web_page_preview=True)


async def _check_sih_key(update) -> None:
    """
    Годится ли ключ SIH для цен — отдельной кнопкой.

    Нужна потому, что негодный ключ проявляется не при настройке, а через
    прогон /markets, и выглядит как поломка сравнения цен. Здесь ответ
    получается одним запросом к самому простому эндпоинту.
    """
    if not sih_client.enabled():
        await update.message.reply_text(
            "SIH_API_KEY не задан — цены берутся из csgotrader.\n"
            "Ключ ставится переменной окружения на Render."
        )
        return

    async with aiohttp.ClientSession(headers={"User-Agent": "Mozilla/5.0"}) as session:
        try:
            result = await sih_client.check_key(session)
        except sih_client.SihError as e:
            await update.message.reply_text(f"⚠️ {e}", parse_mode="HTML")
            return
        except (aiohttp.ClientError, asyncio.TimeoutError) as e:
            await update.message.reply_text(f"⚠️ Не достучался до SIH: {type(e).__name__}")
            return
    await update.message.reply_text(result)


async def _menu_screen(chat_id: int, node: str, context) -> tuple[str, object]:
    """Текст и клавиатура для узла меню. Один вход — чтобы «назад» и «обновить» шли тем же путём."""
    if node == "root":
        return (
            "🤖 <b>Dextrade</b>\n"
            "Слежу за скинами CS2 и присылаю выгодные лоты.\n\n"
            "<i>Команды никуда не делись: /watch, /float, /scan, /setarb, "
            "/inv, /markets. Полный список — /help.</i>",
            menu.root(),
        )

    if node == "watch":
        items = await get_watchlist(chat_id)
        hot = await get_hot_watchlist(chat_id)
        paused = await get_watch_paused(chat_id)
        interval = await _get_watch_interval(chat_id)
        # Время обхода — по тождеству «предметы × пауза», проверенному на живых
        # прогонах. Здесь оно уместнее всего: человек видит длину списка и
        # сразу цену этой длины в минутах.
        minutes = len(items) * MIN_REQUEST_INTERVAL / 60
        lines = [
            "📋 <b>Вотчлист</b>",
            "<i>Охота за лотами с недооценёнными наклейками.</i>",
            "",
            f"Предметов: <b>{len(items)}</b>",
        ]
        if items:
            lines.append(f"Полный обход ≈ {minutes:.0f} мин ({len(items)} × {MIN_REQUEST_INTERVAL:g} с)")
        if hot:
            lines.append(f"Из них приоритетных: <b>{len(hot)}</b>")
        lines.append("")
        lines.append(
            "⏸ Автоскан на паузе."
            if paused
            else f"▶️ Автоскан включён, пауза между прогонами {interval:g} мин."
        )
        if not items:
            lines.append("")
            lines.append(
                "⚠️ Список пуст — сканировать нечего.\n"
                "Нажми «Добавить» или пришли <code>/watch AK-47 | Redline (Field-Tested)</code>"
            )
        return "\n".join(lines), menu.watchlist(paused)

    if node == "float":
        items = await get_float_watchlist(chat_id)
        settings = await _load_scan_settings(chat_id)
        lines = [
            "💎 <b>Охота за флоатом</b>",
            "<i>Список отдельный от вотчлиста: редкий флоат имеет смысл искать "
            "на конкретных скинах.</i>",
            "",
            f"Предметов: <b>{len(items)}</b>",
        ]
        if settings.float_low is None or settings.float_high is None:
            # Пустой порог здесь важнее пустого списка: со списком, но без
            # порога флоат не проверяется вообще, и это ровно тот случай,
            # когда «ничего не находит» выглядит как поломка.
            lines.append("")
            lines.append(
                "⚠️ Порог флоата не задан — охота выключена и запросов не тратит.\n"
                "Задать: «Пороги флоата» ниже или <code>/setfloatfilter 0.01 0.99</code>"
            )
        else:
            lines.append("")
            lines.append(
                f"Условие: {_float_condition(settings.float_low_min, settings.float_low, settings.float_high, settings.float_high_max)}"
            )
        return "\n".join(lines), menu.float_list()

    if node == "inv":
        steam_id = await get_inventory_steamid(chat_id)
        growth = await get_inventory_growth(chat_id)
        lines = ["📦 <b>Инвентарь</b>", ""]
        if not steam_id:
            lines.append(
                "Аккаунт не привязан.\n\n"
                "<i>Привязав, можно оценить инвентарь по текущим ценам Steam и "
                "получать сообщения, когда предмет заметно подорожал. Инвентарь "
                "должен быть открыт.</i>"
            )
        else:
            lines.append(f"Аккаунт: <code>{html_module.escape(str(steam_id))}</code>")
            lines.append(
                f"Слежение: рост от {growth:g}%" if growth is not None
                else "Слежение выключено."
            )
        return "\n".join(lines), menu.inventory(bool(steam_id))

    if node.startswith("ask:"):
        action = node.split(":", 1)[1]
        if action == "w_clear":
            items = await get_watchlist(chat_id)
            return (
                f"🗑 <b>Очистить вотчлист?</b>\n\n"
                f"Будет удалено <b>{len(items)}</b> предмет(ов). Отменить нельзя.",
                menu.confirm("w_clear", "watch"),
            )
        if action == "f_clear":
            items = await get_float_watchlist(chat_id)
            return (
                f"🗑 <b>Очистить список флоата?</b>\n\n"
                f"Будет удалено <b>{len(items)}</b> предмет(ов). Отменить нельзя.",
                menu.confirm("f_clear", "float"),
            )
        return "Не знаю такого подтверждения.", menu.root()

    if node == "lists":
        sticker_items = await get_watchlist(chat_id)
        float_items = await get_float_watchlist(chat_id)
        paused = await get_watch_paused(chat_id)
        interval = await _get_watch_interval(chat_id)
        lines = [
            "📋 <b>Списки</b>",
            "",
            f"Вотчлист (стикеры): <b>{len(sticker_items)}</b> — /watch",
            f"Охота за флоатом: <b>{len(float_items)}</b> — /float",
            "",
            (
                "⏸ Автоскан на паузе."
                if paused
                else f"▶️ Автоскан включён, пауза между прогонами {interval:g} мин."
            ),
        ]
        if not sticker_items and not float_items:
            lines.append("")
            lines.append(
                "⚠️ Оба списка пусты — сканировать нечего.\n"
                "Добавить: <code>/watch AK-47 | Redline (Field-Tested)</code>"
            )
        return "\n".join(lines), menu.lists(paused)

    if node == "state":
        text = "\n".join(await _status_lines(chat_id, context.job_queue))
        show_reset = (
            csfloat_client.cooldown_remaining() > 0
            or steam_cooldown_remaining("pricing") > 0
        )
        return text, menu.state(show_reset)

    if node == "set":
        return (
            "⚙️ <b>Настройки</b>\n\n"
            "Что и когда бот считает находкой. Выбери раздел — внутри видно "
            "текущие значения и что каждое означает.\n\n"
            "<i>Ниже — служебное: прокси и прайс-лист стикеров.</i>",
            menu.sections(),
        )

    if node.startswith("set:"):
        section_key = node.split(":", 1)[1]
        section = menu.SECTION_BY_KEY.get(section_key)
        if section is None:
            return "Такого раздела нет.", menu.sections()
        values = await _settings_snapshot(chat_id)
        lines = [f"<b>{html_module.escape(section.title)}</b>", "", f"<i>{section.intro}</i>", ""]
        for setting in menu.BY_SECTION[section_key]:
            lines.append(f"<b>{html_module.escape(setting.label)}</b>: {values[setting.key]}")
        lines.append("")
        lines.append("<i>Нажми на порог, чтобы поменять.</i>")
        return "\n".join(lines), menu.section(section_key)

    if node == "proxy":
        stored = await get_extra_proxies()
        lines = [
            "🌐 <b>Прокси</b>",
            "",
            f"Всего в пуле CSFloat: <b>{len(csfloat_client.CSFLOAT_POOL)}</b>",
            f"Пул Steam: {STEAM_POOL.describe()}",
            f"Добавлено через бота: {len(stored)}",
            "",
            "Добавить: <code>/proxyadd http://логин:пароль@хост:порт</code>\n"
            "<i>Можно сколько угодно за раз — через запятую, пробел или с новой строки.</i>",
        ]
        return "\n".join(lines), menu.proxy()

    if node == "prices":
        return (
            "📄 <b>Прайс-лист стикеров</b>\n\n"
            f"Сейчас в нём <b>{manual_prices_count()}</b> цен.\n\n"
            "<i>Нужен, когда автоматические цены стикеров недоступны. "
            "Файл можно и просто прислать в чат — команда не обязательна.</i>",
            menu.prices(),
        )

    return "Не знаю такого экрана.", menu.root()


async def _show_menu(query, chat_id: int, node: str, context) -> None:
    """Перерисовать меню на месте. Одинаковый текст Telegram отвергает — это не ошибка."""
    text, keyboard = await _menu_screen(chat_id, node, context)
    try:
        await query.edit_message_text(
            text, parse_mode="HTML", reply_markup=keyboard, disable_web_page_preview=True
        )
    except Exception as e:
        if "not modified" not in str(e).lower():
            raise


async def menu_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Единая точка разбора нажатий: навигация, правка порога, действие."""
    query = update.callback_query
    # Отвечаем сразу: пока answer() не пришёл, у пользователя крутится
    # ожидание на кнопке, а действия вроде /scanall идут минутами.
    await query.answer()

    chat_id = query.message.chat.id
    data = query.data or ""
    kind, _, payload = data.partition("|")

    if kind == menu.NAV:
        await _show_menu(query, chat_id, payload or "root", context)
        return

    if kind == menu.EDIT:
        setting = menu.BY_KEY.get(payload)
        if setting is None:
            await _show_menu(query, chat_id, "set", context)
            return
        _pending_setting[chat_id] = setting.key
        values = await _settings_snapshot(chat_id)
        text = (
            f"<b>{html_module.escape(setting.label)}</b>\n"
            f"сейчас: {values[setting.key]}\n\n"
            f"<i>{html_module.escape(setting.hint)}</i>\n\n"
            f"Пришли новое значение сообщением. Пример: <code>{setting.example}</code>"
        )
        try:
            await query.edit_message_text(
                text, parse_mode="HTML", reply_markup=menu.editing(setting)
            )
        except Exception:
            log.exception("menu: не смог показать экран правки %s", setting.key)
        return

    if kind != menu.ACT:
        return

    # --- Действия ----------------------------------------------------------
    shim = _MenuUpdate(query, context.bot)

    if payload.startswith("off:"):
        key = payload.split(":", 1)[1]
        setting = menu.BY_KEY.get(key)
        if setting is None or not setting.can_off:
            return
        _pending_setting.pop(chat_id, None)
        try:
            confirmation = await _apply_setting(chat_id, key, None, context)
        except ValueError as e:
            await shim.message.reply_text(str(e))
            return
        await shim.message.reply_text(confirmation)
        await _show_menu(query, chat_id, f"set:{setting.section}", context)
        return

    # Кнопка просит текст: запоминаем ожидание и спрашиваем. Сам вызов
    # обработчика будет в _handle_pending_input, когда ответ придёт.
    if payload in _MENU_INPUT:
        spec = _MENU_INPUT[payload]
        _pending_setting.pop(chat_id, None)  # два ожидания разом — верный способ применить не туда
        _pending_input[chat_id] = payload
        await shim.message.reply_text(
            f"{spec.prompt}\n\n<i>Или /start, чтобы выйти.</i>", parse_mode="HTML"
        )
        return

    if payload == "scanall":
        await scanall(shim, context)
    elif payload == "arbnow":
        await arbnow(shim, context)
    elif payload == "markets":
        await markets(shim, _SubCtx(context, []))
    elif payload == "dips":
        await dips_cmd(shim, _SubCtx(context, []))
    elif payload == "help":
        await help_cmd(shim, context)
    elif payload == "pause":
        await watchpause(shim, context)
        await _show_menu(query, chat_id, "watch", context)
    elif payload == "resume":
        await watchresume(shim, context)
        await _show_menu(query, chat_id, "watch", context)
    elif payload == "w_list":
        await watchlist_cmd(shim, _SubCtx(context, []))
    elif payload == "w_clear":
        await watchclear(shim, context)
        await _show_menu(query, chat_id, "watch", context)
    elif payload == "w_hot":
        await hot_cmd(shim, _SubCtx(context, []))
    elif payload == "f_list":
        await floatlist_cmd(shim, _SubCtx(context, []))
    elif payload == "f_clear":
        await floatclear(shim, context)
        await _show_menu(query, chat_id, "float", context)
    elif payload == "i_value":
        await inv(shim, _SubCtx(context, []))
    elif payload == "logs":
        await logs_cmd(shim, _SubCtx(context, []))
    elif payload == "logs_err":
        await logs_cmd(shim, _SubCtx(context, ["ошибки"]))
    elif payload == "arbreset":
        await _arb_reset(shim)
        await _show_menu(query, chat_id, "state", context)
    elif payload == "proxycheck":
        await proxycheck(shim, context)
    elif payload == "proxyclear":
        await proxyclear(shim, _SubCtx(context, []))
        await _show_menu(query, chat_id, "proxy", context)
    elif payload == "pricecheck":
        await pricecheck(shim, _SubCtx(context, []))
    elif payload == "sihkey":
        await _check_sih_key(shim)
    elif payload == "pricefile":
        await pricefile(shim, context)
    elif payload == "clearprices":
        await clearprices(shim, context)
        await _show_menu(query, chat_id, "prices", context)
    else:
        log.warning("menu: неизвестное действие %r", payload)


async def _handle_pending_setting(update: Update, context: ContextTypes.DEFAULT_TYPE) -> bool:
    """
    Значение порога, присланное после нажатия кнопки. True — сообщение съедено.

    Вызывается ПЕРВЫМ в обработчике текста: если чат ждёт число для порога,
    трактовать это сообщение как что-то ещё нельзя.
    """
    chat_id = update.effective_chat.id
    key = _pending_setting.get(chat_id)
    if key is None:
        return False

    setting = menu.BY_KEY.get(key)
    if setting is None:
        del _pending_setting[chat_id]
        return False

    raw = (update.message.text or "").strip()
    try:
        value = _parse_setting(setting, raw)
    except ValueError as e:
        # Ожидание НЕ снимаем: человек ошибся в формате, а не передумал.
        await update.message.reply_text(f"{e}\n\nПришли значение ещё раз или /start, чтобы выйти.")
        return True

    del _pending_setting[chat_id]
    try:
        confirmation = await _apply_setting(chat_id, key, value, context)
    except ValueError as e:
        await update.message.reply_text(str(e))
        return True

    await update.message.reply_text(confirmation)
    return True


async def _handle_pending_input(update: Update, context: ContextTypes.DEFAULT_TYPE) -> bool:
    """
    Текст, присланный после кнопки «Добавить»/«Удалить»/«Проверить».
    True — сообщение съедено.

    Ожидание снимается ДО вызова обработчика, а не после. Иначе упавшая
    команда оставила бы чат в режиме ожидания навсегда, и каждое следующее
    сообщение — включая «привет» — уезжало бы в неё же.
    """
    chat_id = update.effective_chat.id
    key = _pending_input.pop(chat_id, None)
    if key is None:
        return False

    spec = _MENU_INPUT.get(key)
    if spec is None:
        log.error("_handle_pending_input: неизвестный ключ %r", key)
        return False

    text = (update.message.text or "").strip()
    if not text:
        return True

    await spec.handler(update, _SubCtx(context, spec.args(text)))
    return True


async def start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """/start — главное меню. Всё остальное достижимо отсюда в один-два нажатия."""
    _pending_setting.pop(update.effective_chat.id, None)
    _pending_input.pop(update.effective_chat.id, None)
    text, keyboard = await _menu_screen(update.effective_chat.id, "root", context)
    await update.message.reply_text(text, parse_mode="HTML", reply_markup=keyboard)


# Порядок групп в /help — по сценарию, а не по алфавиту: сначала то, с чего
# начинают, в конце служебное.
_HELP_GROUPS = (
    "Начать",
    "Списки",
    "Арбитраж CSFloat ↔ Steam",
    "Ордера CSFloat",
    "Площадки",
    "Инвентарь",
    "Служебное",
)


async def help_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """/help — справочник, собранный из реестра команд, а не написанный руками."""
    blocks = [
        "🤖 <b>Dextrade</b> — слежу за скинами CS2 и присылаю выгодные лоты.\n"
        "Пороги отбора живут в меню: /start → Пороги."
    ]

    for group in _HELP_GROUPS:
        entries = [c for c in COMMANDS if c.group == group and c.help]
        if not entries:
            continue
        blocks.append(f"<b>{group}</b>")
        blocks.extend(html_module.escape(c.help) for c in entries)

    aliases = [c.name for c in COMMANDS if c.group == "Старые имена"]
    blocks.append(
        "<b>Старые имена</b>\n"
        "Работают по-прежнему, просто убраны из меню:\n"
        + ", ".join(f"/{name}" for name in aliases)
    )

    blocks.append(
        f"<i>Выручка от продажи в Steam приходит на кошелёк и не выводится, "
        f"поэтому в сообщениях показываю «чистыми» с учётом комиссии "
        f"~{(1 - STEAM_FEE_MULTIPLIER) * 100:.0f}%.</i>"
    )

    for chunk in _chunk_lines(blocks, sep="\n\n"):
        await update.message.reply_text(chunk, parse_mode="HTML")


# ---------------------------------------------------------------------------
# Реестр команд: одно место, из которого берутся и меню Telegram, и /help,
# и регистрация обработчиков.
#
# Раньше это были три независимых списка, и они разъехались: в /help,
# заявленном как «полный справочник», не хватало тринадцати команд из
# тридцати девяти — целых функций вроде инвентаря, площадок и прокси. Причём
# заметить это было нельзя: справочник был литеральной строкой, и добавить
# команду, не тронув её, ничего не мешало.
#
# Теперь источник один. Забыть описать команду больше не выйдет: она просто
# не зарегистрируется, потому что _build_application ходит по этому же списку.
# ---------------------------------------------------------------------------

class Command(NamedTuple):
    name: str
    handler: object
    group: str
    # Подпись в меню Telegram (то, что видно при вводе "/"). None — команда
    # работает, но в меню не показывается: список в тридцать строк
    # бесполезен, туда идут только регулярно нужные.
    menu: str | None
    # Строка в /help. None — это старое имя-алиас, оно попадёт в общий
    # список в конце справочника, а не отдельным абзацем.
    help: str | None = None


COMMANDS: tuple[Command, ...] = (
    # --- С чего начать -----------------------------------------------------
    Command(
        "start", start, "Начать",
        "Меню: сканы, списки, состояние, пороги",
        "/start — меню на кнопках. Оттуда доступны все пороги отбора, "
        "состояние бота и прокси — синтаксис помнить не нужно.",
    ),
    Command(
        "scanall", scanall, "Начать",
        "Проверить оба списка прямо сейчас",
        "/scanall — прогнать вотчлист и охоту за флоатом немедленно, "
        "не дожидаясь расписания. Идёт по ВСЕМУ списку, даже если у "
        "автопрогона включена ротация приоритетных (/hot).\n"
        "/scanall профиль — то же плюс отчёт: сколько времени ушло в каждую "
        "фазу, сколько запросов к Steam и Upstash пришлось на один предмет и "
        "какая доля времени — просто пауза троттлинга.",
    ),
    Command(
        "scan", scan, "Начать",
        "Прогнать приоритетные",
        "/scan — прогнать только приоритетные (/hot). Быстро: их немного\n"
        "/scan <ссылка или название> [мин$ стикеров] [макс наценка%] — разовая "
        "проверка одного предмета. Название на английском, с | или без: "
        "/scan AK-47 | Slate или /scan AK-47 Slate.",
    ),
    # --- Списки ------------------------------------------------------------
    Command(
        "watch", watch, "Списки",
        "Вотчлист: показать, добавить, убрать",
        "/watch — показать вотчлист (охота по стикерам). Длинный список "
        "приходит файлом, коротким — сообщением\n"
        "/watch файл — прислать файлом в любом случае\n"
        "/watch <предмет1>, <предмет2> — добавить; степень износа можно указать "
        "один раз последним элементом (FN/MW/FT/WW/BS)\n"
        "/watch -3 — убрать третий (или /watch убрать 3)\n"
        "/watch очистить — очистить список\n"
        "/watch стоп | /watch старт — пауза автоскана и обратно",
    ),
    Command(
        # menu=None: в выпадающем списке Telegram её нет намеренно. Меню мы
        # сокращали с 39 команд до одиннадцати, и место в нём заслуживает то,
        # что набирают часто. Приоритетный список настраивают один раз, а
        # находят его из подписи к /watch и из раздела «Состояние».
        "hot", hot_cmd, "Списки", None,
        "/hot — приоритетный список и что даёт расписание\n"
        "/hot <предмет1>, <предмет2> — добавить (формат как у /watch)\n"
        "/hot -2 — убрать второй, /hot очистить — очистить\n"
        "/hot файл — прислать список файлом\n"
        "/scan — прогнать приоритетные прямо сейчас\n"
        "Цены проверяются у всех предметов каждый прогон, приоритетные "
        "первыми открываются, когда новых лотов слишком много. Предмет должен быть в /watch или /float — /hot только меняет "
        "порядок внутри них.",
    ),
    Command(
        "float", float_cmd, "Списки",
        "Флоат: список и проверка скина",
        "/float — список охоты за редким флоатом, условие отбора и памятка "
        "по его настройке\n"
        "/float файл — прислать список файлом\n"
        "/float <предмет1>, <предмет2> — добавить\n"
        "/float -2 — убрать второй, /float очистить — очистить\n"
        "/setfloatfilter 0.01 0.99 — FN до и BS от, края открыты "
        "(/setfloatfilter off — выключить охоту)\n"
        "/setfloatfilter 0.003 0.02 0.9 0.98 — все четыре границы: FN от, FN до, "
        "BS от, BS до\n"
        "/setfloatmarkup 15 — насколько дороже дешёвого лота находка ещё интересна\n"
        "/float 0.01 0.99 15 — границы и наценка одной строкой\n"
        "/float чек <предмет> [флоат] — платят ли за низкий флоат именно на "
        "этом скине\n"
        "Список отдельный от /watch: флоат имеет смысл искать на конкретных "
        "скинах. Предмет может быть в обоих — тогда за прогон он тянется из "
        "Steam один раз и проверяется по обоим критериям.",
    ),
    # --- Арбитраж ----------------------------------------------------------
    Command(
        "arbnow", arbnow, "Арбитраж CSFloat ↔ Steam",
        "Проверить арбитраж прямо сейчас",
        "/arbnow — проверить рынок CSFloat немедленно.",
    ),
    Command(
        "setarb", setarb, "Арбитраж CSFloat ↔ Steam",
        "Арбитраж: порог, интервал, сброс",
        "/setarb — показать настройки\n"
        "/setarb <мин%> — включить: слать лоты CSFloat дешевле цены Steam\n"
        "/setarb <мин%> <минут> — то же плюс пауза между прогонами, "
        "например /setarb 30 9\n"
        "/setarb сброс — снять кулдаун CSFloat\n"
        "/setarb off — выключить\n"
        "Остальные пороги арбитража — /start → Пороги → Арбитраж.",
    ),
    Command(
        "setorders", setorders, "Ордера CSFloat",
        "Прибыль, ликвидность и диапазон цены",
        "/setorders — показать текущие пороги\n"
        "/setorders <прибыль%> <шт/нед> <мин$> <макс$> [разброс за месяц %] — "
        "задать всё разом, например /setorders 25 20 5 300 10\n"
        "Прочерк оставляет значение прежним: /setorders 25 - - 300\n"
        "Верхняя граница диапазона — заодно потолок на один ордер. Разброс за "
        "месяц — насколько расходятся средние цены Steam за сутки, неделю и "
        "месяц; по умолчанию 10%.",
    ),
    Command(
        "orders", orders_cmd, "Ордера CSFloat",
        "Найти ордера и поставить их",
        "/orders — план ордеров на покупку: кандидаты из широкого скана "
        "арбитража, просадок (/dips) и всего каталога в ценовой полосе. Цена — "
        "на шаг сетки CSFloat выше верхнего чужого ордера, но не дороже потолка "
        "прибыли. Сам по себе ничего не ставит: под отчётом кнопка «Поставить» "
        "для планов, прошедших все проверки (цена Steam не старше 30 минут, "
        "прочитанный стакан, заявка достаёт до рынка); перед постановкой стакан "
        "перечитывается. Кнопка живёт 15 минут.",
    ),
    Command(
        "myorders", myorders, "Ордера CSFloat",
        "Мои ордера на CSFloat",
        "/myorders — все ордера на CSFloat: 🤖 поставленные ботом и ✋ ручные, "
        "баланс, сколько занято из бюджета. Кнопка «Сверить сейчас» — проверить "
        "стаканы немедленно.",
    ),
    Command(
        "trades", trades_cmd, "Ордера CSFloat",
        "Выгрузить сделки CSFloat",
        "/trades — все сделки на CSFloat (покупки и продажи) одним файлом CSV: "
        "дата, предмет, цена, флоат, наклейки, состояние сделки.",
    ),
    Command(
        "cancelorders", cancelorders, "Ордера CSFloat",
        "Снять ордера",
        "/cancelorders — снять все ботовые ордера (с подтверждением)\n"
        "/cancelorders 2 — снять второй из последнего /myorders\n"
        "/cancelorders все — снять вообще все, и ручные (с подтверждением)",
    ),
    Command(
        "steamprices", steamprices, "Ордера CSFloat",
        "Снимок цен Steam",
        "/steamprices — какой снимок цен Steam у бота, насколько свежий и "
        "сколько скинов в нём стабильны за месяц. Обновить: переслать боту "
        "файл cs2_skins_steam_prices_history.csv.",
    ),
    Command(
        "fresh", fresh_cmd, "Ордера CSFloat",
        "Сколько держать цену Steam свежей",
        "/fresh — показать окно свежести цены Steam для ордеров\n"
        "/fresh 3 — считать цену свежей 3 часа (нужно, когда живой Steam "
        "молчит и цены берутся из присланного файла котировок)\n"
        "/fresh без — без ограничений по времени: цена Steam и объём "
        "любого возраста, из файлов\n"
        "/fresh сброс — вернуть полчаса.",
    ),
    Command(
        "orderbudget", orderbudget, "Ордера CSFloat",
        "Бюджет и лимит ордеров",
        "/orderbudget — показать предохранители\n"
        "/orderbudget 150 15 — в ботовых ордерах всего не больше $150 и не "
        "больше 15 штук. Действует и на постановку, и на подъём цен.",
    ),
    Command(
        "autoorders", autoorders, "Ордера CSFloat",
        None,
        "/autoorders — как бот поддерживает свои ордера\n"
        "/autoorders 30 — сверять со стаканом раз в 30 минут: обошли — встать на "
        "шаг выше в пределах потолка, переплачиваем — снизить, исполнился — "
        "сообщить\n"
        "/autoorders сейчас — сверить немедленно\n"
        "/autoorders выкл — выключить",
    ),
    Command(
        "csfloatapi", csfloatapi, "Служебное",
        "Проверить, какие ручки API открыты",
        "/csfloatapi — дёрнуть ручки CSFloat нашим ключом и показать, что ответил "
        "сервер. Нужно, чтобы понять, можно ли ставить ордера на покупку: в "
        "документации такой ручки нет, но сервер на неё отвечает.\n"
        "Только чтение — ничего не покупает и не создаёт.",
    ),
    Command(
        "reset", reset_cooldowns, "Служебное",
        "Снять кулдаун Steam и CSFloat",
        "/reset — снять все паузы после 429: Steam (листинги, цены, инвентарь) и CSFloat.\n"
        "Снимается НАША пауза, а не бан у Steam: если он ещё держится, следующий "
        "запрос его продлит. Имеет смысл, когда причина уже устранена — сменились "
        "прокси, прошло время, поправлен запрос.",
    ),
    # --- Площадки ----------------------------------------------------------
    Command(
        "markets", markets, "Площадки",
        "Сравнить Steam с другими площадками",
        "/markets — сравнить цены Steam со сторонними площадками по всему каталогу\n"
        "/markets выкл — выключить автопрогон (пороги сохранятся)\n"
        "/markets <спред%> [макс лотов] [минут] — задать пороги и автопрогон, "
        "например /markets 30 50 60: дешевле Steam от 30%, не больше 50 лотов "
        "на площадке, проверять раз в час\n"
        "Пропустить значение — прочерком: /markets 30 - 60. Интервал от "
        "1 минуты; при частом прогоне бот "
        "предупредит про расход живых запросов к Steam, но поставит что "
        "скажешь. Остальные пороги: /start → Пороги → Площадки.",
    ),
    # --- Инвентарь ---------------------------------------------------------
    Command(
        "inv", inv, "Инвентарь",
        "Инвентарь Steam: оценить и следить",
        "/inv — оценка привязанного инвентаря\n"
        "/inv <ссылка на профиль> — привязать аккаунт (инвентарь должен быть "
        "открыт)\n"
        "/inv следить 15 — сообщать, когда предмет подорожал на 15%\n"
        "/inv следить off — выключить слежение, /inv off — отвязать аккаунт",
    ),
    # --- Служебное ---------------------------------------------------------
    Command(
        "steamlogin", steamlogin, "Служебное",
        "Войти в Steam",
        "/steamlogin — войти в Steam через приложение на телефоне, пароль не нужен. "
        "Вход хранится только на сервере и продлевается сам.\n"
        "/steamlogin заново — войти другим аккаунтом\n"
        "/steamlogin выйти — удалить вход с сервера",
    ),
    Command(
        "proxyadd", proxyadd, "Служебное",
        "Добавить прокси прямо из чата",
        "/proxyadd <адреса> — добавить прокси без передеплоя. Сколько угодно "
        "за раз: через запятую, пробел или с новой строки. Проверить и "
        "почистить — /start → Прокси.",
    ),
    Command(
        "dips", dips_cmd, "Площадки",
        "Просадки: дешевле месячной нормы",
        "/dips — предметы, торгующиеся дешевле своей средней за 30 дней\n"
        "/dips <просадка%> [минут] [шт/нед] — задать пороги и автопрогон, "
        "например /dips 30 60 10\n"
        "/dips выкл — выключить автопрогон (пороги сохранятся)\n"
        "Остальное — /start → Настройки → Просадки.\n"
        "Отбор по каталогу идёт локально, без запросов к Steam; живая цена "
        "тратится только на верхушку — по ней и проверяются просадка, "
        "ликвидность и «стоит ли на минимуме прямо сейчас».\n"
        "Неликвид отсеивается: предмет, продающийся реже порога, к «норме» не "
        "вернётся, потому что покупателя у него нет. StatTrak и наклейки "
        "исключены. Это НЕ арбитраж: разрыв во времени, а не между "
        "площадками — цена должна вернуться, и она может не вернуться.",
    ),
    Command(
        "pricecheck", pricecheck, "Служебное", None,
        "/pricecheck [сколько] — сверить оценки цен с живой ценой Steam "
        "(по умолчанию 20 предметов, около двух минут). Отвечает на вопрос, "
        "чья шкала сдвинута, когда источники расходятся.",
    ),
    Command(
        "scanfile", scanfile, "Служебное", None,
        "/scanfile <ссылка> — резервный ручной путь, когда автоматический "
        "запрос не удался (например, IP на кулдауне после 429). Бот пришлёт "
        "ссылку на JSON: открой в браузере, сохрани Ctrl+S и пришли файл сюда. "
        "Файл можно слать и без команды.",
    ),
    Command(
        # menu=None: в выпадающем списке Telegram её нет — там место тому,
        # что набирают каждый день, а логи смотрят, когда что-то сломалось.
        # Находится из /help и из раздела «Состояние».
        "logs", logs_cmd, "Служебное", None,
        "/logs — прислать лог файлом (последние 2000 строк)\n"
        "/logs 500 — столько строк\n"
        "/logs ошибки — только предупреждения и ошибки, с трейсбеками\n"
        "/logs всё — файл целиком\n"
        "/logs github — выгрузить лог в репозиторий (если настроен)\n"
        "Нужна, чтобы разбор сбоя не начинался с ручного копирования из "
        "панели Render. Пароли прокси и токены из файла вычищаются.",
    ),
    Command(
        "help", help_cmd, "Служебное",
        "Справочник по всем командам",
        "/help — то, что ты сейчас читаешь.",
    ),

    # --- Старые имена ------------------------------------------------------
    # Ничего не стоят, а мышечная память на них уже есть. Из меню Telegram
    # убраны, в справочнике перечислены одной строкой.
    Command("watchadd", watchadd, "Старые имена", None),
    Command("watchdel", watchdel, "Старые имена", None),
    Command("watchlist", watchlist_cmd, "Старые имена", None),
    Command("watchclear", watchclear, "Старые имена", None),
    Command("watchpause", watchpause, "Старые имена", None),
    Command("watchresume", watchresume, "Старые имена", None),
    Command("floatadd", floatadd, "Старые имена", None),
    Command("floatdel", floatdel, "Старые имена", None),
    Command("floatlist", floatlist_cmd, "Старые имена", None),
    Command("floatclear", floatclear, "Старые имена", None),
    Command("floatcheck", floatcheck, "Старые имена", None),
    Command("invwatch", invwatch, "Старые имена", None),
    Command("arbreset", arbreset, "Старые имена", None),
    Command("status", status, "Старые имена", None),
    Command("setdefaults", setdefaults, "Старые имена", None),
    Command("setstreakmarkup", setstreakmarkup, "Старые имена", None),
    Command("setpricefilter", setpricefilter, "Старые имена", None),
    Command("setfloatfilter", setfloatfilter, "Старые имена", None),
    Command("setfloatmarkup", setfloatmarkup, "Старые имена", None),
    Command("setratio", setratio, "Старые имена", None),
    Command("setinterval", setinterval, "Старые имена", None),
    Command("setmarkets", setmarkets, "Старые имена", None),
    Command("setarbprice", setarbprice, "Старые имена", None),
    Command("setarbvolume", setarbvolume, "Старые имена", None),
    Command("setarbstickers", setarbstickers, "Старые имена", None),
    Command("proxycheck", proxycheck, "Старые имена", None),
    Command("proxyclear", proxyclear, "Старые имена", None),
    Command("pricefile", pricefile, "Старые имена", None),
    Command("clearprices", clearprices, "Старые имена", None),
)


BOT_COMMANDS = [
    BotCommand(cmd.name, cmd.menu) for cmd in COMMANDS if cmd.menu
]


_chat_jobs_started = False
# Ссылки на фоновые задачи: asyncio держит на них только слабую ссылку.
_background_tasks: set[asyncio.Task] = set()


CHAT_JOBS_RETRY_SECONDS = 60
CHAT_JOBS_RETRY_ATTEMPTS = 30  # полчаса: дольше Upstash не лежит, а если лежит — уже не до джоб
CHAT_JOBS_RETRY_JOB_NAME = "chat_jobs_retry"


class _ChatRestoreFailed(Exception):
    """Настройки чата пришли запасным путём — по ним джобы не восстанавливаем."""


async def _start_chat_jobs(app: Application) -> None:
    """prewarm и джобы чатов (автоскан, арбитраж, /markets, /dips, инвентарь, ордера). Один раз на процесс."""
    global _chat_jobs_started
    if _chat_jobs_started:
        return
    _chat_jobs_started = True
    _background_tasks.add(task := asyncio.create_task(prewarm_loop()))
    task.add_done_callback(_background_tasks.discard)
    await _restore_chat_jobs(app, None, attempt=1)


async def _restore_chat_jobs(app: Application, only: set[int] | None, *, attempt: int) -> None:
    """
    Восстанавливает джобы чатов после рестарта/редеплоя — без этого расписание
    жило бы только в памяти процесса и слетало на каждом деплое Render.

    Раньше один сбой Upstash в момент старта стирал ВСЁ молча: список чатов
    при ошибке брался из локального файла (на Render он пустой), флаг «уже
    запускал» стоял, и до следующего деплоя не крутилось ничего. Теперь список
    чатов читается строго, каждый чат восстанавливается отдельно, а не
    прочитанные — повторяются раз в минуту.

    only — повторять только эти чаты (None — все).
    """
    try:
        if only is None:
            watch_ids = set(await all_watchlist_chat_ids(strict=True))
            settings_ids = set(await all_chat_ids_with_settings(strict=True))
            chat_ids = watch_ids | settings_ids
        else:
            chat_ids = set(only)
    except Exception as e:
        log.warning("джобы чатов: список чатов не прочитан (%s) — попытка %d/%d",
                    scan_errors.scrub(str(e)), attempt, CHAT_JOBS_RETRY_ATTEMPTS)
        _schedule_chat_jobs_retry(app, None, attempt)
        return

    restored: dict[str, int] = {}
    failed: set[int] = set()
    for chat_id in sorted(chat_ids):
        try:
            for kind in await _restore_one_chat(app, chat_id):
                restored[kind] = restored.get(kind, 0) + 1
        except Exception as e:
            failed.add(chat_id)
            log.warning("джобы чатов: chat_id=%s не восстановлен (%s)", chat_id,
                        scan_errors.scrub(str(e)),
                        exc_info=not isinstance(e, _ChatRestoreFailed))

    summary = ", ".join(f"{k} {n}" for k, n in sorted(restored.items())) or "нечего"
    log.info("джобы чатов: восстановлено — %s (чатов %d, не прочитано %d, попытка %d)",
             summary, len(chat_ids), len(failed), attempt)
    if failed:
        _schedule_chat_jobs_retry(app, failed, attempt)


def _schedule_chat_jobs_retry(app: Application, only: set[int] | None, attempt: int) -> None:
    if attempt >= CHAT_JOBS_RETRY_ATTEMPTS:
        log.error("джобы чатов: за %d попыток не восстановились (%s) — нужен редеплой "
                  "или любая команда настройки в чате",
                  attempt, "все" if only is None else sorted(only))
        return
    for job in app.job_queue.get_jobs_by_name(CHAT_JOBS_RETRY_JOB_NAME):
        job.schedule_removal()
    app.job_queue.run_once(
        _chat_jobs_retry_job, when=CHAT_JOBS_RETRY_SECONDS, name=CHAT_JOBS_RETRY_JOB_NAME,
        data={"only": None if only is None else sorted(only), "attempt": attempt + 1},
    )


async def _chat_jobs_retry_job(context: ContextTypes.DEFAULT_TYPE) -> None:
    data = context.job.data or {}
    only = data.get("only")
    await _restore_chat_jobs(
        context.application, None if only is None else set(only),
        attempt=int(data.get("attempt", 2)),
    )


async def _restore_one_chat(app: Application, chat_id: int) -> list[str]:
    """Ставит все нужные чату джобы. Падает, если чтение ушло в запасную копию."""
    jq = app.job_queue
    kinds: list[str] = []

    def check_settings() -> None:
        if settings_degraded(chat_id):
            raise _ChatRestoreFailed("Upstash не отдал настройки чата")

    # Решаем по ВСЕМ настройкам до того, как что-то ставить: на запасной копии
    # (пустые умолчания) чат выглядел бы «ничего не включено».
    bundle = await get_watchlist_bundle(chat_id)
    if bundle["degraded"]:
        raise _ChatRestoreFailed("Upstash не отдал вотчлист")
    watch_interval = await _get_watch_interval(chat_id)
    arb = await get_arb_settings(chat_id)
    markets_interval = (await get_market_settings(chat_id))["interval"]
    dips_interval = (await get_dips_settings(chat_id))["interval"]
    inv_growth = await get_inventory_growth(chat_id)
    inv_steamid = await get_inventory_steamid(chat_id) if inv_growth is not None else None
    check_settings()

    # джоба вотчлиста нужна, если непуст хоть один из списков — обычный или
    # флоатовый; /watchpause переживает редеплой — не воскрешаем джобу для
    # чата, который сам её остановил.
    if bundle["items"] or bundle["float_items"]:
        if bundle["paused"]:
            log.info("watchlist: chat_id=%s на паузе, джобу не восстанавливаю", chat_id)
        else:
            # Скоро после старта: лишнего не спросим, бюджет лотов помнит и перезапуски.
            _schedule_watchlist_job(jq, chat_id, watch_interval, delay_seconds=90)
            kinds.append("автоскан")
    if arb["min_discount"] is not None:
        _schedule_arb_job(jq, chat_id, _arb_interval(arb))
        kinds.append("арбитраж")
    if markets_interval:
        _reschedule_markets_job(jq, chat_id, markets_interval)
        kinds.append("markets")
    if dips_interval:
        _reschedule_dips_job(jq, chat_id, dips_interval)
        kinds.append("dips")
    if inv_growth is not None and inv_steamid:
        _schedule_inventory_job(jq, chat_id)
        kinds.append("инвентарь")

    # Поддержка ботовых ордеров на CSFloat. Первая сверка — через пару минут:
    # старт и так занят прогревом, а ордерам минута не горит.
    try:
        _, _, auto_minutes = await _order_limits(chat_id)
        if not auto_minutes:
            return kinds
        if not await get_bot_orders(chat_id):
            return kinds
    except Exception:
        # Реестр не прочитался — ордера МОГУТ быть. Сверка разберётся
        # сама и, если их нет, просто не перепланирует себя.
        log.warning("orders: chat_id=%s реестр на старте не прочитан", chat_id,
                    exc_info=True)
        auto_minutes = order_desk.DEFAULT_AUTO_MINUTES
    _schedule_orders_job(jq, chat_id, auto_minutes, delay_minutes=3)
    kinds.append("ордера")
    return kinds


async def _on_startup(app: Application):
    await app.bot.set_my_commands(BOT_COMMANDS)
    await _resolve_owner()
    if steam_login.load():
        log.info("вход в Steam поднят: %s", steam_login_status())
    app.job_queue.run_repeating(steam_renew_job, interval=30 * 60, first=10, name="steam_renew")
    for hour in scan_digest.HOURS_MSK:
        app.job_queue.run_daily(
            scan_digest_job, time=dt.time(hour, 0, tzinfo=scan_digest.MSK), name=f"scan_digest_{hour}")
    if ALLOWED_CHAT_IDS:
        log.info("доступ: бот отвечает только чатам %s", sorted(ALLOWED_CHAT_IDS))
    else:
        log.error("доступ: ALLOWED_CHAT_IDS не задан — бот отвечает ЛЮБОМУ в Telegram, "
                  "включая ордера на твой CSFloat-ключ. Задай свой chat_id: на VPS — строка "
                  "ALLOWED_CHAT_IDS=\"<chat_id>\" в /opt/dextrade/.env, потом перезапуск бота.")

    # ДО всего остального, что может тронуть Steam (prewarm, автоскан) —
    # восстанавливаем кулдаун после 429, если рестарт застал его активным.
    # Без этого бот "забывал" бы про ещё не снятый бан на каждом рестарте
    # процесса и тут же пробовал снова, продлевая реальный бан.
    await load_persisted_cooldown()
    if not steam_pace.load():
        # Первый запуск с новой подписью запросов: паузы были за отказы прежней.
        for scope in STEAM_SCOPES:
            await steam_reset_cooldown(scope)
        steam_pace.save()
        log.info("темп лотов: старые паузы Steam сняты, бюджет %d", steam_pace.budget())
    await csfloat_client.load_persisted_cooldown()
    await price_ruler.load()
    # Прокси, добавленные через /proxyadd, живут в хранилище — без этого они
    # пропадали бы при каждом редеплое, а Render передеплоивает часто.
    try:
        stored_proxies = await get_extra_proxies()
    except Exception:
        log.exception("не смог прочитать сохранённые прокси")
        stored_proxies = []
    if stored_proxies:
        raw = " ".join(stored_proxies)
        cs_result = csfloat_client.CSFLOAT_POOL.add(raw)
        steam_result = STEAM_POOL.add(raw)
        log.info(
            "прокси: из хранилища добавлено %d в пул CSFloat и %d в пул Steam "
            "(разобрано %d, дубликатов %d)",
            cs_result.added, steam_result.added, cs_result.seen, cs_result.duplicates,
        )

    if csfloat_client.csfloat_enabled():
        log.info("csfloat: маршрут — %s", csfloat_client.route_description())
        _warn_if_over_budget()
        proxy_problem = csfloat_client.http_proxy_problem()
        if proxy_problem:
            log.error("csfloat: CSFLOAT_HTTP_PROXY задан неверно — %s", proxy_problem)

    # Запасная копия при живой основной джобы чатов не поднимает: иначе
    # автоскан, арбитраж и ордера крутились бы в двух копиях разом — двойные
    # уведомления, двойная нагрузка на Steam и CSFloat. Если основная потом
    # пропадёт и запасная заберёт вебхук, джобы поднимет webhook_watch_job.
    if WEBHOOK_BASE_URL and not await _may_take_webhook():
        log.warning(
            "запасная копия: автоскан, арбитраж, ордера и prewarm не запускаю — "
            "этим занимается основная %s", _url_host(WEBHOOK_HOME_URL),
        )
    else:
        await _start_chat_jobs(app)

    # Срез цен — одна джоба на процесс, а не по чатам: история общая. Первый
    # запуск скоро после старта, чтобы накопление начиналось сразу; повтор от
    # самого себя, чтобы интервал считался от фактического среза. Лишние срезы
    # на частых передеплоях отсекает проверка внутри _take_price_snapshot.
    for job in app.job_queue.get_jobs_by_name(HISTORY_JOB_NAME):
        job.schedule_removal()
    app.job_queue.run_once(price_history_job, when=90, name=HISTORY_JOB_NAME)
    app.job_queue.run_once(market_check_job, when=20, name="market_check")

    # Сторож вебхука (см. webhook_watch_job). На long-polling он ничего не
    # делает: _tg_webhook_path там пустой.
    for job in app.job_queue.get_jobs_by_name(WEBHOOK_WATCH_JOB_NAME):
        job.schedule_removal()
    app.job_queue.run_once(
        webhook_watch_job, when=WEBHOOK_WATCH_SECONDS, name=WEBHOOK_WATCH_JOB_NAME,
    )

    # Не даём Render усыпить основную копию (см. keepalive_job).
    if WEBHOOK_BASE_URL and KEEPALIVE_MINUTES > 0 and _is_home_copy():
        for job in app.job_queue.get_jobs_by_name(KEEPALIVE_JOB_NAME):
            job.schedule_removal()
        app.job_queue.run_repeating(
            keepalive_job, interval=KEEPALIVE_MINUTES * 60, first=60,
            name=KEEPALIVE_JOB_NAME,
        )
        log.info("keepalive: стучусь в свой адрес раз в %d мин, чтобы Render "
                 "не усыплял сервис", KEEPALIVE_MINUTES)

    # Выгрузка лога в репозиторий — только если настроена. Проверяем ЗДЕСЬ, на
    # старте, а не при первой выгрузке: узнать «репозиторий публичный, писать
    # не буду» через полчаса работы хуже, чем сразу. Проверка не должна мешать
    # запуску, поэтому её отказ — это запись в лог, а не исключение наверх.
    if logship.enabled():
        for job in app.job_queue.get_jobs_by_name(LOG_SHIP_JOB_NAME):
            job.schedule_removal()
        try:
            log.info("logship: %s", await logship.check())
            app.job_queue.run_once(
                log_ship_job, when=120, name=LOG_SHIP_JOB_NAME,
            )
        except logship.LogShipError as e:
            log.warning("logship: выгрузка не включена — %s", e)
        except Exception:
            log.exception("logship: не смог проверить настройку выгрузки")
    else:
        log.info("logship: %s", logship.status())


# ---------------------------------------------------------------------------
# Приём апдейтов: webhook вместо long-polling
# ---------------------------------------------------------------------------
# Зачем: Render делает zero-downtime деплой — поднимает новый контейнер и лишь
# потом гасит старый. Telegram же допускает только ОДНОГО читателя getUpdates
# на токен, поэтому в окне пересечения оба контейнера дерутся за апдейты, и
# проигравший падает с "Conflict: terminated by other getUpdates request".
# В логах это повторялось на каждом релизе. Webhook снимает проблему на корню:
# инициатива у Telegram, драться не за что.
#
# Почему не Application.run_webhook: его tornado-сервер регистрирует ровно один
# обработчик — POST на путь вебхука. Любой GET (в т.ч. "/") получит 404, то
# есть health-check, которым UptimeRobot не даёт бесплатному сервису заснуть,
# просто исчезнет. Поэтому апдейты принимает наш собственный HTTP-сервер,
# который и так слушает $PORT ради health-check.
#
# WEBHOOK_BASE_URL пуст (по умолчанию) — работаем на long-polling, как раньше.
# Это и способ отката: снял переменную, передеплоил, вернулся к polling —
# PTB при старте polling всегда сам зовёт delete_webhook, так что подвисшая
# подписка не помешает.
# Render сам сообщает адрес сервиса в RENDER_EXTERNAL_URL. Используем его как
# значение по умолчанию — и как проверку того, что задано вручную.
#
# Зачем. При переезде на новый сервис адрес меняется, а WEBHOOK_BASE_URL
# остаётся от старого. Бот при этом стартует нормально, setWebhook проходит
# успешно — и молча просит Telegram слать апдейты на ЧУЖОЙ хост. Снаружи это
# выглядит как "бот не работает" без единой ошибки в логе; ровно так и вышло
# 2026-08-22, хотя предупреждение об этом было написано в render.yaml.
#
# Полагаться на то, что человек заметит расхождение двух URL в логе, оказалось
# наивно. Теперь при пустой переменной адрес берётся автоматически, а при
# заданном и не совпадающем — громкая ошибка в логе с готовым решением.
RENDER_EXTERNAL_URL = os.environ.get("RENDER_EXTERNAL_URL", "").rstrip("/")
WEBHOOK_BASE_URL = os.environ.get("WEBHOOK_BASE_URL", "").rstrip("/") or RENDER_EXTERNAL_URL


def _warn_if_webhook_url_foreign() -> None:
    """Сказать вслух, если webhook настроен на адрес не этого сервиса."""
    if not WEBHOOK_BASE_URL or not RENDER_EXTERNAL_URL:
        return
    if WEBHOOK_BASE_URL == RENDER_EXTERNAL_URL:
        return
    log.error(
        "WEBHOOK_BASE_URL указывает на ЧУЖОЙ адрес: задано %s, а этот сервис живёт на %s. "
        "Telegram будет слать апдейты туда, и бот не получит НИ ОДНОГО сообщения. "
        "Исправление: убрать переменную WEBHOOK_BASE_URL совсем (адрес подставится сам) "
        "или вписать в неё %s",
        WEBHOOK_BASE_URL, RENDER_EXTERNAL_URL, RENDER_EXTERNAL_URL,
    )


# Основная копия бота — та, что принимает апдейты, когда в Render живут
# несколько сервисов с одним токеном.
#
# Зачем. Вебхук ставит каждая копия при старте, а Render будит все сервисы на
# каждый деплой — апдейты доставались той, что проснулась последней. 2026-10-25
# так ответила dextrade-1: своя база (другие пороги, свои 39 прокси) и ключ
# CSFloat, который CSFloat не принимает («invalid api key»), — /orders не
# прочитал ни одного стакана, хотя у dextrade-af2z ключ рабочий. Удалять
# лишние сервисы — дело человека, а это страховка, пока они есть.
#
# Правило. Основная копия ставит вебхук всегда и забирает его у запасной сразу,
# не дожидаясь ошибок доставки. Запасная ставит вебхук на себя, только если
# основная не отвечает на health-check: сервис удалён (Render отдаёт 404) или
# спит. Основная работает и без этой страховки — значит, ошибка в адресе ниже
# не оставит бота глухим.
#
# Переехали на другой сервис — впишите его адрес в WEBHOOK_HOME_URL (или
# оставьте переменную пустой, тогда основной считается любая копия).
#
# 2026-11-05 бот переехал в новый аккаунт Render — основная dextrade-xzbp.
# Старые копии (af2z, dextrade-1, 7eh4) остаются запасными: без вебхука и без
# джоб чатов, пока xzbp отвечает.
WEBHOOK_HOME_URL = os.environ.get(
    "WEBHOOK_HOME_URL", "https://dextrade-xzbp.onrender.com",
).strip().rstrip("/")
# Сколько ждать ответа основной. Живая отвечает за доли секунды, а спящую
# Render будит до минуты — такую считаем неживой и вебхук берём себе.
WEBHOOK_HOME_PROBE_SECONDS = 10.0

# Бесплатный Render усыпляет веб-сервис через 15 минут без входящих запросов.
# 2026-11-07/08 dextrade-xzbp так и жил: поработал 15–30 минут после команды и
# заснул. Следующая команда будила его — минута тишины, пока Render поднимет
# контейнер и бот стартует, — а пока он спал, не шли ни сверка ордеров, ни
# автоскан. Раньше от сна спасал внешний пингер (UptimeRobot), на новом
# аккаунте его нет. Запрос к собственному публичному адресу проходит через
# балансировщик Render и считается входящим, так что основная копия будит себя
# сама. 0 — выключить (если пингер настроен снаружи или тариф платный).
# Помнить: бесплатных часов у Render 750 в месяц на аккаунт — круглосуточно
# хватает ровно на один сервис.
KEEPALIVE_MINUTES = envcfg.env_int("KEEPALIVE_MINUTES", 10)
KEEPALIVE_JOB_NAME = "keepalive"


async def keepalive_job(context: ContextTypes.DEFAULT_TYPE) -> None:
    """GET на свой публичный адрес — для Render это входящий запрос."""
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(
                f"{WEBHOOK_BASE_URL}/", timeout=aiohttp.ClientTimeout(total=30),
            ) as resp:
                if resp.status != 200:
                    log.warning("keepalive: свой адрес ответил HTTP %s", resp.status)
    except (aiohttp.ClientError, asyncio.TimeoutError) as e:
        log.warning("keepalive: свой адрес не ответил: %s", e)


def _url_host(url: str) -> str:
    """Только хост: в пути вебхука секрет."""
    return url.split("/")[2] if url.count("/") >= 2 else (url or "?")


def _is_home_copy() -> bool:
    """Эта ли копия основная. Без вебхука (long-polling) спорить не с кем."""
    if not WEBHOOK_HOME_URL or not WEBHOOK_BASE_URL:
        return True
    return WEBHOOK_BASE_URL == WEBHOOK_HOME_URL


async def _home_copy_alive() -> bool:
    """Отвечает ли основная копия на health-check (GET → 200 «ok»)."""
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(
                f"{WEBHOOK_HOME_URL}/",
                timeout=aiohttp.ClientTimeout(total=WEBHOOK_HOME_PROBE_SECONDS),
            ) as resp:
                return resp.status == 200 and (await resp.text()).strip() == "ok"
    except (aiohttp.ClientError, asyncio.TimeoutError):
        return False


async def _may_take_webhook() -> bool:
    """Можно ли этой копии ставить вебхук на себя (см. WEBHOOK_HOME_URL)."""
    return _is_home_copy() or not await _home_copy_alive()


# Секрет в заголовке X-Telegram-Bot-Api-Secret-Token: Telegram шлёт его с
# каждым апдейтом, и это единственный способ отличить настоящий апдейт от
# чужого POST'а на наш URL. Необязателен, но без него мы верим кому угодно.
TG_WEBHOOK_SECRET = os.environ.get("TG_WEBHOOK_SECRET", "").strip()

# Путь вебхука не угадать со стороны, но и токен в URL не светим (он попадал бы
# в логи Render и в заголовки Referer): берём необратимый хэш от токена.
def _webhook_path(token: str) -> str:
    return "tg/" + hashlib.sha256(token.encode()).hexdigest()[:32]


# Заполняются перед стартом приёма апдейтов; до этого момента webhook отвечает
# 503 — сервер слушает порт раньше, чем поднимается Application.
_tg_application = None
_tg_loop: asyncio.AbstractEventLoop | None = None
_tg_webhook_path = ""


class _HealthHandler(BaseHTTPRequestHandler):
    """
    Health-check (GET/HEAD на что угодно) плюс приём апдейтов Telegram
    (POST на _tg_webhook_path), если включён режим webhook.
    """

    def do_GET(self):
        self.send_response(200)
        self.end_headers()
        self.wfile.write(b"ok")

    def do_HEAD(self):
        # Без этого HEAD-запросы (от UptimeRobot/прокси Render) ловят 501
        # Not Implemented из BaseHTTPRequestHandler по умолчанию, хотя бот жив.
        self.send_response(200)
        self.end_headers()

    def do_POST(self):
        if not _tg_webhook_path or self.path.lstrip("/") != _tg_webhook_path:
            self._reply(404, b"not found")
            return
        if TG_WEBHOOK_SECRET and self.headers.get(
            "X-Telegram-Bot-Api-Secret-Token"
        ) != TG_WEBHOOK_SECRET:
            log.warning("webhook: POST с неверным секретом, игнорирую")
            self._reply(403, b"forbidden")
            return
        if _tg_application is None or _tg_loop is None:
            self._reply(503, b"not ready")
            return

        try:
            length = int(self.headers.get("Content-Length") or 0)
            payload = json.loads(self.rfile.read(length).decode("utf-8"))
            update = Update.de_json(payload, _tg_application.bot)
        except Exception:
            log.exception("webhook: не смог разобрать апдейт")
            self._reply(400, b"bad request")
            return

        # HTTP-сервер живёт в отдельном потоке, а очередь апдейтов — в
        # asyncio-цикле бота, поэтому кладём через run_coroutine_threadsafe.
        # Отвечаем Telegram сразу, не дожидаясь обработки: он ретраит по
        # таймауту, а обработка предмета может занять минуты.
        try:
            asyncio.run_coroutine_threadsafe(
                _tg_application.update_queue.put(update), _tg_loop
            )
        except Exception:
            log.exception("webhook: не смог поставить апдейт в очередь")
            self._reply(500, b"error")
            return
        self._reply(200, b"ok")

    def _reply(self, code: int, body: bytes):
        self.send_response(code)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, format, *args):
        pass  # не засоряем логи health-чеками от UptimeRobot


def _start_health_server():
    """
    Render (Web Service) ждёт, что процесс слушает $PORT — без этого он решит,
    что деплой не удался, и будет перезапускать контейнер. Плюс сюда же будет
    стучаться UptimeRobot, чтобы бесплатный сервис не засыпал по бездействию,
    и (в режиме webhook) сам Telegram с апдейтами.
    Работает в отдельном потоке, чтобы не мешать asyncio-циклу python-telegram-bot.

    ThreadingHTTPServer, а не HTTPServer: обычный обрабатывает запросы строго
    по одному, и тогда health-check от UptimeRobot вставал бы в очередь за
    апдейтами Telegram (и наоборот). Для health-check это означало бы ложное
    "сервис не отвечает".
    """
    port = envcfg.env_int("PORT", 8080)
    # Порт нужен только вебхуку и Render. На VPS (long-polling) в него никто не
    # стучится, и занятый порт — не повод не запускаться: 2026-12-26 порт
    # заняла другая программа на сервере, и бот двое суток падал на этой
    # строке, 33 тысячи перезапусков подряд.
    try:
        server = ThreadingHTTPServer(("0.0.0.0", port), _HealthHandler)
    except OSError as e:
        if WEBHOOK_BASE_URL or os.environ.get("RENDER"):
            raise
        log.warning("health-check: порт %d недоступен (%s) — работаю без него, "
                    "на long-polling он не нужен", port, e)
    else:
        threading.Thread(target=server.serve_forever, daemon=True).start()
        log.info("health-check сервер слушает порт %d", port)
    log.info("версия кода: %s", deployed_version())
    log.info("история продаж Steam: %s", steam_history.routes_description())


# Telegram принимает секрет только из этих символов, 1-256 длиной. Несоблюдение
# он ловит на set_webhook ошибкой "Secret token contains unallowed characters" —
# и раньше это роняло весь процесс, а Render уходил в цикл перезапусков. Лучше
# проверить самим и сказать понятным текстом, что именно не так.
_WEBHOOK_SECRET_RE = re.compile(r"^[A-Za-z0-9_-]{1,256}$")


def _webhook_secret_problem() -> str | None:
    """Что не так с TG_WEBHOOK_SECRET, либо None если всё в порядке (в т.ч. если он не задан)."""
    if not TG_WEBHOOK_SECRET:
        return None
    if _WEBHOOK_SECRET_RE.match(TG_WEBHOOK_SECRET):
        return None

    # Разбираем причину отдельно: при слишком длинном, но корректном по символам
    # секрете список "плохих символов" пуст, и сообщение про символы сбивало бы с толку.
    bad = sorted({c for c in TG_WEBHOOK_SECRET if not re.match(r"[A-Za-z0-9_-]", c)})
    if bad:
        return (
            f"TG_WEBHOOK_SECRET содержит символы, которых Telegram не принимает: {bad}. "
            f"Разрешены только латинские буквы, цифры, _ и - (длина 1-256)."
        )
    return (
        f"TG_WEBHOOK_SECRET длиной {len(TG_WEBHOOK_SECRET)} — Telegram принимает от 1 до 256 символов."
    )


async def _run_with_webhook(app, token: str) -> bool:
    """
    Приём апдейтов через webhook: Telegram сам шлёт их на наш HTTPS-адрес.
    Application ведём вручную (initialize/start), потому что апдейты в очередь
    кладёт наш HTTP-сервер, а не Updater — см. комментарий у WEBHOOK_BASE_URL.

    Возвращает False, если поднять webhook не удалось — тогда main() уходит на
    long-polling. Падать нельзя: Render перезапускает процесс на любой выход, и
    ошибка конфигурации превращается в бесконечный цикл перезапусков вместо
    работающего (пусть и на polling) бота.
    """
    global _tg_application, _tg_loop, _tg_webhook_path

    _warn_if_webhook_url_foreign()
    url = f"{WEBHOOK_BASE_URL}/{_webhook_path(token)}"
    await app.initialize()

    # post_init ПРИХОДИТСЯ звать руками — и это не перестраховка.
    #
    # Application.initialize() его НЕ вызывает; в PTB это делают только
    # run_polling() и run_webhook(), что прямо написано в докстринге метода:
    # "Does *not* call post_init - that is only done by run_polling and
    # run_webhook". Мы ведём Application вручную, потому что апдейты в очередь
    # кладёт наш HTTP-сервер, а не Updater, — значит и post_init на нас.
    #
    # Здесь раньше стоял комментарий "здесь же отрабатывает post_init", и он
    # был просто неверен. Ценой этого в webhook-режиме молча не работало ВСЁ
    # содержимое _on_startup: не восстанавливались кулдауны Steam и CSFloat
    # после рестарта (бот заново долбился в забаненный адрес), не поднимался
    # prewarm, не поднималось меню команд и, заметнее всего, не восстанавливались
    # джобы автоскана — и вотчлиста, и арбитража. Ручной /setarb ставил джобу в
    # памяти процесса, но любой редеплой её терял, а Render передеплоивает часто,
    # так что автоскан фактически не работал никогда.
    #
    # Ошибка в восстановлении не должна ронять процесс: Render перезапускает
    # бота на любой выход, и одна неудачная джоба превратилась бы в цикл
    # перезапусков вместо работающего бота.
    if app.post_init:
        try:
            await app.post_init(app)
        except Exception:
            log.exception("webhook: post_init упал — бот поднимется без восстановленного состояния")

    # Запасная копия у живой основной вебхук не забирает (см. WEBHOOK_HOME_URL):
    # апдейты так и идут основной, а эта копия просто доживает до сна.
    stand_by = not await _may_take_webhook()
    if stand_by:
        log.warning(
            "webhook: эта копия (%s) запасная, основная %s отвечает — вебхук "
            "на себя не ставлю, апдейты идут туда",
            _url_host(WEBHOOK_BASE_URL), _url_host(WEBHOOK_HOME_URL),
        )

    # Flood control — это «подожди», а не «не выйдет».
    #
    # Render передеплоивает все сервисы разом, и 2026-10-24 три копии бота
    # позвали setWebhook в одну секунду. Третья получила «Flood control
    # exceeded. Retry in 1 seconds» и откатилась на long-polling, а polling при
    # старте снимает вебхук — то есть отключила приём апдейтов у остальных.
    if not stand_by:
        for attempt in range(1, WEBHOOK_SET_ATTEMPTS + 1):
            try:
                await app.bot.set_webhook(
                    url=url,
                    secret_token=TG_WEBHOOK_SECRET or None,
                    allowed_updates=Update.ALL_TYPES,
                )
                break
            except RetryAfter as e:
                if attempt == WEBHOOK_SET_ATTEMPTS:
                    log.exception("webhook: Telegram так и не дал поставить вебхук, "
                                  "откатываюсь на long-polling")
                    await app.shutdown()
                    return False
                pause = e.retry_after
                pause = pause.total_seconds() if hasattr(pause, "total_seconds") else float(pause)
                # Разброс — чтобы копии, получившие отказ вместе, не пришли снова
                # в одну и ту же секунду.
                pause += attempt + secrets.randbelow(3000) / 1000
                log.warning(
                    "webhook: Telegram просит подождать (flood control) — повторю "
                    "через %.1f с, попытка %d из %d", pause, attempt, WEBHOOK_SET_ATTEMPTS,
                )
                await asyncio.sleep(pause)
            except Exception:
                log.exception("webhook: set_webhook не удался, откатываюсь на long-polling")
                await app.shutdown()
                return False

    await app.start()

    # Публикуем состояние для HTTP-потока только после старта Application:
    # до этого POST'ы должны получать 503, а не падать на полуготовом объекте.
    _tg_application, _tg_loop = app, asyncio.get_running_loop()
    _tg_webhook_path = _webhook_path(token)

    if not stand_by:
        log.info(
            "Режим webhook: апдейты принимаются на %s (секрет %s)",
            _url_host(url), "задан" if TG_WEBHOOK_SECRET else "НЕ задан — стоит задать TG_WEBHOOK_SECRET",
        )

    try:
        await asyncio.Event().wait()  # работаем, пока процесс не погасят
    finally:
        _tg_application = None
        await app.stop()
        await app.shutdown()
        await close_http_session()
    return True


async def on_error(update: object, context: ContextTypes.DEFAULT_TYPE) -> None:
    """
    Последний рубеж: неожиданное исключение в любой команде, кнопке или джобе.

    Без него python-telegram-bot просто пишет трейсбек в лог и молчит — а лог
    на Render живёт в другом окне, и со стороны чата сбой выглядит как «бот
    задумался и не ответил». Ошибку, из-за которой команда не отработала,
    человек должен видеть там же, где отдал команду.

    Куда слать. У джоб нет update, поэтому chat_id ищем сначала в апдейте,
    потом в данных джобы; если чата определить не удалось, ограничиваемся
    логом — рассылать сбой всем подряд хуже, чем промолчать.

    Текст чистим (scan_errors.scrub): в исключение легко попадает пароль от
    прокси или кусок куки, а сообщение в Telegram — это уже наружу.
    """
    exc = context.error
    if (isinstance(exc, Conflict) and not WEBHOOK_BASE_URL
            and "webhook" in str(exc).lower()):
        # Мы на long-polling (VPS), а вебхук на себя поставила чужая копия
        # (Render). PTB сам снимает вебхук только при старте — снимаем и тут,
        # иначе каждый getUpdates до перезапуска будет падать с Conflict.
        log.warning("Telegram: вебхук поставила другая копия бота — снимаю, работаю на polling")
        try:
            await context.bot.delete_webhook()
        except Exception as e:
            log.warning("delete_webhook не удался: %s", e)
        return
    log.exception("необработанная ошибка", exc_info=exc)

    chat_id = None
    if isinstance(update, Update) and update.effective_chat:
        chat_id = update.effective_chat.id
    elif getattr(context, "job", None) is not None:
        data = context.job.data or {}
        chat_id = data.get("chat_id") if isinstance(data, dict) else None
    if chat_id is None:
        return

    where = ""
    if isinstance(update, Update) and update.effective_message and update.effective_message.text:
        where = f" на «{update.effective_message.text.split()[0]}»"
    elif getattr(context, "job", None) is not None:
        where = f" в фоновой задаче «{context.job.name}»"

    try:
        await context.bot.send_message(
            chat_id=chat_id,
            text=f"❌ Сбой{where}: {scan_errors.reason(exc)}\nПодробности — в логах Render.",
        )
    except Exception:
        # Отправка отчёта об ошибке сама упала — это уже только в лог, иначе
        # получится бесконечная петля из обработчика ошибок в самого себя.
        log.exception("не удалось отправить сообщение об ошибке в chat_id=%s", chat_id)


def _parse_allowed_chat_ids(raw: str) -> frozenset[int]:
    """ALLOWED_CHAT_IDS: chat_id через запятую/пробел. Мусор пропускаем с ошибкой в логе."""
    out = set()
    for part in re.split(r"[\s,;]+", raw.strip()):
        if not part:
            continue
        try:
            out.add(int(part))
        except ValueError:
            log.error("ALLOWED_CHAT_IDS: «%s» — не число, пропускаю", part)
    return frozenset(out)


# Кому бот вообще отвечает. Бот работает на ОДИН глобальный CSFloat-ключ
# владельца, общие прокси, общие цены и кулдауны — без этого списка любой, кто
# нашёл бота в Telegram, мог ставить и снимать ордера за чужие деньги, сбросить
# прокси и цены и скачать логи. Пусто — бот открыт всем (как раньше), но на
# старте пишет об этом ошибку в лог.
ALLOWED_CHAT_IDS = _parse_allowed_chat_ids(os.environ.get("ALLOWED_CHAT_IDS", ""))
_denied_logged: set[int] = set()


def _chat_allowed(update) -> bool:
    if not ALLOWED_CHAT_IDS:
        return True
    chat = getattr(update, "effective_chat", None)
    chat_id = chat.id if chat is not None else None
    if chat_id in ALLOWED_CHAT_IDS:
        return True
    if chat_id not in _denied_logged:
        # Один раз на чат, чтобы чужой спам не забил логи.
        _denied_logged.add(chat_id)
        log.warning("доступ: апдейт из чужого chat_id=%s — игнорирую", chat_id)
    return False


def _steam_first(handler):
    """
    Обработчик команды или кнопки: его запросы к Steam идут вне очереди.

    Человек ждёт ответа, а фоновые прогоны и /scanall — нет: без этого на
    единственной полосе (без прокси) команда стояла за всеми воркерами скана.
    Сами сканы вотчлиста приоритет снимают (_run_watchlist_scan), даже когда
    их запустили командой.
    """
    @functools.wraps(handler)
    async def wrapped(update, context):
        if not _chat_allowed(update):
            query = getattr(update, "callback_query", None)
            if query is not None:
                try:
                    await query.answer()  # чтобы у чужого не крутились часики
                except Exception as e:
                    log.debug("доступ: не ответил на кнопку чужого: %s", e)
            return None
        token = set_steam_priority(True)
        try:
            return await handler(update, context)
        finally:
            reset_steam_priority(token)
    return wrapped


def _build_application(token: str):
    """
    Собрать Application со всеми обработчиками. Отдельной функцией, потому что
    при откате с webhook на polling объект приходится строить заново: он уже
    прошёл initialize()/shutdown(), а run_polling() зовёт initialize() сам, и
    дважды инициализировать один и тот же Application нельзя.
    """
    # concurrent_updates: без него python-telegram-bot берёт в работу ровно
    # ОДИН апдейт за раз (max_concurrent_updates=1 — значение по умолчанию), и
    # пока /scanall идёт свои несколько минут, бот не отвечает вообще ни на
    # что: ни /help, ни кнопки меню, которым Steam даже не нужен. Команды при
    # этом не терялись, а копились и вываливались все разом после скана —
    # снаружи это выглядело как зависание.
    #
    # Общую очередь к Steam это не отменяет и не должно: цены ходят одной
    # полосой на процесс (pricing.PRICE_REQUEST_INTERVAL), иначе прилетает 429.
    # Команда, которой нужна живая цена, по-прежнему ждёт своей очереди — но
    # теперь ждёт только она, а не весь бот.
    #
    # Плата за это — прогоны могут пойти параллельно, поэтому у каждого стоит
    # замок «уже идёт» (_watchlist_running, _arb_running, _dips_running,
    # _markets_running).
    app = (
        Application.builder()
        .token(token)
        .concurrent_updates(True)
        .post_init(_on_startup)
        .build()
    )
    # Из одного реестра — и обработчики, и меню Telegram, и /help. Раньше это
    # были три списка, и справочник от них отставал на треть команд.
    for cmd in COMMANDS:
        app.add_handler(CommandHandler(cmd.name, _steam_first(cmd.handler)))
    # Кнопки ордеров — раньше общего разбора меню: тот ловит любые нажатия.
    app.add_handler(CallbackQueryHandler(
        _steam_first(orders_callback), pattern=rf"^{ORDER_CB}\|",
    ))
    app.add_handler(CallbackQueryHandler(_steam_first(menu_callback)))
    app.add_handler(MessageHandler(filters.Document.ALL, _steam_first(handle_document)))
    app.add_handler(MessageHandler(
        filters.TEXT & ~filters.COMMAND, _steam_first(handle_text_selection),
    ))
    app.add_error_handler(on_error)
    return app


def _moved_to_vps() -> bool:
    """
    Бот переехал на VPS (deploy/vps_enabled = on), а этот процесс — на Render.

    Копии на Render (основная и запасные) деплоятся из того же main. Если хоть
    одна осталась не приостановленной, она ставит вебхук на себя и отнимает
    Telegram у VPS: 2026-12-20 af2z и dextrade-1 через минуту после переезда
    сделали ровно это, и VPS получал Conflict на каждый getUpdates.
    """
    if not os.environ.get("RENDER"):
        return False
    try:
        with open(os.path.join(os.path.dirname(os.path.abspath(__file__)),
                               "deploy", "vps_enabled"), encoding="utf-8") as f:
            flag = f.read().strip()
    except OSError:
        return False
    return flag == "on"


def main():
    token = os.environ["TG_BOT_TOKEN"]
    _start_health_server()
    if _moved_to_vps():
        # Только health-check, чтобы Render не крутил перезапуски; к Telegram
        # не подключаемся вовсе — ни вебхуком, ни polling.
        log.warning("Бот работает на VPS (deploy/vps_enabled = on) — эта копия на Render "
                    "в Telegram не подключается. Приостанови сервис на Render.")
        threading.Event().wait()
        return
    app = _build_application(token)

    use_webhook = bool(WEBHOOK_BASE_URL)
    if use_webhook:
        problem = _webhook_secret_problem()
        if problem:
            # Не падаем: Render перезапускает процесс на любой выход, и опечатка
            # в переменной окружения превратилась бы в цикл перезапусков вместо
            # работающего бота. Работаем на polling и громко говорим, что чинить.
            log.error("%s Webhook не включён, работаю на long-polling.", problem)
            use_webhook = False

    if use_webhook:
        use_webhook = asyncio.run(_run_with_webhook(app, token))
        if not use_webhook:
            # set_webhook не прошёл — Application уже выключен, строим заново:
            # run_polling() сам зовёт initialize(), а дважды инициализировать
            # один и тот же объект нельзя.
            app = _build_application(token)

    if not use_webhook:
        # Long-polling — прежнее поведение и путь отката. PTB при старте
        # polling сам зовёт delete_webhook, так что снять WEBHOOK_BASE_URL и
        # передеплоить достаточно, чтобы вернуться сюда без ручной уборки.
        log.info("Режим long-polling")
        app.run_polling()


if __name__ == "__main__":
    main()
