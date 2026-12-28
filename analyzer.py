"""
Логика отбора: сколько стоит набор стикеров на лоте и укладывается ли
цена лота в "минимальная цена голого скина + стоимость стикеров + не более
N% наценки сверху".
"""

import logging
from dataclasses import dataclass, field
from urllib.parse import quote

import envcfg
from steam_client import Listing

log = logging.getLogger("steam_bot.analyzer")

# Предельный разброс между окнами цены Steam, в процентах. Выше — цена
# считается неустойчивой и в арбитраж не идёт (см. find_arbitrage_offers).
# 40% выбрано с запасом: обычные колебания ликвидного предмета за три месяца
# заметно меньше, а случаи, которые нас подвели, расходились в 2-3 раза.
MAX_PRICE_SPREAD_PCT = 40.0

STREAK_THRESHOLD = 4  # от скольки подряд идущих одинаковых стикеров считаем это "стриком"

# Наклейка с износом больше этого — «затёртая» и в стоимость набора не идёт.
# 0 — любая потёртость. Износ из inspect-ссылки: 0 — целая, 1 — стёрта.
STICKER_MAX_WEAR = envcfg.env_float("STICKER_MAX_WEAR", 0.0)


def worn_flags(listing: Listing) -> list[bool]:
    """Какие наклейки лота затёрты. Износ неизвестен — считаем целой (как и раньше)."""
    wear = listing.sticker_wear
    if wear is None or len(wear) != len(listing.stickers):
        return [False] * len(listing.stickers)
    return [w > STICKER_MAX_WEAR + 1e-6 for w in wear]


@dataclass
class Offer:
    price: float
    floor_price: float
    overpay: float
    stickers_value: float
    markup_pct: float
    stickers: list[str]
    streak: int = 0  # длина самой длинной последовательности подряд одинаковых стикеров (0-5)
    inspect_link: str | None = None
    # Флоат лота, если его удалось раскодировать локально из inspect-ссылки
    # (см. cs_inspect.py). Показывается справочно на ЛЮБОМ оффере — декодирование
    # бесплатное, сетевых запросов не требует.
    float_value: float | None = None
    # True, если лот попал в подборку ИМЕННО из-за редкого флоата, а не по стикерам.
    found_by_float: bool = False
    # Износ наклеек (как Listing.sticker_wear) и какие из них затёрты — не в счёт.
    sticker_wear: list[float] | None = None
    worn: list[bool] = field(default_factory=list)
    worn_value: float = 0.0  # сколько стоили бы затёртые, будь они целыми


def _floor_price(listings: list[Listing]) -> float:
    """
    Базовая цена голого скина — цена самого первого лота на самой первой
    странице листингов (Steam Market всегда отдаёт лоты отсортированными
    от дешёвых к дорогим), независимо от того, есть на нём стикеры или нет.
    """
    return listings[0].price if listings else 0.0


def _max_streak(stickers: list[str]) -> int:
    """
    Длина самой длинной последовательности ПОДРЯД идущих одинаковых стикеров.
    stickers идут в порядке слотов на оружии (см. steam_client._parse_listings_html),
    поэтому совпадение соседних элементов списка = совпадение соседних слотов.
    """
    if not stickers:
        return 0
    best = cur = 1
    for i in range(1, len(stickers)):
        if stickers[i] == stickers[i - 1]:
            cur += 1
            best = max(best, cur)
        else:
            cur = 1
    return best


# Почему лоты не проходят стикерный отбор. Копится по всему прогону, потому что
# find_offers зовётся на КАЖДЫЙ предмет: сто сорок отдельных строк в логе никто
# читать не станет, а одна сводная отвечает ровно на тот вопрос, который
# возникает при пустом прогоне.
#
# Такая разбивка давно есть у арбитражного отбора (find_arbitrage_offers) и там
# не раз спасала: по ней сразу видно, строгий у нас порог или сломались данные.
# Стикерному отбору — основному в этом боте — её не сделали, и он молчал
# совсем. Прогон отчитывался «проверено 142 предмета», разбор рапортовал 6864
# понятых лота и 2343 со стикерами, а находок ноль, и почему — неизвестно.
_offer_drops: dict[str, float] = {}
# Пороги, с которыми отбор шёл в последний раз. Без них разбивка не читается:
# «лучшая наценка 6%» ничего не значит, пока не сказано, что порог 5% — и
# именно этого числа не хватило, чтобы понять, строг порог или рынок пуст.
_offer_limits: dict[str, float | None] = {}


def offer_limits() -> dict:
    """Пороги последнего отбора — для той же сводки, что и offer_drops()."""
    return dict(_offer_limits)


def offer_drops() -> dict[str, float]:
    """Счётчики отсева стикерного отбора. best_markup — лучшая наценка за прогон."""
    return dict(_offer_drops)


def _drop(reason: str) -> None:
    _offer_drops[reason] = _offer_drops.get(reason, 0) + 1


def find_offers(
    listings: list[Listing],
    sticker_prices: dict[str, float],
    min_stickers_value: float = 5.0,
    max_markup_pct: float = 7.0,
    streak_max_markup_pct: float | None = None,
    min_price: float | None = None,
    max_price: float | None = None,
    listing_floats: dict[str, float] | None = None,
    min_sticker_ratio: float | None = None,
    floor_price: float | None = None,
) -> list[Offer]:
    """
    streak_max_markup_pct: отдельный порог наценки для "стрик"-лотов (от
    STREAK_THRESHOLD подряд идущих одинаковых стикеров) — None означает не
    задан, для таких лотов действует обычный max_markup_pct, как для всех.
    min_price/max_price: фильтр по итоговой цене лота (с учётом стикеров),
    любой из них можно не задавать (None = без ограничения с этой стороны).
    listing_floats: раскодированные флоаты по inspect_link — на отбор НЕ влияют,
    подставляются в оффер справочно, чтобы показать флоат в сообщении.
    """
    listing_floats = listing_floats or {}
    # Передают, когда listings — порция из середины списка: её первый лот не самый дешёвый.
    if floor_price is None:
        floor_price = _floor_price(listings)
    _offer_limits.update(
        {
            "набор от $": min_stickers_value,
            "наценка до %": max_markup_pct,
            "наценка для стрика до %": streak_max_markup_pct,
            "набор тяжелее скина в": min_sticker_ratio,
            "лот от $": min_price,
            "лот до $": max_price,
        }
    )

    offers = []
    for listing in listings:
        _drop("всего лотов")
        if not listing.stickers:
            _drop("без стикеров")
            continue
        if min_price is not None and listing.price < min_price:
            _drop("лот дешевле порога")
            continue
        if max_price is not None and listing.price > max_price:
            _drop("лот дороже порога")
            continue

        # Затёртые наклейки в стоимость набора не идут: порог, вес набора и
        # наценку считаем только по целым. Лишние затёртые лот не губят —
        # если целые сами набирают порог, лот проходит, а затёртые помечены.
        worn = worn_flags(listing)
        full_value = sum(sticker_prices.get(s, 0.0) for s in listing.stickers)
        stickers_value = sum(
            sticker_prices.get(s, 0.0) for s, w in zip(listing.stickers, worn) if not w
        )
        if stickers_value < min_stickers_value:
            # Отдельно считаем случай, когда цен на стикеры просто нет: это не
            # «дешёвый набор», а дыра в прайс-листе, и лечится она совсем
            # другим. Без разделения обе беды выглядели одинаково.
            if full_value >= min_stickers_value:
                _drop("порог добирают только затёртые наклейки")
            else:
                _drop("цен на стикеры нет" if full_value == 0 else "набор дешевле порога")
            continue

        # Наклейки должны перекрывать цену самого скина в min_sticker_ratio раз.
        #
        # Это порог АБСОЛЮТНОЙ весомости набора, и он отвечает на другой вопрос,
        # чем max_markup_pct. Наценка говорит «сколько сверху просят за
        # наклейки»: на дешёвом скине она бывает отличной, но набор при этом
        # стоит копейки, и возиться не с чем. Здесь же условие «наклейки стоят
        # заметно дороже носителя» — то есть лот интересен именно как набор.
        #
        # Считаем от floor_price (цена голого скина), а не от цены лота: цена
        # лота уже включает наклейки, и делить одно на другое значило бы
        # сравнивать величину с ней же самой.
        if min_sticker_ratio is not None:
            if floor_price <= 0 or stickers_value < floor_price * min_sticker_ratio:
                _drop("набор легче скина")
                continue

        # насколько этот лот дороже голого скина — это и есть "цена, которую
        # продавец просит за стикеры" по факту; сравниваем её с реальной
        # стоимостью стикеров, а не с полной ценой лота
        overpay = listing.price - floor_price

        # markup_pct = какую долю реальной стоимости стикеров ты фактически
        # платишь сверху. 0% — стикеры достались бесплатно, 100% — платишь
        # ровно их полную стоимость (уже не выгодно), больше 100% — переплата.
        markup_pct = (overpay / stickers_value) * 100 if stickers_value else float("inf")

        # Затёртая наклейка стрик рвёт: «четыре одинаковых» ценны целыми.
        streak = _max_streak([
            f"\0worn{i}" if w else s for i, (s, w) in enumerate(zip(listing.stickers, worn))
        ])
        effective_max_markup = (
            streak_max_markup_pct
            if streak >= STREAK_THRESHOLD and streak_max_markup_pct is not None
            else max_markup_pct
        )

        # Лучшая наценка за прогон — самое полезное число при пустом
        # результате. Оно отвечает, насколько мы промахнулись: 8% при пороге
        # 7% значит «порог чуть строг», а 340% — «рынка тут нет вовсе», и это
        # разные выводы с разными действиями.
        best = _offer_drops.get("best_markup")
        if best is None or markup_pct < best:
            _offer_drops["best_markup"] = markup_pct

        if markup_pct > effective_max_markup:
            _drop("наценка выше порога")
        else:
            _drop("прошло")
            offers.append(
                Offer(
                    price=listing.price,
                    floor_price=floor_price,
                    overpay=overpay,
                    stickers_value=stickers_value,
                    markup_pct=markup_pct,
                    stickers=listing.stickers,
                    streak=streak,
                    inspect_link=listing.inspect_link,
                    float_value=listing_floats.get(listing.inspect_link) if listing.inspect_link else None,
                    sticker_wear=listing.sticker_wear,
                    worn=worn,
                    worn_value=full_value - stickers_value,
                )
            )

    offers.sort(key=lambda o: o.markup_pct)
    return offers


def find_float_offers(
    listings: list[Listing],
    listing_floats: dict[str, float],
    float_low_max: float,
    float_high_min: float,
    max_markup_pct: float | None = None,
    float_low_min: float = 0.0,
    float_high_max: float = 1.0,
    floor_price: float | None = None,
) -> list[Offer]:
    """
    Отдельная, не связанная со стикерами подборка — лот интересен, если его
    флоат попадает в диапазон FN [float_low_min, float_low_max] ИЛИ в диапазон
    BS [float_high_min, float_high_max].

    Внешние границы (float_low_min, float_high_max) по умолчанию открыты — 0 и
    1, то есть прежнее поведение «просто близко к нулю или к единице». Задавать
    их имеет смысл, когда самые крайние значения уже не находка: флоат 0.0001
    известен всем, у него своя цена и своя витрина, и тратить на него проверки
    незачем. Диапазон отсекает такие лоты снизу, оставляя ту зону, где редкость
    ещё есть, а наценки за неё ещё нет.

    listing_floats — уже раскодированные флоаты по inspect_link (декодируются
    локально в cs_inspect.py, сюда приходят готовыми — этот модуль сети не
    касается). Лоты без стикеров сюда тоже попадают — критерий чисто по флоату.

    max_markup_pct: насколько цена лота может быть выше самого дешёвого лота
    этого предмета (floor_price), чтобы находка всё ещё считалась "недооценённой"
    редким флоатом, а не просто дорогим лотом, который продавец и так продаёт
    по honest-цене за редкость. None — без ограничения по цене (как раньше).
    """
    # Передают, когда listings — порция из середины списка: её первый лот не самый дешёвый.
    if floor_price is None:
        floor_price = _floor_price(listings)

    offers = []
    for listing in listings:
        if not listing.inspect_link:
            continue
        float_value = listing_floats.get(listing.inspect_link)
        if float_value is None:
            continue
        in_fn = float_low_min <= float_value <= float_low_max
        in_bs = float_high_min <= float_value <= float_high_max
        if not (in_fn or in_bs):
            continue

        overpay = listing.price - floor_price
        # markup_pct = на сколько % цена лота выше самого дешёвого лота этого
        # предмета — та же идея, что и наценка по стикерам (overpay/floor_price
        # вместо overpay/stickers_value, потому что у флоата нет своей "цены",
        # с которой можно сравнить переплату).
        markup_pct = (overpay / floor_price) * 100 if floor_price else float("inf")
        if max_markup_pct is not None and markup_pct > max_markup_pct:
            continue

        offers.append(
            Offer(
                price=listing.price,
                floor_price=floor_price,
                overpay=overpay,
                stickers_value=0.0,  # флоат-подборка цену стикеров не учитывает
                markup_pct=markup_pct,
                stickers=listing.stickers,
                inspect_link=listing.inspect_link,
                float_value=float_value,
                found_by_float=True,
            )
        )

    # самые "экстремальные" (ближе к 0 или к 1) — наверх
    offers.sort(key=lambda o: min(o.float_value, 1 - o.float_value))
    return offers


# ---------------------------------------------------------------------------
# Кросс-маркет арбитраж: лот дешевле на CSFloat, чем стоит на Steam.
# Данные приходят одним ответом CSFloat (там уже есть и цена Steam, и цены
# наклеек), поэтому в Steam за ними ходить не нужно — см. csfloat_client.py.
# ---------------------------------------------------------------------------

# Steam забирает комиссию с продавца (~13% от цены, которую платит покупатель).
# Без её учёта "скидка 15%" выглядит прибылью, хотя ею не является.
STEAM_FEE_MULTIPLIER = 0.87


@dataclass
class ArbOffer:
    market_hash_name: str
    csfloat_price: float
    steam_price: float
    discount_pct: float          # на сколько % дешевле цены Steam
    net_after_fee: float         # сколько останется, если перепродать в Steam по той же цене
    listing_id: str
    steam_volume: int | None = None
    float_value: float | None = None
    wear_name: str | None = None
    stickers: list[str] = None
    stickers_value: float = 0.0
    # Наценка за наклейки по той же формуле, что у стикерного арбитража в Steam:
    # сколько сверх голой цены платишь относительно реальной стоимости набора.
    # None — если наклеек нет или их цены неизвестны.
    sticker_markup_pct: float | None = None
    stickers_unpriced: int = 0
    inspect_link: str | None = None
    watchers: int = 0
    # Окно прайс-листа, из которого взята steam_price. Показывается в
    # сообщении: цена за сутки и цена за неделю — разные основания для решения.
    steam_price_window: str | None = None
    # Что говорит про цену ВТОРОЙ источник — подтверждает или спорит.
    # Согласие двух независимых оценок сильно повышает доверие к находке,
    # расхождение — прямой повод проверить предмет руками перед покупкой.
    steam_price_second_opinion: str | None = None
    # Сколько ЕЩЁ таких же лотов нашлось в этом прогоне помимо этого.
    # Наклейки и прочий ширпотреб продаются десятками одинаковых копий, и без
    # схлопывания одна находка занимала всю подборку.
    duplicate_count: int = 0
    # Были ли продажи в Steam за последнюю неделю. False — предмет не торгуется,
    # и «выгода» бумажная: купить можно, выйти обратно не факт.
    steam_sales_recent: bool | None = None
    # Сошлись ли два независимых источника цены. См. CSFloatListing.
    steam_price_confirmed: bool | None = None
    # Оценка источника до приведения к линейке. См. CSFloatListing.
    steam_price_raw: float | None = None

    def __post_init__(self):
        if self.stickers is None:
            self.stickers = []

    @property
    def url(self) -> str:
        return f"https://csfloat.com/item/{self.listing_id}"

    @property
    def steam_url(self) -> str:
        """
        Страница предмета на Steam Market. quote с safe="" обязателен: в именах
        есть и пробелы, и '|', и скобки, а незакодированный '|' Telegram в
        ссылку не превращает.
        """
        return (
            "https://steamcommunity.com/market/listings/730/"
            + quote(self.market_hash_name, safe="")
        )


def _collapse_duplicates(offers: list[ArbOffer]) -> list[ArbOffer]:
    """
    Схлопнуть лоты одного и того же предмета в одну находку.

    Зачем: дедуп по listing_id ловит только повторную отправку ОДНОГО лота, а
    одинаковых лотов у предмета бывает много — наклейки и ширпотреб продаются
    десятками взаимозаменяемых копий по одной цене. В проде это дало 13
    одинаковых блоков «Sticker | aliStair (Holo, Ranked)» подряд: формально
    разные listing_id, для покупателя — один и тот же товар.

    Оставляем лучший лот (список уже отсортирован по убыванию скидки), а число
    остальных показываем рядом — оно само по себе полезно, потому что говорит о
    глубине предложения.
    """
    best: dict[str, ArbOffer] = {}
    for offer in offers:
        existing = best.get(offer.market_hash_name)
        if existing is None:
            best[offer.market_hash_name] = offer
        else:
            existing.duplicate_count += 1
    return list(best.values())


def find_arbitrage_offers(
    listings,
    min_discount_pct: float,
    *,
    min_price: float | None = None,
    max_price: float | None = None,
    min_steam_volume: int | None = None,
    sticker_max_markup_pct: float | None = None,
) -> list[ArbOffer]:
    """
    listings — объекты csfloat_client.CSFloatListing.

    Отбор идёт по двум независимым основаниям, лот проходит по любому:

    1. ГОЛАЯ ЦЕНА: лот дешевле цены Steam минимум на min_discount_pct.
       Работает и для лотов с наклейками — там наклейки просто идут бонусом.

    2. НАКЛЕЙКИ (если задан sticker_max_markup_pct): та же логика, что у
       стикерного арбитража внутри Steam — сколько сверх голой цены просят за
       набор наклеек относительно его реальной стоимости. 0% значит наклейки
       достались даром. Ловит случаи, когда сам скин не дешевле рынка, но
       наклейки на нём фактически бесплатны.

    min_steam_volume отсекает неликвид: "скидка" на предмете, который на Steam
    продаётся пару раз в месяц, чаще всего бумажная — выйти из него не выйдет.
    """
    offers: list[ArbOffer] = []
    # Счётчики отсева. Без них «просмотрено 200 лотов, подошло 0» не отвечает
    # на единственный важный вопрос — какое условие всё выбросило. Ровно на
    # этом мы и застряли: порог 0.1% пропускает всё, что дешевле Steam хоть на
    # копейку, то есть ноль офферов из двух сотен лотов означал не строгий
    # отбор, а поломку в данных — но отличить это по логам было нельзя.
    dropped = {
        "нет цены Steam": 0,
        "цена Steam неустойчива": 0,
        "цена вне диапазона": 0,
        "мало продаж": 0,
        "объём неизвестен (не отсеян)": 0,
        "скидка ниже порога": 0,
    }
    best_discount: float | None = None

    for l in listings:
        if l.steam_price is None or l.steam_price <= 0:
            dropped["нет цены Steam"] += 1
            continue
        # Сравниваем суточную цену с недельной. Если они разъезжаются, предмет
        # либо резко двинулся в цене, либо продаж так мало, что среднее скачет —
        # в обоих случаях "скидка" отражает разброс данных, а не выгоду.
        #
        # История двух неверных подходов, чтобы к ним не возвращались. Сначала
        # тут стояло "окно 30/90 дней — выбрасываем": не сработало, потому что у
        # спорных предметов продажи шли каждый день и окно last_24h у них было.
        # Потом разброс считался по ВСЕМ четырём окнам: тоже неверно — предмет
        # мог честно подешеветь за три месяца и быть стабильным сейчас, а
        # проверка выбрасывала его как неустойчивый.
        if (
            l.steam_price_spread_pct is not None
            and l.steam_price_spread_pct > MAX_PRICE_SPREAD_PCT
        ):
            dropped["цена Steam неустойчива"] += 1
            continue  # без цены Steam сравнивать не с чем
        if min_price is not None and l.price < min_price:
            dropped["цена вне диапазона"] += 1
            continue
        if max_price is not None and l.price > max_price:
            dropped["цена вне диапазона"] += 1
            continue
        # Неизвестный объём продаж больше НЕ считается нулевым. Он приезжал из
        # того же item.scm, что и цена Steam, и вместе с ним пропал — а прежнее
        # (l.steam_volume or 0) превращало "не знаем" в "ноль продаж" и с
        # заданным min_volume выбрасывало вообще всё, ровно тем же молчаливым
        # способом, что и пропавшая цена. Неизвестное не отсеиваем, но считаем
        # отдельно, чтобы это было видно в логе, а не выглядело как пустой рынок.
        if min_steam_volume is not None and l.steam_volume is None:
            dropped["объём неизвестен (не отсеян)"] += 1
        elif min_steam_volume is not None and l.steam_volume < min_steam_volume:
            dropped["мало продаж"] += 1
            continue

        discount_pct = (l.steam_price - l.price) / l.steam_price * 100
        if best_discount is None or discount_pct > best_discount:
            best_discount = discount_pct

        # Наценка за наклейки — считаем только когда цены наклеек реально известны
        sticker_markup = None
        if l.stickers and l.stickers_value > 0:
            overpay = l.price - l.steam_price
            sticker_markup = overpay / l.stickers_value * 100

        by_price = discount_pct >= min_discount_pct
        by_stickers = (
            sticker_max_markup_pct is not None
            and sticker_markup is not None
            and sticker_markup <= sticker_max_markup_pct
        )
        if not (by_price or by_stickers):
            dropped["скидка ниже порога"] += 1
            continue

        offers.append(
            ArbOffer(
                market_hash_name=l.market_hash_name,
                csfloat_price=l.price,
                steam_price=l.steam_price,
                discount_pct=discount_pct,
                net_after_fee=l.steam_price * STEAM_FEE_MULTIPLIER - l.price,
                listing_id=l.listing_id,
                steam_volume=l.steam_volume,
                float_value=l.float_value,
                wear_name=l.wear_name,
                stickers=list(l.stickers),
                stickers_value=l.stickers_value,
                sticker_markup_pct=sticker_markup,
                stickers_unpriced=len(l.stickers) - l.stickers_priced,
                inspect_link=l.inspect_link,
                watchers=l.watchers,
                steam_price_window=l.steam_price_window,
                steam_price_second_opinion=l.steam_price_windows,
                steam_sales_recent=l.steam_sales_recent,
                steam_price_confirmed=l.steam_price_confirmed,
                steam_price_raw=l.steam_price_raw,
            )
        )

    offers.sort(key=lambda o: o.discount_pct, reverse=True)
    offers = _collapse_duplicates(offers)

    # Логируем всегда, а не только при нуле офферов: разбивка нужна и чтобы
    # понять, что порог наконец стал разумным, и чтобы заметить перекос
    # (например, что почти всё уходит в "нет цены Steam" — это уже не настройки,
    # а изменившийся формат ответа CSFloat).
    log.info(
        "arb-фильтр: %d лот(ов) -> %d оффер(ов). Отсеяно: %s. Лучшая скидка среди "
        "лотов с ценой Steam: %s",
        len(listings), len(offers),
        ", ".join(f"{k} {v}" for k, v in dropped.items() if v) or "ничего",
        f"{best_discount:.1f}%" if best_discount is not None else "—",
    )
    if listings and dropped["нет цены Steam"] == len(listings):
        log.warning(
            "arb-фильтр: цены Steam НЕТ НИ У ОДНОГО из %d лотов — сравнивать не с чем. "
            "Это не настройки отбора: похоже, в ответе CSFloat больше нет item.scm.price "
            "(см. csfloat_client._parse_listing).",
            len(listings),
        )

    return offers

