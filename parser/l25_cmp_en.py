"""
Сверка моделей и текстов инструкции для английского L2.5 (filters/l2_5_filter_en.py).

Платные вызовы Gemini. Ничего не удаляет и не меняет: читает готовые результаты цепочки
(out/l2-<сид>-mixed/result.jsonl.gz), берёт из них выборку ПРИНЯТЫХ ключей и отдаёт её модели
в нескольких вариантах. Итог — только на экран и в отдельный закрытый файл; результаты цепочки не трогает.

Что сверяется (один и тот же набор ключей, пачки по 20 в 4 потока, размышление low):
    A   gemini-3.1-flash-lite, русский исходник инструкции
    B   gemini-3.1-flash-lite, английский перевод
    C   gemini-3.5-flash-lite, русский исходник
    D   gemini-3.5-flash-lite, английский перевод
    B2  повтор B   — сколько вердиктов меняется между двумя одинаковыми прогонами
    D2  повтор D
    Bs  B с ответом по схеме
    Ds  D с ответом по схеме
    Cm, Ch  как C, но уровень размышления medium / high (остальные варианты — low)
    Dm, Dh  как D, но уровень размышления medium / high
    E1  как C, но в инструкции новое условие «про другое, чем SEED» (кандидат, не утверждён)
    E2  как E1 плюс строка «Будь очень внимателен, не спеши, у тебя нет права на ошибку.»
    E3  как E2, но пачки по 10 ключей вместо 20
    F1  редакция E2 на gemini-3.1-flash-lite (low)
    F2  редакция E2 на gemini-3.5-flash-lite с уровнем размышления medium

Выборка по каждому сиду: ключи из списка --want (отпечатки размеченных ключей; сами ключи в репозиторий
не кладутся) плюс --per-seed ключей, выбранных по отпечатку (одни и те же при каждом запуске).

На экран — только числа, отпечатки и строки вердиктов (1 / 0 / e — вердикта нет) в порядке ключей по
алфавиту; ключи не печатаются. Ключ Gemini берётся из окружения (GEMINI_API_KEY) и нигде не печатается.

Запуск на сервере: ops/l25_en_cmp.sh. Проверка без сети: --dry (печатает только состав выборки).
"""
import argparse
import gzip
import hashlib
import importlib.util
import json
import os
import sys
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
# L25_CMP_EN_BUILD = "l25_cmp_en_0.1"   # 8 вариантов, все на уровне размышления low, по очереди
# L25_CMP_EN_BUILD = "l25_cmp_en_0.2"   # + варианты с уровнем размышления medium / high и запуск вариантов одновременно (--parallel)
# L25_CMP_EN_BUILD = "l25_cmp_en_0.3"   # + кандидаты новой редакции инструкции (E1–E3) и пачки по 10 ключей
# L25_CMP_EN_BUILD = "l25_cmp_en_0.4"   # + перемешивание ключей сида перед нарезкой на пачки (G1–G4)
# L25_CMP_EN_BUILD = "l25_cmp_en_0.5"   # + редакция после консилиума: «другой объект или другое действие», «каждый запрос отдельно» (H1–H5)
# L25_CMP_EN_BUILD = "l25_cmp_en_0.6"   # + справка о сиде от сильной модели (K), справка о задаче из решений Andrew (M), GPT-6 Luna (Lu)
# L25_CMP_EN_BUILD = "l25_cmp_en_0.7"   # + справка о сиде, написанная с принципами Andrew (N, Lu7, Lu8)
# L25_CMP_EN_BUILD = "l25_cmp_en_0.8"   # + оценка в процентах вместо 1/0 (S — 3.1, T — 3.5, U — Luna; по три инструкции)
# L25_CMP_EN_BUILD = "l25_cmp_en_0.9"   # + прогон сида целиком: --seeds (какие сиды) и --all (все принятые ключи, без выборки)
# L25_CMP_EN_BUILD = "l25_cmp_en_0.10"  # + число потоков на вариант (threads) и готовые справки (card_fixed) — Luna в 16 потоков
L25_CMP_EN_BUILD = "l25_cmp_en_0.11"    # + проверка устойчивости Luna: другие соседи (U5, U7), повтор (U6), 32 потока

SEEDS = ["rtx 3060 price", "is it worth getting solar panels", "how much does it cost to replace a boiler",
         "can you take ibuprofen", "import car from uk", "what is a heat pump", "epson et 2850 driver download",
         "samsung galaxy s21 screen repair", "car hire no deposit", "best women's running shoes",
         "solicitors london", "mobile tyre fitting near me", "iphone repair"]

M31, M35 = "gemini-3.1-flash-lite", "gemini-3.5-flash-lite"
LUNA = "gpt-6-luna"                                   # OpenAI, Chat Completions, reasoning_effort (как в filters/l3_filter.py)
CARD_MODELS = ["gemini-3.8-flash", "gemini-3.6-flash"]  # сильная модель для справки о сиде; вторая — запасная
PRICES_X = {LUNA: (0.10, 0.50)}                       # $ за 1 млн токенов: вход, выход (размышление — по цене выхода)
OPENAI_URL = "https://api.openai.com/v1/chat/completions"
# RUNS = [  # имя, модель, язык инструкции, ответ по схеме                                   (l25_cmp_en_0.1)
#     ("A", M31, "ru", False), ("B", M31, "en", False), ("C", M35, "ru", False), ("D", M35, "en", False),
#     ("B2", M31, "en", False), ("D2", M35, "en", False), ("Bs", M31, "en", True), ("Ds", M35, "en", True),
# ]
RUNS = [  # имя, модель, язык инструкции, ответ по схеме, уровень размышления
    ("A", M31, "ru", False, "low"), ("B", M31, "en", False, "low"), ("C", M35, "ru", False, "low"), ("D", M35, "en", False, "low"),
    ("B2", M31, "en", False, "low"), ("D2", M35, "en", False, "low"), ("Bs", M31, "en", True, "low"), ("Ds", M35, "en", True, "low"),
    # 0.2 (Andrew 20.12.2026: «на 3.5 поднять уровень мышления до медиум и высокий и оценить результат»)
    ("Cm", M35, "ru", False, "medium"), ("Ch", M35, "ru", False, "high"),
    ("Dm", M35, "en", False, "medium"), ("Dh", M35, "en", False, "high"),
    # 0.3 (Andrew 20.12.2026, 23:09): новое условие без перечня примеров и строка о внимании — его словами
    ("E1", M35, "ru", False, "low"), ("E2", M35, "ru", False, "low"), ("E3", M35, "ru", False, "low"),
    # та же новая редакция (условие + строка о внимании) на более «медленных» настройках: 3.5 на уровне low
    # решает пачками — одну пачку «van for sale» режет целиком, соседнюю целиком оставляет
    ("F1", M31, "ru", False, "low"), ("F2", M35, "ru", False, "medium"),
    # 0.4 (консилиум 20.12.2026: все четыре модели первым пунктом назвали перемешивание): та же редакция, что в E2,
    # но ключи сида перемешаны перед нарезкой на пачки. G1 и G2 — два разных перемешивания (один ключ — разные соседи).
    ("G1", M35, "ru", False, "low"), ("G2", M35, "ru", False, "low"), ("G3", M31, "ru", False, "low"),
    ("G4", M31, "ru", False, "low"),   # 3.1 со вторым перемешиванием: тот же ключ при других соседях
    # 0.5 (Andrew 20.12.2026, 23:40: «да давай посмотрим что получится и добавь один прогон на медиум»):
    # редакция после консилиума, ключи перемешаны; по два перемешивания на модель и один прогон 3.5 на уровне medium
    ("H1", M35, "ru", False, "low"), ("H2", M35, "ru", False, "low"),
    ("H3", M31, "ru", False, "low"), ("H4", M31, "ru", False, "low"),
    ("H5", M35, "ru", False, "medium"),
    # 0.6 (Andrew 21.12.2026, 00:02): справка о сиде от сильной модели; «всё-таки выгрузим твою память»;
    # GPT-6 Luna на low и medium — старая инструкция, текущая, текущая со справкой сильной модели
    ("K1", M35, "ru", False, "low"), ("K2", M35, "ru", False, "low"), ("K3", M31, "ru", False, "low"), ("K4", M31, "ru", False, "low"),
    ("M1", M35, "ru", False, "low"), ("M2", M35, "ru", False, "low"), ("M3", M31, "ru", False, "low"), ("M4", M31, "ru", False, "low"),
    ("Lu1", LUNA, "ru", False, "low"), ("Lu2", LUNA, "ru", False, "medium"),
    ("Lu3", LUNA, "ru", False, "low"), ("Lu4", LUNA, "ru", False, "medium"),
    ("Lu5", LUNA, "ru", False, "low"), ("Lu6", LUNA, "ru", False, "medium"),
    # 0.7 (Andrew 21.12.2026, 00:19: «да давай»): справку пишет сильная модель, зная принципы Andrew
    ("N1", M35, "ru", False, "low"), ("N2", M35, "ru", False, "low"), ("N3", M31, "ru", False, "low"), ("N4", M31, "ru", False, "low"),
    ("Lu7", LUNA, "ru", False, "low"), ("Lu8", LUNA, "ru", False, "medium"),
    # 0.8 (Andrew 21.12.2026, 00:31): модель ставит каждому ключу оценку в процентах, код прибавляет оценку из парсинга,
    # граница калибруется; три инструкции — старая, обновлённая, обновлённая со справкой сильной модели (с его принципами)
    ("S1", M31, "ru", False, "low"), ("S2", M31, "ru", False, "low"), ("S3", M31, "ru", False, "low"),
    ("T1", M35, "ru", False, "low"), ("T2", M35, "ru", False, "low"), ("T3", M35, "ru", False, "low"),
    ("U1", LUNA, "ru", False, "low"), ("U2", LUNA, "ru", False, "low"), ("U3", LUNA, "ru", False, "low"),
    # 0.10 (Andrew 21.12.2026, 20:06: «что насчёт ускорения Луны»): та же схема, что S3, но Luna в 16 потоков
    # и с теми же справками, что были у 3.1 в утреннем прогоне двух сидов (чтобы сравнивать модели, а не справки)
    ("U4", LUNA, "ru", False, "low"),
    # 0.11 (Andrew 21.12.2026, 20:14: «погоняй луну, я думал оставить фильтр на ней одной»)
    ("U5", LUNA, "ru", False, "low"), ("U6", LUNA, "ru", False, "low"), ("U7", LUNA, "ru", False, "low"),
]
# Что у варианта отличается от обычного: редакция инструкции (см. candidates) и размер пачки.
EXTRA = {
    "E1": {"prompt": "cond"},                       # только новое условие
    "E2": {"prompt": "cond+care"},                  # новое условие и строка о внимании
    "E3": {"prompt": "cond+care", "batch": 10},     # то же, пачки по 10 ключей вместо 20
    "F1": {"prompt": "cond+care"},                  # новая редакция на gemini-3.1-flash-lite (low, temperature 0)
    "F2": {"prompt": "cond+care"},                  # новая редакция на gemini-3.5-flash-lite с уровнем размышления medium
    "G1": {"prompt": "cond+care", "shuffle": 1},    # E2 + перемешивание №1
    "G2": {"prompt": "cond+care", "shuffle": 2},    # E2 + перемешивание №2 (другие соседи у каждого ключа)
    "G3": {"prompt": "cond+care", "shuffle": 1},    # F1 (3.1 low, temperature 0) + перемешивание №1
    "G4": {"prompt": "cond+care", "shuffle": 2},    # F1 + перемешивание №2
    "H1": {"prompt": "obj+sep", "shuffle": 1},      # 3.5 low, редакция после консилиума, перемешивание №1
    "H2": {"prompt": "obj+sep", "shuffle": 2},      # то же, перемешивание №2
    "H3": {"prompt": "obj+sep", "shuffle": 1},      # 3.1 low, редакция после консилиума, перемешивание №1
    "H4": {"prompt": "obj+sep", "shuffle": 2},      # то же, перемешивание №2
    "H5": {"prompt": "obj+sep", "shuffle": 1},      # 3.5 medium, редакция после консилиума, перемешивание №1
    "K1": {"prompt": "obj+sep", "shuffle": 1, "card": True},   # 3.5 low, текущая редакция + справка о сиде
    "K2": {"prompt": "obj+sep", "shuffle": 2, "card": True},
    "K3": {"prompt": "obj+sep", "shuffle": 1, "card": True},   # 3.1 low, то же
    "K4": {"prompt": "obj+sep", "shuffle": 2, "card": True},
    "M1": {"prompt": "mem+obj+sep", "shuffle": 1},  # 3.5 low, текущая редакция + справка о задаче из решений Andrew
    "M2": {"prompt": "mem+obj+sep", "shuffle": 2},
    "M3": {"prompt": "mem+obj+sep", "shuffle": 1},  # 3.1 low, то же
    "M4": {"prompt": "mem+obj+sep", "shuffle": 2},
    "Lu1": {"shuffle": 1},                          # Luna low, старая инструкция (русская V3.2)
    "Lu2": {"shuffle": 1},                          # Luna medium, старая инструкция
    "Lu3": {"prompt": "obj+sep", "shuffle": 1},     # Luna low, текущая редакция
    "Lu4": {"prompt": "obj+sep", "shuffle": 1},     # Luna medium, текущая редакция
    "Lu5": {"prompt": "obj+sep", "shuffle": 1, "card": True},  # Luna low, текущая редакция + справка о сиде
    "Lu6": {"prompt": "obj+sep", "shuffle": 1, "card": True},  # Luna medium, то же
    "N1": {"prompt": "obj+sep", "shuffle": 1, "card": 2},      # 3.5 low, текущая редакция + справка второй редакции
    "N2": {"prompt": "obj+sep", "shuffle": 2, "card": 2},
    "N3": {"prompt": "obj+sep", "shuffle": 1, "card": 2},      # 3.1 low, то же
    "N4": {"prompt": "obj+sep", "shuffle": 2, "card": 2},
    "Lu7": {"prompt": "obj+sep", "shuffle": 1, "card": 2},     # Luna low, то же
    "Lu8": {"prompt": "obj+sep", "shuffle": 1, "card": 2},     # Luna medium, то же
    "S1": {"score": True, "shuffle": 1},                                   # 3.1: старая инструкция, оценка 0–100
    "S2": {"score": True, "shuffle": 1, "prompt": "obj+sep"},              # 3.1: обновлённая
    "S3": {"score": True, "shuffle": 1, "prompt": "obj+sep", "card": 2},   # 3.1: обновлённая + справка сильной модели
    "T1": {"score": True, "shuffle": 1},                                   # 3.5: то же три
    "T2": {"score": True, "shuffle": 1, "prompt": "obj+sep"},
    "T3": {"score": True, "shuffle": 1, "prompt": "obj+sep", "card": 2},
    "U1": {"score": True, "shuffle": 1},                                   # Luna low: то же три
    "U2": {"score": True, "shuffle": 1, "prompt": "obj+sep"},
    "U3": {"score": True, "shuffle": 1, "prompt": "obj+sep", "card": 2},
    "U4": {"score": True, "shuffle": 1, "prompt": "obj+sep", "card_fixed": True, "threads": 16},
    "U5": {"score": True, "shuffle": 2, "prompt": "obj+sep", "card_fixed": "m", "threads": 32},    # два сида целиком: другие соседи, 32 потока
    "U6": {"score": True, "shuffle": 1, "prompt": "obj+sep", "card_fixed": "m", "threads": 16},    # два сида целиком: точный повтор U4
    "U7": {"score": True, "shuffle": 2, "prompt": "obj+sep", "card_fixed": "u3", "threads": 16},   # выборка 745: другие соседи, справки как у U3
}

# Кандидаты новой редакции русской инструкции — НА ПРОВЕРКЕ, в фильтр не внесены (в фильтре только утверждённый текст).
COND_OLD = "— называет улицу, район или место, про которое ты знаешь, что его нет в городе или стране поиска."
COND_NEW = ("— называет улицу, район или место, про которое ты знаешь, что его нет в городе или стране поиска;\n"
            "— про другое, чем SEED: слова SEED в нём есть, но человек ищет не это.")
CARE_OLD = "Не выдумывай запросу оправданий.\n"
CARE_NEW = "Не выдумывай запросу оправданий.\nБудь очень внимателен, не спеши, у тебя нет права на ошибку.\n"
# Редакция после консилиума (20.12.2026) — НА ПРОВЕРКЕ: условие Andrew с уточнением «другой объект или другое действие»
# и строка «каждый запрос отдельно» вместо строки о внимании (та пачечный эффект не убрала).
COND_OBJ = ("— называет улицу, район или место, про которое ты знаешь, что его нет в городе или стране поиска;\n"
            "— про другой объект или другое действие, чем SEED: слова SEED в нём есть, но человек ищет не это.")
CARE_SEP = "Не выдумывай запросу оправданий.\nКаждый запрос оценивай отдельно: соседние запросы на вердикт не влияют.\n"

# Справка о сиде (0.6) — НА ПРОВЕРКЕ. Сильная модель один раз на сид пишет три строки; они идут в сообщение
# с ключами сразу после строки SEED. Инструкция при этом не меняется.
CARD_SYSTEM = """Мы чистим список подсказок Google, собранных по исходной фразе SEED. Проверяющей модели нужна короткая справка о SEED, чтобы она отличала запросы про то же самое от запросов про другое.
Напиши ровно три строки, без вступлений и пояснений:
Что ищет человек: <одной фразой — какой объект и какое действие>
То же самое: <какие добавки оставляют запрос тем же — категориями, через запятую>
Другое: <какие запросы со словами SEED на самом деле про другой объект или другое действие — категориями, через запятую>
Пиши категориями, без названий фирм, городов и моделей. Не длиннее 60 слов."""
CARD_TITLE = "Справка о SEED:"
# Вторая редакция запроса для справки (0.7) — НА ПРОВЕРКЕ: сильной модели даны принципы Andrew
# (широкий набор; вопросы и уточнения по теме, версии той же модели, близкое действие — то же самое).
CARD_SYSTEM_V2 = """Мы чистим список подсказок Google, собранных по исходной фразе SEED. Проверяющей модели нужна короткая справка о SEED, чтобы она отличала запросы про то же самое от запросов про другое.

Принципы владельца продукта:
— Нужен как можно более широкий набор реальных запросов по теме SEED. Любые вопросы и уточнения про тот же объект — то же самое: цена, место, время, вид, характеристика, фирма, отзывы, сравнение, проблемы.
— Версии и варианты той же модели — то же самое.
— Близкое действие с тем же объектом (например, ремонт вместо установки) — то же самое.
— Другое — только когда человеку нужен другой объект или действие другого рода (покупка или продажа вместо услуги, финансирование вместо аренды, работа, обучение): слова SEED в запросе есть, но ищет он не это.

Напиши ровно три строки, без вступлений и пояснений:
Что ищет человек: <одной фразой — какой объект и какое действие>
То же самое: <какие добавки оставляют запрос тем же — категориями, через запятую>
Другое: <какие запросы со словами SEED на самом деле про другой объект или действие другого рода — категориями, через запятую>
Пиши категориями, без названий фирм, городов и моделей. Не длиннее 60 слов."""
CARD_SYSTEMS = {1: CARD_SYSTEM, 2: CARD_SYSTEM_V2}
# Готовые справки (0.10): те, что Gemini 3.8 Flash написал в прогоне двух сидов утром 21.12.2026 (вариант S3).
# FIXED_CARDS до 0.11 был одним набором (два сида); теперь наборы по именам: «m» — утренний прогон двух сидов (S3),
# «u3» — справки прогона U3 на выборке 745 ключей (13 сидов).
FIXED_CARDS = {
    "m": {
        "car-hire-no-deposit": "Справка о SEED:\nЧто ищет человек: аренду автомобиля без внесения залога или блокировки депозита на карте.\nТо же самое: локации, способы оплаты (дебетовая карта, наличные), типы и классы авто, компании, цены, отзывы, условия страховки, срок проката.\nДругое: покупка или финансовый лизинг машины без первоначального взноса, аренда недвижимости без депозита, сдача своего авто, вакансии водителя, автокредитование.",
        "mobile-tyre-fitting-near-me": "Справка о SEED:\nЧто ищет человек: Услугу выездного шиномонтажа, ремонта или замены автомобильных шин поблизости.\nТо же самое: Срочность, круглосуточно, цены, отзывы, локации, тип транспорта, ремонт прокола, балансировка, сезонная замена с выездом.\nДругое: Покупка оборудования или автофургонов для шиномонтажа, вакансии, обучение, бизнес и франшизы, стационарный сервис без выезда, покупка шин без монтажа."
    },
    "u3": {
        "rtx-3060-price": "Справка о SEED:\nЧто ищет человек: Стоимость, покупку или характеристики определенной модели видеокарты и её версий.\nТо же самое: Модификации памяти, мобильные варианты, страны, площадки покупки, б/у, динамика цен, характеристики, сравнения, отзывы, неисправности.\nДругое: Компьютеры в сборе, другие комплектующие, скупка подержанных карт, аренда серверов, облачный гейминг.",
        "is-it-worth-getting-solar-panels": "Справка о SEED:\nЧто ищет человек: Оценку целесообразности, окупаемости и выгоды установки солнечных панелей.\nТо же самое: Расчет экономии, стоимость, плюсы и минусы, отзывы, влияние климата и региона, типы крыш, актуальность по годам, проблемы и скрытые расходы.\nДругое: Инвестиции в акции солнечных компаний, работа и обучение монтажников, создание панелей своими руками, портативные зарядки для гаджетов, другие источники энергии.",
        "how-much-does-it-cost-to-replace-a-boile": "Справка о SEED:\nЧто ищет человек: Стоимость, процесс и варианты замены, установки или ремонта отопительного котла.\nТо же самое: Типы и бренды котлов, калькуляторы цен, сопутствующие работы, регионы, субсидии и гранты на замену, сравнения, отзывы.\nДругое: Вакансии и обучение монтажников, бойлеры в кофемашинах или транспорте, промышленные энергетические установки, предметы в видеоиграх.",
        "can-you-take-ibuprofen": "Справка о SEED:\nЧто ищет человек: Информацию о безопасности, правилах и ограничениях при приеме ибупрофена.\nТо же самое: совместимость с другими лекарствами, алкоголем или едой, прием при беременности, заболеваниях и симптомах, дозировка, возраст, побочные эффекты.\nДругое: покупка и заказ препарата, производство и химический состав, применение для животных, инвестиции в фармкомпании.",
        "import-car-from-uk": "Справка о SEED:\nЧто ищет человек: Ввоз и доставку автомобиля из Великобритании в другую страну.\nТо же самое: страны назначения, пошлины и налоги, калькуляторы расходов, доставка и логистика, требования и документы, типы и возраст автомобилей, компании-посредники.\nДругое: ввоз машин в саму Великобританию, импорт автозапчастей или других товаров, вакансии в сфере перевозок, покупка внутри страны без вывоза, видеоигры.",
        "what-is-a-heat-pump": "Справка о SEED:\nЧто ищет человек: Информацию об устройстве, принципах работы, выборе и использовании тепловых насосов.\nТо же самое: Принцип действия, типы и виды, эффективность, сравнение с другими системами, цены, монтаж, обслуживание, отзывы, плюсы и минусы, проблемы.\nДругое: Вакансии и работа в сфере, обучение и сертификация монтажников, акции компаний-производителей, другие типы насосов (топливные, водяные).",
        "epson-et-2850-driver-download": "Справка о SEED:\nЧто ищет человек: скачивание или установку драйверов и софта для конкретной модели принтера.\nТо же самое: операционные системы, разрядность, драйвер сканера, утилиты, прошивки, беспроводная настройка, устранение сбоев при установке, руководство по загрузке.\nДругое: покупка принтера или чернил, запчасти и аппаратный ремонт, обзоры характеристик самого устройства, заправка картриджей.",
        "samsung-galaxy-s21-screen-repair": "Справка о SEED:\nЧто ищет человек: Ремонт или замену экрана смартфона конкретной линейки.\nТо же самое: Цены, сервисные центры, самостоятельный ремонт, инструкции, экраны и наборы для починки, гарантия, сроки, виды дефектов дисплея, модификации модели.\nДругое: Покупка или продажа смартфона, ремонт других компонентов, другие линейки устройств, покупка защитных стекол и чехлов, обучение ремонту.",
        "car-hire-no-deposit": "Справка о SEED:\nЧто ищет человек: Аренду автомобиля без внесения залога или страхового депозита.\nТо же самое: Локации, типы машин, способы оплаты (дебетовая карта, наличные), условия (полная страховка, без кредитки, возраст водителя), цены, отзывы, сроки аренды, компании.\nДругое: Автокредитование, лизинг или покупка авто без первого взноса, аренда жилья или спецтехники, работа водителем или вакансии в прокате.",
        "best-women-s-running-shoes": "Справка о SEED:\nЧто ищет человек: Подбор и покупка женских беговых кроссовок.\nТо же самое: бренды, модели, типы покрытия, анатомические особенности стопы, рейтинги, отзывы, сравнения, цены, амортизация, год выпуска.\nДругое: мужская и детская обувь, обувь для других видов спорта, повседневная обувь, беговая одежда и аксессуары, оптовые закупки, производство, ремонт.",
        "solicitors-london": "Справка о SEED:\nЧто ищет человек: юридические услуги, подбор и консультации солиситоров (юристов) в Лондоне.\nТо же самое: отрасли права, районы, стоимость услуг, бесплатная помощь, рейтинги, отзывы, контакты, решение правовых вопросов.\nДругое: вакансии и трудоустройство, юридическое образование, курсы, стажировки, профессиональные ассоциации и регуляторы, покупка или продажа юрбизнеса.",
        "mobile-tyre-fitting-near-me": "Справка о SEED:\nЧто ищет человек: услугу выездного шиномонтажа (замену или ремонт шин с выездом к клиенту).\nТо же самое: цены, срочность (круглосуточно, экстренно), типы транспорта, ремонт проколов, балансировка, локация (на дом, на дорогу), отзывы.\nДругое: вакансии шиномонтажника, покупка оборудования и спецфургонов, бизнес и франшизы, обучение профессии, стационарные мастерские без выезда.",
        "iphone-repair": "Справка о SEED:\nЧто ищет человек: Ремонт или восстановление смартфона iPhone в сервисе или самостоятельно.\nТо же самое: Модели, виды поломок и запчастей (экран, батарея), цены, адреса мастерских, выезд мастера, инструкции по починке, инструменты, диагностика, отзывы.\nДругое: Покупка или продажа устройств (включая скупку битых), курсы и обучение мастеров, вакансии и работа, ремонт другой техники."
    }
}

# Оценка в процентах вместо 1/0 (0.8) — НА ПРОВЕРКЕ. Инструкция та же, заменены только слова о вердикте.
SCORE_SWAPS = [
    ("Для каждого запроса вынеси вердикт: 1 (валид) или 0 (невалид).",
     "Для каждого запроса поставь оценку от 0 до 100 — насколько ты уверен, что он валиден: 100 — точно валид, 0 — точно невалид."),
    ("Ставь 0 только если запрос:", "Снижай оценку только если запрос:"),
    ("Иначе ставь 1.", "Иначе ставь 100."),
    ("Верни только строку из 1 и 0 через запятую, по числу запросов, без пояснений.",
     "Верни только числа от 0 до 100 через запятую, по числу запросов, без пояснений."),
]
SCORE_TAIL = "\nОтветь {n} числами от 0 до 100 через запятую:"


def score_prompt(text: str) -> str:
    """Та же инструкция, но с оценкой 0–100 вместо вердикта 1/0."""
    for a, b in SCORE_SWAPS:
        assert text.count(a) == 1, a
        text = text.replace(a, b)
    assert text.count("не повод для 0") == 3
    return text.replace("не повод для 0", "не повод снижать оценку").replace("на вердикт не влияют", "на оценку не влияют")


def parse_scores(text: str, n: int):
    """Ответ «85, 100, 0, …» → список чисел 0–100; None — где числа нет."""
    first = text.strip().split("\n", 1)[0]
    out = []
    for part in first.replace(";", ",").split(","):
        digits = "".join(ch for ch in part if ch.isdigit())
        out.append(min(100, int(digits)) if digits else None)
    out += [None] * (n - len(out))
    return out[:n] if len([x for x in out if x is not None]) and len(first.split(",")) == n else [None] * n

# Справка о задаче (0.6) — НА ПРОВЕРКЕ: решения Andrew по английской цепочке, собранные в общие правила.
# Ставится перед инструкцией; сама инструкция не меняется.
MEMORY_CTX = """Справка о задаче (решения владельца продукта):
— Нужен как можно более широкий набор реальных запросов по теме SEED. Вопросы и информационные запросы по теме — валид.
— Гео — весь мир: город, район или страна в запросе — не повод для 0. Если место названо в самом SEED, запрос с другим местом — 0.
— Близкое действие с тем же объектом — валид (ремонт, замена, обслуживание того же объекта; привезти — то же, что импортировать).
— Другой объект или другое действие — 0, даже если слова SEED в запросе есть (финансирование вместо аренды; продажа транспорта или оборудования вместо услуги).
— Если в SEED названа модель, запрос без модели — 0. Если в SEED есть слово о цене, запрос без слова о цене — 0.
— Фирма вместе с объектом или услугой SEED — валид. Адрес сайта в запросе — валид; запрос-ссылка с http или www — 0."""


def candidates(l25) -> dict:
    base = l25.SYSTEM_PROMPT_RU
    assert base.count(COND_OLD) == 1 and base.count(CARE_OLD) == 1
    cond = base.replace(COND_OLD, COND_NEW)
    # return {"cond": cond, "cond+care": cond.replace(CARE_OLD, CARE_NEW)}                       (до 0.5)
    # return {"cond": cond, "cond+care": cond.replace(CARE_OLD, CARE_NEW),
    #         "obj+sep": base.replace(COND_OLD, COND_OBJ).replace(CARE_OLD, CARE_SEP)}                    (до 0.6)
    obj = base.replace(COND_OLD, COND_OBJ).replace(CARE_OLD, CARE_SEP)
    return {"cond": cond, "cond+care": cond.replace(CARE_OLD, CARE_NEW), "obj+sep": obj,
            "mem+obj+sep": MEMORY_CTX + "\n\n" + obj}


def _load(name: str, relpath: str):
    spec = importlib.util.spec_from_file_location(name, os.path.join(ROOT, relpath))
    m = importlib.util.module_from_spec(spec)
    sys.modules[name] = m
    spec.loader.exec_module(m)
    return m


def slug_of(seed: str) -> str:
    return ''.join(ch if (ch.isascii() and (ch.islower() or ch.isdigit())) else '-' for ch in seed)[:40]


def h12(kind: str, seed: str, key: str) -> str:
    return hashlib.sha256(f"{kind}|{seed}|{key}".encode('utf-8')).hexdigest()[:12]


def shuffled_order(keys, seed: str, n: int):
    """Порядок ключей сида для отправки: перемешивание по отпечатку (одно и то же при каждом запуске)."""
    return sorted(range(len(keys)), key=lambda i: h12(f'l25shuf{n}', seed, keys[i]))


def select(valid, seed: str, want: set, per_seed: int):
    """Выборка принятых ключей сида: размеченные (по отпечаткам) + per_seed остальных с наименьшим отпечатком."""
    marked = [k for k in valid if h12('l25', seed, k) in want]
    rest = sorted((k for k in valid if h12('l25', seed, k) not in want), key=lambda k: h12('l25s', seed, k))[:per_seed]
    return sorted(set(marked) | set(rest)), len(marked)


def config_for(l25, model: str, lang: str, schema: bool, key: str, thinking: str = "low", name: str = ""):
    # pin, pout = l25.PRICES[model]                                                              (до 0.6)
    pin, pout = PRICES_X[model] if model in PRICES_X else l25.PRICES[model]
    extra = EXTRA.get(name, {})
    if extra:
        cfg = config_for(l25, model, lang, schema, key, thinking)
        if "prompt" in extra:
            cfg.system_prompt = candidates(l25)[extra["prompt"]]
        cfg.batch_size = extra.get("batch", cfg.batch_size)
        cfg.max_parallel = extra.get("threads", cfg.max_parallel)      # 0.10: число потоков на вариант
        return cfg
    return l25.L2_5ConfigEN(
        api_key=key, model=model, price_in=pin, price_out=pout, use_schema=schema, prompt_lang=lang, thinking_level=thinking,
        system_prompt=l25.SYSTEM_PROMPT_RU if lang == 'ru' else l25.SYSTEM_PROMPT_EN,
        region=l25.REGION_RU if lang == 'ru' else l25.REGION_EN,
        language=l25.LANGUAGE_RU if lang == 'ru' else l25.LANGUAGE_EN,
        max_retries=2, timeout=90)


def call_openai(api_key: str, system_prompt: str, user_prompt: str, timeout: int, effort: str, model: str):
    """Один запрос к OpenAI Chat Completions — та же форма, что в filters/l3_filter.py. Ключ — только в заголовке."""
    import requests
    payload = {"model": model, "stream": False, "max_completion_tokens": 8192, "reasoning_effort": effort,
               "messages": [{"role": "system", "content": system_prompt}, {"role": "user", "content": user_prompt}]}
    try:
        r = requests.post(OPENAI_URL, headers={"Content-Type": "application/json", "Authorization": f"Bearer {api_key}"},
                          json=payload, timeout=timeout)
    except requests.exceptions.RequestException as e:
        raise Exception(f"OpenAI network error: {type(e).__name__}")
    if r.status_code != 200:
        try:
            err = (r.json().get("error") or {})
            msg = str(err.get("message", ""))[:160]
            if "sk-" in msg or "key" in msg.lower():
                msg = "(текст скрыт)"
            info = f"{err.get('type', '')} {err.get('code', '')}: {msg}"
        except Exception:
            info = "no json body"
        raise Exception(f"OpenAI API error {r.status_code} {info}")
    try:
        data = r.json()
        choice = data["choices"][0]
        text = (choice["message"].get("content") or "").strip()
        usage = data.get("usage", {}) or {}
        think = int((usage.get("completion_tokens_details") or {}).get("reasoning_tokens") or 0)
        comp = int(usage.get("completion_tokens") or 0)
    except Exception as e:
        raise Exception(f"OpenAI answer parse error: {type(e).__name__}")
    if not text:
        raise Exception(f"OpenAI empty text (finish_reason={choice.get('finish_reason')})")
    return text, {"prompt_tokens": int(usage.get("prompt_tokens") or 0), "output_tokens": max(comp - think, 0),
                  "thinking_tokens": think, "total_tokens": int(usage.get("total_tokens") or 0)}


def run_keys(l25, keys, seed: str, cfg, note: str = "", provider: str = "gemini", score: bool = False):
    """Прогон ключей сида пачками — как l25._run, но со справкой о сиде в сообщении и/или через OpenAI.

    Справка (note) ставится сразу после строки SEED. Возвращает (вердикты по порядку, числа прогона)."""
    from concurrent.futures import ThreadPoolExecutor
    system = cfg.system_prompt or l25.SYSTEM_PROMPT
    if score:
        system = score_prompt(system)
    batches = [keys[i:i + cfg.batch_size] for i in range(0, len(keys), cfg.batch_size)]
    anchor = f'SEED: "{seed}"'

    def one(idx):
        batch = batches[idx]
        user = l25._build_user_prompt(cfg.region, cfg.language, seed, batch, prompt_lang=cfg.prompt_lang, format_line=not score)
        if score:
            user += SCORE_TAIL.format(n=len(batch))
        if note:
            assert user.count(anchor) == 1
            user = user.replace(anchor, anchor + "\n" + note)
        last = ""
        for attempt in range(cfg.max_retries + 1):
            try:
                t0 = time.time()
                if provider == "openai":
                    text, diag = call_openai(cfg.api_key, system, user, cfg.timeout, cfg.thinking_level, cfg.model)
                else:
                    text, diag = l25._call_gemini(cfg.api_key, system, user, cfg.timeout, cfg.thinking_level, model=cfg.model)
                if score:
                    got = parse_scores(text, len(batch))
                    if all(x is None for x in got):
                        raise Exception("ответ не разобран как числа")
                    return got, time.time() - t0, diag, ""
                return l25._parse_labels(text, len(batch)), time.time() - t0, diag, ""
            except Exception as e:
                last = str(e)[:260]
                if attempt < cfg.max_retries:
                    time.sleep(2 ** attempt)
        return [None] * len(batch), 0.0, {}, last

    t_start = time.time()
    with ThreadPoolExecutor(max_workers=max(1, min(cfg.max_parallel, len(batches)))) as ex:
        res = list(ex.map(one, range(len(batches))))
    wall = time.time() - t_start
    labels, times, errors = [], [], []
    tok = {"prompt_tokens": 0, "output_tokens": 0, "thinking_tokens": 0}
    for lab, dt, diag, err in res:
        labels.extend(lab)
        for k in tok:
            tok[k] += diag.get(k, 0)
        if err:
            errors.append(err)
        else:
            times.append(round(dt, 2))
    cost = tok["prompt_tokens"] / 1e6 * cfg.price_in + (tok["output_tokens"] + tok["thinking_tokens"]) / 1e6 * cfg.price_out
    return labels, {**tok, "cost_usd": round(cost, 6), "wall_time_sec": round(wall, 1), "batch_times": times,
                    "batches": len(batches), "failed_batches": len(errors), "errors": sorted(set(errors))[:3]}


def make_cards(l25, seeds, key: str, system: str = CARD_SYSTEM):
    """Справка о сиде от сильной модели — один вызов на сид. Возвращает ({сид: справка}, модель, расход токенов)."""
    cards, used, tok = {}, None, {"prompt_tokens": 0, "output_tokens": 0, "thinking_tokens": 0, "sec": []}
    for seed in seeds:
        user = f'Регион поиска: {l25.REGION_RU}\nЯзык поиска: {l25.LANGUAGE_RU}\nSEED: "{seed}"'
        for model in ([used] if used else CARD_MODELS):
            try:
                t0 = time.time()
                # text, diag = l25._call_gemini(key, CARD_SYSTEM, user, 90, "medium", model=model)        (до 0.7)
                text, diag = l25._call_gemini(key, system, user, 90, "medium", model=model)
                tok["sec"].append(round(time.time() - t0, 1))
            except Exception as e:
                print(f"справка о сиде: {model} — отказ ({str(e)[:120]})")
                continue
            used = model
            for k in ("prompt_tokens", "output_tokens", "thinking_tokens"):
                tok[k] += diag.get(k, 0)
            lines = [ln.strip() for ln in text.splitlines() if ln.strip()][:3]
            cards[seed] = CARD_TITLE + "\n" + "\n".join(lines)
            break
    return cards, used, tok


def pct(xs, p):
    if not xs:
        return 0.0
    xs = sorted(xs)
    return xs[min(len(xs) - 1, int(round(p * (len(xs) - 1))))]


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description='Сверка моделей для английского L2.5')
    ap.add_argument('--out-base', required=True, help='папка с результатами цепочки (в ней l2-<сид>-mixed)')
    ap.add_argument('--want', default=None, help='файл с отпечатками размеченных ключей')
    ap.add_argument('--per-seed', type=int, default=25)
    ap.add_argument('--save', default=None, help='куда сохранить закрытый файл с ключами и вердиктами')
    ap.add_argument('--only', default='', help='имена вариантов через запятую (по умолчанию все)')
    ap.add_argument('--dry', action='store_true', help='без сети: только состав выборки')
    ap.add_argument('--parallel', action='store_true', help='гнать выбранные варианты одновременно (каждый — в свои 4 потока)')
    ap.add_argument('--workers', type=int, default=0, help='сколько вариантов идут одновременно при --parallel (0 — все сразу)')
    ap.add_argument('--seeds', default='', help='только эти сиды — короткие имена через «|» (по умолчанию все)')
    ap.add_argument('--all', action='store_true', help='все принятые ключи сида, без выборки')
    a = ap.parse_args(argv)

    l25 = _load('l2_5_filter_en', os.path.join('filters', 'l2_5_filter_en.py'))
    want = set(json.load(open(os.path.join(ROOT, a.want) if not os.path.isabs(a.want) else a.want))['hashes']) if a.want else set()
    print(f"сверка {L25_CMP_EN_BUILD}, фильтр {l25.L25_EN_BUILD}; отпечатков размеченных ключей: {len(want)}")

    sample = {}
    by_slug = {slug_of(x): x for x in SEEDS}             # сиды в --seeds задаются короткими именами (без пробелов)
    only_seeds = [by_slug.get(x.strip(), x.strip()) for x in a.seeds.split('|') if x.strip()]
    assert all(x in SEEDS for x in only_seeds), 'неизвестный сид в --seeds'
    for seed in SEEDS:
        if only_seeds and seed not in only_seeds:
            continue
        slug = slug_of(seed)
        path = os.path.join(a.out_base, f"l2-{slug}-mixed", 'result.jsonl.gz')
        if not os.path.exists(path):
            print(f"#K {slug} нет файла результатов — сид пропущен")
            continue
        valid = []
        with gzip.open(path, 'rt', encoding='utf-8') as f:
            for line in f:
                r = json.loads(line)
                if r.get('label') == 'VALID':
                    valid.append(r['keyword'])
        # sel, n_marked = select(valid, seed, want, a.per_seed)                                   (до 0.9)
        sel, n_marked = (sorted(set(valid)), 0) if a.all else select(valid, seed, want, a.per_seed)
        sample[seed] = sel
        salt = hashlib.sha256("\n".join(sel).encode('utf-8')).hexdigest()[:16]
        print(f"#K {slug} принятых {len(valid)} | в выборке {len(sel)} (размеченных {n_marked}) | {salt}")
    total = sum(len(v) for v in sample.values())
    batches = sum((len(v) + 19) // 20 for v in sample.values())
    print(f"выборка: {total} ключей, {batches} пачек на вариант")
    if a.dry:
        return 0

    key = os.environ.get('GEMINI_API_KEY', '').strip()
    if not key:
        print("ключ Gemini: в окружении нет — останов")
        return 2
    print("ключ Gemini: есть")

    runs = [r for r in RUNS if not a.only or r[0] in a.only.split(',')]
    okey = os.environ.get('OPENAI_API_KEY', '').strip()
    if any(r[1] == LUNA for r in runs):
        print(f"ключ OpenAI: {'есть' if okey else 'в окружении нет — варианты Luna будут пропущены'}")
    key_of = lambda model: okey if model == LUNA else key
    prov_of = lambda model: "openai" if model == LUNA else "gemini"
    # проба: по одному короткому запросу на каждый вид запроса — чтобы не тратить весь прогон на отказ
    probe_seed = SEEDS[0]
    probe_keys = sample.get(probe_seed, [])[:3] or ["rtx 3060 price"]
    ok_shapes = {}
    for model, schema, thinking in sorted({(r[1], r[3], r[4]) for r in runs}):
        # cfg = config_for(l25, model, 'en', schema, key, thinking)                              (до 0.6)
        cfg = config_for(l25, model, 'en', schema, key_of(model), thinking)
        cfg.max_retries = 0
        if model == LUNA:
            cfg.max_retries = 3                             # у OpenAI бывает 503 «перегружен» — проба повторяет
            labels, st = (run_keys(l25, probe_keys, probe_seed, cfg, provider="openai") if okey
                          else ([None], {'failed_batches': 1, 'batch_times': [], 'errors': ['нет ключа OpenAI']}))
        else:
            labels, st = l25._run(probe_keys, probe_seed, cfg)
        good = st['failed_batches'] == 0 and all(x is not None for x in labels)
        if not good and schema and getattr(l25, 'SCHEMA_BOUNDS', None):
            l25.SCHEMA_BOUNDS = False                      # схема без границ длины массива
            labels, st = l25._run(probe_keys, probe_seed, cfg)
            good = st['failed_batches'] == 0 and all(x is not None for x in labels)
            print(f"проба {model} схема: повтор без границ длины — {'ок' if good else 'отказ'}")
        ok_shapes[(model, schema, thinking)] = good
        print(f"проба {model}{' схема' if schema else ''} {thinking}: {'ок' if good else 'отказ'} | {st['batch_times']} с | ошибки: {st['errors']}")

    # cards = {}                                                                                  (до 0.7: одна редакция)
    # if any(EXTRA.get(r[0], {}).get("card") for r in runs):
    #     cards, card_model, ctok = make_cards(l25, list(sample), key)
    cards = {}                                             # редакция справки → {сид: справка}
    for ver in sorted({int(EXTRA.get(r[0], {}).get("card") or 0) for r in runs} - {0}):
        cards[ver], card_model, ctok = make_cards(l25, list(sample), key, CARD_SYSTEMS[ver])
        print(f"справка о сиде, редакция {ver}: модель {card_model}, готово {len(cards[ver])} из {len(sample)}, токены и секунды {ctok}")
        for seed in sample:
            print(f"#C{ver} {slug_of(seed)} {cards[ver].get(seed, '(нет)').replace(chr(10), ' ¦ ')}")
    saved = {'build': L25_CMP_EN_BUILD, 'filter': l25.L25_EN_BUILD, 'sample': sample, 'runs': {}, 'cards': cards}

    def do_run(run):
        """Один вариант на всей выборке. Возвращает (строки для экрана, запись для закрытого файла)."""
        name, model, lang, schema, thinking = run
        lines = []
        if not ok_shapes.get((model, schema, thinking)):
            return [f"#S {name} пропущен: проба не прошла"], None
        tot = {'prompt_tokens': 0, 'output_tokens': 0, 'thinking_tokens': 0, 'cost_usd': 0.0, 'wall_time_sec': 0.0,
               'batches': 0, 'failed_batches': 0}
        times, errors, per_seed = [], set(), {}
        t0 = time.time()
        for seed, keys in sample.items():
            # labels, st = l25._run(keys, seed, config_for(l25, model, lang, schema, key, thinking, name))   (до 0.4)
            shuf = EXTRA.get(name, {}).get("shuffle")
            # note = cards.get(seed, "") if EXTRA.get(name, {}).get("card") else ""                (до 0.7)
            note = cards.get(int(EXTRA.get(name, {}).get("card") or 0), {}).get(seed, "")
            if EXTRA.get(name, {}).get("card_fixed"):        # 0.10: готовая справка вместо вызова сильной модели
                # note = FIXED_CARDS.get(slug_of(seed), "")                                       (до 0.11)
                cf = EXTRA[name]["card_fixed"]
                note = FIXED_CARDS["m" if cf is True else cf].get(slug_of(seed), "")
            cfg = config_for(l25, model, lang, schema, key_of(model), thinking, name)
            order = shuffled_order(keys, seed, shuf) if shuf else list(range(len(keys)))
            send = [keys[i] for i in order]
            is_score = bool(EXTRA.get(name, {}).get("score"))
            if note or model == LUNA or is_score:            # 0.6: справка о сиде и/или OpenAI; 0.8: оценка 0–100
                got, st = run_keys(l25, send, seed, cfg, note=note, provider=prov_of(model), score=is_score)
            else:
                got, st = l25._run(send, seed, cfg)
            labels = [None] * len(keys)
            for j, i in enumerate(order):
                labels[i] = got[j]                           # вердикт возвращается на место ключа в алфавитном порядке
            # до 0.6:
            # if shuf:
            #     order = shuffled_order(keys, seed, shuf)
            #     got, st = l25._run([keys[i] for i in order], seed, config_for(l25, model, lang, schema, key, thinking, name))
            #     labels = [None] * len(keys)
            #     for j, i in enumerate(order):
            #         labels[i] = got[j]
            # else:
            #     labels, st = l25._run(keys, seed, config_for(l25, model, lang, schema, key, thinking, name))
            slug = slug_of(seed)
            if is_score:                                     # оценки: числа через запятую, по 60 в строке
                per_seed[seed] = ['e' if x is None else x for x in labels]
                for i in range(0, len(labels), 60):
                    lines.append(f"#P {name} {slug} {','.join(str(x) for x in per_seed[seed][i:i + 60])}")
            else:
                line = ''.join('e' if x is None else str(x) for x in labels)
                per_seed[seed] = line
                for i in range(0, len(line), 240):
                    lines.append(f"#R {name} {slug} {line[i:i + 240]}")
            for k in tot:
                tot[k] += st[k]
            times += st['batch_times']
            errors |= set(st['errors'])
        n = sum(len(v) for v in per_seed.values())
        if EXTRA.get(name, {}).get("score"):                 # для оценок: «срезано» = оценка ниже 50
            zeros = sum(1 for v in per_seed.values() for x in v if x != 'e' and x < 50)
            none = sum(1 for v in per_seed.values() for x in v if x == 'e')
        else:
            zeros = sum(v.count('0') for v in per_seed.values())
            none = sum(v.count('e') for v in per_seed.values())
        out = {'model': model, 'text': lang, 'schema': schema, 'thinking': thinking, 'extra': EXTRA.get(name, {}),
               'keys': n, 'cut': zeros, 'no_verdict': none,
               'prompt_tokens': tot['prompt_tokens'], 'output_tokens': tot['output_tokens'],
               'thinking_tokens': tot['thinking_tokens'], 'cost_usd': round(tot['cost_usd'], 5),
               'cost_per_1000_keys_usd': round(tot['cost_usd'] / n * 1000, 5) if n else 0,
               'wall_sec': round(tot['wall_time_sec'], 1), 'keys_per_sec': round(n / tot['wall_time_sec'], 1) if tot['wall_time_sec'] else 0,
               'batch_sec_median': round(pct(times, 0.5), 2), 'batch_sec_p90': round(pct(times, 0.9), 2),
               'batches': tot['batches'], 'failed_batches': tot['failed_batches'], 'errors': sorted(errors)[:3],
               'elapsed_sec': round(time.time() - t0, 1)}
        lines.append(f"#S {name} {json.dumps(out, ensure_ascii=False)}")
        return lines, {'stats': out, 'labels': per_seed}

    if a.parallel and len(runs) > 1:
        from concurrent.futures import ThreadPoolExecutor
        print(f"варианты идут одновременно: {', '.join(r[0] for r in runs)}")
        with ThreadPoolExecutor(max_workers=(a.workers or len(runs))) as ex:
            done = list(ex.map(do_run, runs))
    else:
        done = [do_run(r) for r in runs]
    for run, (lines, entry) in zip(runs, done):
        print("\n".join(lines))
        if entry:
            saved['runs'][run[0]] = entry

    if a.save:
        os.makedirs(a.save, exist_ok=True)
        p = os.path.join(a.save, time.strftime('l25cmp-%Y%m%d-%H%M%S.json.gz'))
        with gzip.open(p, 'wt', encoding='utf-8') as f:
            json.dump(saved, f, ensure_ascii=False)
        print(f"закрытый файл с ключами и вердиктами: {p}")
    return 0


if __name__ == '__main__':
    sys.exit(main())
