"""
Infix Parser EN v0.1 — английский инфикс-парсер (подсказки Google со словами ВНУТРИ сида, между его словами).

Копия prefix_parser_en.py сборки prefix_parser_en_0.1 (исходный файл не изменён). Карта —
infix_generator_en.py (infix_en_0.6). Отличия от префиксного парсера помечены [INFIX]; заменённый код
закомментирован, не удалён. Отправка запросов взята БЕЗ ИЗМЕНЕНИЯ ЛОГИКИ:
  • агенты по очереди, каждый на всех адресах пула; два одновременных запроса на адрес;
  • новое соединение на адрес каждые 250 запросов; ответ 403 — сразу новое соединение и повтор
    с другого адреса; пять сбоев подряд — адрес выводится из прогона;
  • своя пауза у отдельных адресов (ip_pause), остановка прогона по доле сбоев (abort_fail_share);
  • проверки пула и сида (probe_pool, probe_seed), снимок идущего прогона (progress), only_requests;
  • разбор ответов всех клиентов с метаданными Google, тренды дня отдельно от подсказок.

[INFIX] Что изменено (решения Andrew 07.12.2026, документ-задача «английский инфикс, шаг 4: парсер»):
  1. Генератор — InfixGeneratorEN. Типы запросов: IPROBE, IZ, IA, IB, IC, ID, IS, IE, IBG, ICONN, IPAIR,
     ISD, ISDL, IDD, ITRG, ITRG_IN, ITRG_V2, ITRG_DN, IM_E, IM_A, IM_num, IX_PQ, IX_YEAR, ITG, IBGC,
     IBRK_G, IBRK_B, IBRK_SFX, IBRK_PFX.
  2. Проба перед картой. Запросы probe_queries (три на каждое место между словами: пустая вставка,
     буквы a и s) отправляют все агенты прогона, каждый своим этапом probe_<агент>, тем же кодом этапа,
     что и карта. Место живое, если хотя бы один агент вернул хотя бы одну вставку — подсказку, где оба
     соседних слова сида целы, стоят в том же порядке и между ними есть слово не из сида
     (_insertion_between). Место, по которому ни один пробный запрос не получил ответа (все сбои),
     считается живым с причиной no_answer: закрывать место можно, только когда Google ответил и вставок нет.
     Номера живых мест уходят в generate(live_gaps=…), human_session_queries и mobile_block_queries.
     Ответы пробы лежат в общем трейсе (тип IPROBE), итог по местам — в analysis["probe"] и
     health["sequential"]["probe"]. Проба не идёт по двум адресам блоков: к началу блоков по ним ничего не шло.
  3. Порядок этапов: проба → карта по живым местам → блоки «человеческая сессия» и мобильный →
     chrome → firefox → safari → chrome-omni → gws-wiz → chrome-phone. В префиксе блоки шли первыми;
     здесь им нужны живые места, поэтому они идут после пробы.
  4. Метка курсора берётся из поля cp_tag запроса (_q_cp_tag): её ставит генератор относительно места
     вставки. Префиксная _cp_tag искала сид в строке целиком — в инфиксе сид разорван вставкой.
  5. Поля места вставки gap_index, gap_left, gap_right, gap_tags — в каждой записи трейса;
     gap_index — ещё и в sources каждого ключа. У блока поломок на краях сида gap_index = 0.
  6. Ключи структур (_structure_keys) — по типам инфиксной карты. Номер места в ключ структуры не входит:
     он лежит в лейбле (g{N}|…) и в поле gap_index.
  7. Идентификатор запроса для общей карты — (парсер, агент, тип, структура, метка курсора, лейбл);
     лейбл и метка курсора от длины сида не зависят (only_requests сравнивает по ним же).
  8. parse(include_trigrams, include_bigram_conn): триграммы (ITG) и «биграмма + связка» (IBGC) —
     по умолчанию выключены; включает их эндпоинт только для пробного сида iphone repair.
  9. Блок «человеческая сессия»: запросы строит генератор (human_session_queries), у запроса четвёртое
     поле — доп. параметры (gs_mss у второго запроса пары «напечатал с пробелом → убрал»). Между
     запросами pair1_… и pair2_… шумовой запрос не ставится. Контрольный проход с того же адреса —
     как в префиксе, с теми же параметрами.
 10. Мобильный блок: запросы из mobile_block_queries, те же шесть вариантов. Нет живых мест — блок
     не отправляет ничего (status = skipped:no_live_gaps).
 11. Сравнение проходов в блоках (_compare_runs) — по (строка, cp, метка): в инфиксе одна и та же строка
     идёт с разными положениями курсора, сравнение по одной строке склеило бы такие запросы.
 12. Сид без мест вставки (одно слово) — InfixSeedError с понятным сообщением, запросы не отправляются.
 13. Кодирование строки запроса не менялось: httpx отправляет «+» как %2B, пробел как «+», невидимый
     пробел U+200B, кириллицу, диакритику, апостроф и неразрывный пробел — в UTF-8 через %XX
     (проверяется тестом на поддельной сети).
Имена полей трейса и ключей (suffix_type, suffix_label, suffix_val …) оставлены как в суффиксе и префиксе:
один анализ должен читать сырьё трёх парсеров. Найденные ключи не перепарсиваются, pq — только сид,
слова сида не переставляются, мусор не убирается.

──────────────────────────────────────────────────────────────────────
ИСХОДНЫЙ ЗАГОЛОВОК prefix_parser_en.py (история отличий префикса от суффикса и механики отправки):

Prefix Parser EN v0.1 — английский префикс-парсер (подсказки Google со словами ПЕРЕД сидом).

Копия suffix_parser_en.py сборки suffix_parser_en_0.12 (исходный файл не изменён). Карта —
prefix_generator_en.py. Отличия от суффиксного парсера помечены [PREFIX]; заменённый код закомментирован,
не удалён. Отправка запросов взята БЕЗ ИЗМЕНЕНИЯ ЛОГИКИ:
  • агенты по очереди, каждый на всех адресах пула; два одновременных запроса на адрес;
  • новое соединение на адрес каждые 250 запросов; ответ 403 — сразу новое соединение и повтор
    с другого адреса; пять сбоев подряд — адрес выводится из прогона;
  • своя пауза у отдельных адресов (ip_pause), остановка прогона по доле сбоев (abort_fail_share);
  • проверки пула и сида (probe_pool, probe_seed), снимок идущего прогона (progress), only_requests;
  • разбор ответов всех клиентов с метаданными Google, тренды дня отдельно от подсказок.

[PREFIX] Что изменено (решения Andrew 06.12.2026):
  1. Генератор — PrefixGeneratorEN. Типы запросов: PA, PA_tail, PB, PC, PD, PE, PSD, PSDL, PTRG,
     PM_E, PM_A, PM_num, PX_PQ, PX_YEAR, PZ, PCONN, PQL, PGAP, PDD, PBG.
  2. Агенты: chrome, firefox, safari, chrome-omni, gws-wiz, chrome-phone — каждый по всей карте.
     opera убран из EXTRA_AGENTS (12 ключей за пять сидов на суффиксе).
  3. Простой перебор «сид + буква/цифра» не отправляется: это запросы суффикса. Его префиксное зеркало
     ("L│ S", "D│ S") лежит в самой карте (PE:cp1, PSD:plain).
  4. Отдельного этапа биграмм нет: все биграммы "LL│ S" лежат в карте (PBG) и идут у каждого агента.
  5. Позиция курсора (_cp_tag): слева от сида — start+N (от начала строки), у сида — seed_start /
     seed_end, справа — end-N. В суффиксном виде (end-N для всего, что не внутри сида) метка
     зависела бы от длины сида, потому что в префиксе курсор стоит левее сида.
  6. Ключи структур (_structure_keys) — по типам префиксной карты.
  7. Блок «человеческая сессия»: запросы префикса с курсором (состав утверждён Andrew, до 56 запросов:
     26 "L│ S", "│S", 10 "D│ S", 13 "*│ OP S", 6 "OP␣│␣S"); список строит генератор
     (human_session_queries). Соединение, cookie, паузы, шумовые запросы и контрольный проход с того же
     адреса — как в суффиксе.
  8. Мобильный блок: те же шесть вариантов, запросы — "L│ S" (26) и "│S"; курсор после буквы / в начале.
  9. Раскладка по ролям прокси (SEQUENTIAL_AGENTS = False) для префикса не перенесена: код оставлен,
     ветка останавливается с ошибкой.
Имена полей трейса и ключей (suffix_type, suffix_label, suffix_val …) оставлены как в суффиксе:
один анализ должен читать сырьё трёх парсеров. Найденные ключи не перепарсиваются, pq — только сид.

──────────────────────────────────────────────────────────────────────
ИСХОДНЫЙ ЗАГОЛОВОК suffix_parser_en.py (история механики отправки):

Suffix Parser EN v0.7 — английский суффикс-парсер, ИССЛЕДОВАТЕЛЬСКИЙ режим «пропускать всё».

Копия suffix_parser.py (оригинал не изменён). Карта — suffix_generator_en.py.
Отличия от оригинала помечены [EN-ALL]; отключённый код закомментирован, не удалён.

  1. Генератор — SuffixGeneratorEN, pymorphy3 не используется (morph = None).
  2. Все skip-списки пустые: CHROME_BCD_SKIP, FF_BCD_SKIP_VARIANTS, CHROME_E_SKIP,
     CHROME_E_LETTER_SKIP. Chrome и Firefox получают все структуры карты.
  3. Firefox Type E: вместо allowlist из 12 пар (буква, структура) — все буквы и все
     структуры, по обоим Firefox IP. Per-letter skip и Novelty Threshold отключены.
  4. Простой перебор «сид + буква»: алфавит a–z, все 26 букв для обоих агентов
     (+ цифры 0-9 для Chrome, как в оригинале).
  5. Фильтр мусора результатов (_is_garbage_keyword) отключён — в ключи попадает всё,
     что вернул Google.
  6. По умолчанию country="us", language="en", include_letters=True.
  7. summary_by_type строится по всем типам, которые есть в трейсе.
  8. Мёртвый блок Phase 2 (candidate expansion) закомментирован: он вызывал self.morph.

v0.2 — трейсинг и статистика:
  9. Гео эксперимента по умолчанию: country="ie", language="en", city="Dublin".
     uule для Дублина собирается здесь в стандартном формате (w+CAIQICI…) из canonical name
     Google Ads «Dublin,County Dublin,Ireland» — Ирландии в utils/geo_uule.json нет.
 10. Каждая запись трейса несёт: agent (chrome/firefox), client_id (какой IP), http_status,
     точный status, structure (ключ структуры без буквы) и cp_tag (позиция курсора,
     не зависящая от длины сида).
     status: ok | empty | rate_limit (HTTP 429) | http_<код> | parse_error | error:<тип>.
     Раньше 429 и любые сбои выглядели как «empty».
 11. В sources каждого ключа: agent, variant, cp, structure.
     У каждого ключа: agents, n_structures, exclusive_structure.
 12. Итоговая статистика: summary_by_family (тип + структура + агент, крупно),
     summary_by_structure (подробно), summary_by_agent, health (статусы всего и по IP).
     exclusive — ключи, которые дала только эта строка.
 13. Простой перебор «сид + буква/цифра» не отправляется, если точно такой же запрос
     (агент, строка, cp) уже есть в карте — иначе две строки статистики делят одни и те же
     ключи и обе показывают exclusive = 0.

v0.3 — блок MORPH карты (варианты со сломанным словом сида):
 14. Типы M_E / M_A / M_num / M_SEP. M_E идёт буквенными треками вместе с E,
     остальные — общим потоком, как A/B/C/D.
 15. Запрос может нести свой client= (client_yt → youtube) и доп. параметры (ds_it → ds=it).
     В трейсе agent = фактический client запроса.
 16. Буквенные треки учитывают agents запроса (раньше Chrome и Firefox отправляли всё подряд).
 17. parse(): include_triggers, include_morph, include_base — чтобы прогонять базовую карту
     и морф-блок отдельными проходами.
 18. Статистика: у морф-запросов family = вид поломки (brute, sep, typo …),
     structure = "{вариант сида}:{структура}" (brute_s_w2:plain, sep_ing_w2:prep_in).

v0.4 — по итогам ресерча и консилиума 05.12.2026 (найденные ключи не перепарсиваются, pq только от сида):
 19. Метаданные Google. Ответ разбирается вместе с типом, подтипами и релевантностью каждой
     подсказки (_parse_suggest_meta). В записи трейса: meta = [[тип, [подтипы], релевантность], …]
     в порядке results. У каждого ключа: google_types, google_subtypes. Запросов не добавляет.
     Заодно разбирается формат семейства gws-wiz (список подсказок в data[0]) — старый разбор
     его не понимал.
 20. Тренды дня (подтип 143) отделяются от подсказок: пишутся в trends записи трейса и в
     health.trends_seen, в results и в ключи не попадают.
 21. Блок ЭКСПЕРИМЕНТ карты (типы X_PQ, X_ZP, X_YEAR, X_JOIN) идёт общим потоком, как A/B/C/D.
     X_ZP — client=gws-wiz-serp, отправляется с Chrome IP.
 22. Биграммы (тип X_BG, "seed xy"): вторая буква только там, где "seed x" у firefox вернул
     полный лимит клиента (10 подсказок либо больше, если в прогоне встретилось больше).
     Идут после буквенных структур, по Firefox IP. Сколько букв прошло — health.bigram.
 23. Морф-карта: ds_sh (ds=sh) рядом с ds_it.
 24. Заголовки: один User-Agent на IP на весь прогон (раньше случайный на каждый запрос),
     Accept-Language и Referer. X-Client-Data отправляется, только если задан в окружении
     GOOGLE_X_CLIENT_DATA (нужно настоящее значение из Chrome).
 25. Статистика: new_per_request (ключей, которых не дала ни одна другая структура, на запрос)
     и keywords_per_request в summary_by_family / summary_by_structure / summary_by_agent.
 26. Блок «человеческая сессия» (include_human) и блок «мобильный» (include_mobile): каждый на
     отдельном IP (роль прокси infix_research), последовательно, со своим трейсом в
     result.experiments. В общий трейс, ключи и статистику структур не входят. Сравнение —
     с контрольным проходом с того же IP, плюс new_vs_map: чего не дала вся карта.

v0.5 — дополнительные агенты на ПОЛНОЙ карте (решение Andrew 05.12.2026: неполные тесты на русской
версии теряли ключи, которые приходили только из safari):
 27. Агенты safari, opera, chrome-omni, gws-wiz (EXTRA_AGENTS). Каждый отправляет всю карту прохода:
     все запросы, которые отправляет хотя бы один из chrome / firefox, включая MORPH, TRG, SD/SDL,
     ds_it / ds_sh, X_PQ, X_YEAR, X_JOIN. Одинаковые запросы (строка, cp, параметры) — один раз:
     SD/SDL в карте лежат отдельной копией на chrome и на firefox.
     Не дублируются: запросы со своим client (client_yt → youtube, X_ZP → gws-wiz-serp) и биграммы
     (по договорённости — один агент, firefox).
 28. В трейсе agent = safari / opera / chrome-omni / gws-wiz; тип и структура те же, что у chrome и
     firefox, поэтому summary_by_agent, exclusive и new_per_request считаются сами.
 29. IP: по EXTRA_AGENT_IPS (3) на агента — 8 из роли infix_research и 4 из prefix_research.
     Вместе с блоками v0.4 суффиксный EN-прогон занимает весь батч из 25 IP: инфикс- и
     префикс-парсер одновременно с ним запускать нельзя.
 30. User-Agent по агенту: safari — Safari, opera — Opera, chrome-omni и gws-wiz — Chrome.
     chrome-omni идёт с gs_ri=chrome-ext-ansg (так его отправляет Chrome на компьютере),
     gws-wiz — с xssi=t.
 31. parse(): include_extra_agents, extra_agents.
 v0.8 (05.12.2026, решение Andrew после первого прогона):
 32. Агент chrome-phone в EXTRA_AGENTS: профиль телефона (client=chrome + MOBILE_PHONE_PARAMS +
     User-Agent Android) идёт по всей карте прохода, как safari и остальные. Блок «человеческая
     сессия» и мобильный блок не тронуты.
 v0.9 (05.12.2026, ночное задание Andrew: сбоев не более 3 %):
 33. Пауза перед запросом 0,35–0,40 с вместо 0,15 (STAGE_PAUSE_SEC — диапазон); parse(stage_pause=…).
     Причина: во втором прогоне Google отвечал 403 адресу после 2,8–4,2 тыс. его запросов.
 34. parse(abort_fail_share=…): прогон останавливается, когда итоговых сбоев (всё, кроме ok и empty)
     больше этой доли от плана; неотправленные запросы пишутся со статусом error:aborted.
 35. probe_pool(): по одному запросу gws-wiz и chrome-phone с каждого адреса пула — отошёл ли пул
     после блокировки. probe_seed(): даёт ли сид подсказки вообще.
 36. parse(exclude_ips=[метки]): адреса, которые проверка пула показала заблокированными, в прогон
     не берутся (записываются в dead_ips с этапом "excluded").
 v0.10 (06.12.2026, шаг 7 ночного задания: прогон урезанной карты):
 37. parse(only_requests=[…]): отправляются только запросы из набора. Запрос задаётся так же, как в
     анализе связок: (агент, тип, структура, позиция курсора, лейбл). Биграммы в этом режиме берутся
     прямо из набора, а не из ответов простого перебора.
 v0.11 (06.12.2026, решение Andrew по итогам ночи):
 38. Смена соединения: на каждом адресе новое соединение (новый клиент httpx) каждые
     STAGE_ROTATE_EVERY запросов. Причина: Google отвечает 403 примерно после 500 запросов через
     одно соединение (в каждом этапе первый 403 приходил на 465–590-м запросе адреса).
 39. Ответ 403 больше не итог: адрес сразу получает новое соединение, запрос уходит заново
     (как 429 и ошибка сети, до STAGE_MAX_RETRIES раз). Пять 403 подряд — адрес выводится.
 v0.12 (06.12.2026, решение Andrew «ДА» на темп по адресам):
 40. parse(ip_pause={метка адреса: (от, до)}): у перечисленных адресов своя пауза перед запросом,
     у остальных — общая (stage_pause). Причина: на паузе 0,35 Google блокирует целиком одни и те же
     23 адреса из 50 (ночной и дневной прогон, совпадение полное), остальные 25 темп выдерживают.

v0.6 — агенты по очереди на всех IP пула (решение Andrew 05.12.2026):
 32. SEQUENTIAL_AGENTS = True: сначала блоки «человеческая сессия» и «мобильный» на двух адресах,
     по которым ещё ничего не шло; затем агенты один за другим — chrome, firefox (+ биграммы),
     safari, opera, chrome-omni, gws-wiz. Каждый агент идёт на ВСЕХ адресах пула
     (ProxyPool.get_all_proxies(), оба батча). У каждого агента новые соединения (чистые cookie).
 33. STAGE_PER_IP_CONCURRENCY = 2 одновременных запроса на IP (в раскладке по ролям было 6).
 34. Запрос, получивший 429 или ошибку сети, уходит обратно в очередь и отправляется с другого
     адреса (до STAGE_MAX_RETRIES повторов); в трейс попадает только итог. Адрес, у которого
     STAGE_MAX_FAILS_IN_ROW таких ответов подряд, выводится до конца прогона. Не осталось живых
     адресов — неотправленные запросы записываются со статусом error:no_live_ip.
 35. health.sequential: число адресов, этапы по агентам (запросы, статусы, секунды),
     выведенные адреса, число повторов. client_id в трейсе — ip01…ipNN, один и тот же у всех агентов.
 36. Раскладка v0.5 (chrome и firefox по ролям прокси, доп. агенты на своих IP, всё одновременно)
     осталась в коде: SEQUENTIAL_AGENTS = False.

v0.7 — для эндпоинта /api/suffix-map-en (parser/suffix_endpoint_en.py):
 37. parse(progress=dict): в словарь кладётся функция progress["snapshot"]() — снимок идущего
     прогона (этап, сколько запросов записано из скольких, ключей, ответов 429, выведенные адреса,
     завершённые этапы). На сами запросы и результат не влияет.

Original docstring:
Suffix Parser v1.0 — Sends generated suffix queries to Google Autocomplete.

Features:
- Parallel execution via asyncio.Semaphore  
- AdaptiveDelay from existing codebase
- Per-suffix tracer: tracks hits, empty, timing
- Aggregated stats for suffix map optimization
"""

import asyncio
import httpx
import time
import random
import json
import re
import os
import base64
import html
import struct
from typing import List, Dict, Optional, Tuple
from dataclasses import dataclass, field, asdict

# [PREFIX] карта префикса вместо suffix_generator_en. В суффиксном парсере было:
#   from parser.suffix_generator_en import (SuffixGeneratorEN, SuffixQuery, SeedAnalysis, LETTER_SWEEP_EN,
#       GENERATOR_BUILD, FF_BCD_SKIP_VARIANTS_EN as FF_BCD_SKIP_VARIANTS, CHROME_BCD_SKIP_EN as CHROME_BCD_SKIP)
# [INFIX] карта инфикса вместо prefix_generator_en. В префиксном парсере было:
#   from parser.prefix_generator_en import (PrefixGeneratorEN, PrefixQuery, SeedAnalysis, LETTER_SWEEP_EN,
#       GENERATOR_BUILD)
try:
    from parser.infix_generator_en import (
        InfixGeneratorEN, InfixQueryEN, SeedAnalysis, LETTER_SWEEP_EN, GENERATOR_BUILD,
    )
except ImportError:
    from infix_generator_en import (
        InfixGeneratorEN, InfixQueryEN, SeedAnalysis, LETTER_SWEEP_EN, GENERATOR_BUILD,
    )

# [PREFIX] списков пропуска у префиксной карты нет: все агенты отправляют все структуры
# [INFIX] у инфиксной карты их тоже нет
FF_BCD_SKIP_VARIANTS: set = set()
CHROME_BCD_SKIP: set = set()

# PARSER_BUILD = "suffix_parser_en_0.3"
# PARSER_BUILD = "suffix_parser_en_0.4"
# PARSER_BUILD = "suffix_parser_en_0.5"
# PARSER_BUILD = "suffix_parser_en_0.6"
# PARSER_BUILD = "suffix_parser_en_0.7"
# PARSER_BUILD = "suffix_parser_en_0.8"
# PARSER_BUILD = "suffix_parser_en_0.9"
# PARSER_BUILD = "suffix_parser_en_0.10"
# PARSER_BUILD = "suffix_parser_en_0.11"
# PARSER_BUILD = "suffix_parser_en_0.12"     # сборка суффиксного парсера, с которой снята копия
# PARSER_BUILD = "prefix_parser_en_0.1"      # сборка префиксного парсера, с которой снята копия
# PARSER_BUILD = "infix_parser_en_0.1"
PARSER_BUILD = "infix_parser_en_0.2"   # общая очередь запросов вместо этапов (parser/send_pool_en.py), прежняя отправка — EN_SEND_MODE=stages

try:
    from utils.proxy_pool import ProxyPool
except ImportError:
    try:
        from proxy_pool import ProxyPool
    except ImportError:
        ProxyPool = None

# v0.14: общая очередь запросов на все парсеры, агентов и пользователей (parser/send_pool_en.py; решение Andrew 31.12.2026)
try:
    from parser.send_pool_en import SEND_POOL_EN_BUILD, get_sender
except ImportError:
    try:
        from send_pool_en import SEND_POOL_EN_BUILD, get_sender
    except ImportError:
        SEND_POOL_EN_BUILD, get_sender = None, None
# "shared" — общая очередь; "stages" — прежняя отправка этапами. Откат без правки кода: переменная EN_SEND_MODE=stages
SEND_MODE = os.getenv("EN_SEND_MODE", "shared")

try:
    from utils.geo_uule import get_uule
except ImportError:
    try:
        from geo_uule import get_uule
    except ImportError:
        get_uule = lambda cc, city=None: None

# ══════════════════════════════════════════════
# [EN-ALL] Skip-списки для английского — ПУСТЫЕ: парсер отправляет все структуры карты.
# CHROME_BCD_SKIP и FF_BCD_SKIP_VARIANTS импортированы из suffix_generator_en.py
# (CHROME_BCD_SKIP_EN / FF_BCD_SKIP_VARIANTS_EN) — заполнять там после калибровки.
# Русские списки (11 вариантов Chrome BCD, 9 букв E_simple, per-letter исключения)
# остались в suffix_parser.py.
# ══════════════════════════════════════════════

# Простой перебор Chrome «сид + буква» — все 26 букв
CHROME_E_SIMPLE_LETTERS: set = set(LETTER_SWEEP_EN)

# Per-letter Chrome E исключения — нет
CHROME_E_LETTER_SKIP: dict = {}


# ══════════════════════════════════════════════
# [EN-ALL] Гео эксперимента
# ══════════════════════════════════════════════
DEFAULT_COUNTRY = "ie"
DEFAULT_LANGUAGE = "en"
DEFAULT_CITY = "Dublin"     # применяется, когда country == DEFAULT_COUNTRY и city не передан

# Canonical names из Google Ads geotargets (geotargets-2026-03-31.csv).
# Dublin: Criteria ID 1007850, Target Type City.
EN_GEO_CANONICAL: Dict[tuple, str] = {
    ("ie", "dublin"): "Dublin,County Dublin,Ireland",
}


def _uule_from_canonical(canonical_name: str) -> str:
    """uule v1 в стандартном формате: "w+CAIQICI" + символ длины + base64(canonical name)."""
    secret_keys = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"
    key = secret_keys[min(len(canonical_name), len(secret_keys) - 1)]
    return "w+CAIQICI" + key + base64.b64encode(canonical_name.encode("utf-8")).decode("utf-8")


def _resolve_geo(country: str, city: Optional[str]) -> Tuple[Optional[str], Optional[str], Optional[str]]:
    """→ (city, uule, canonical_name). Для городов из EN_GEO_CANONICAL uule строится здесь,
    для остальных — через utils/geo_uule.get_uule (как в оригинале)."""
    cc = (country or "").lower()
    if city is None and cc == DEFAULT_COUNTRY:
        city = DEFAULT_CITY
    canonical = EN_GEO_CANONICAL.get((cc, (city or "").lower()))
    if canonical:
        return city, _uule_from_canonical(canonical), canonical
    return city, get_uule(country, city), None


# ══════════════════════════════════════════════
# [EN-ALL] Ключи для статистики
# ══════════════════════════════════════════════

# [INFIX] префиксные _cp_tag и _structure_keys закомментированы ниже; здесь — версии для инфикса.

class InfixSeedError(ValueError):
    """Сид без мест вставки (одно слово): инфиксу нечего отправлять."""


def _cp_tag_fallback(query: str, cp: Optional[int]) -> str:
    """Метка курсора для запроса, у которого генератор её не поставил (в карте таких нет)."""
    if cp is None:
        return "end"            # парсер сам ставит cp = len(query)
    if cp == -1:
        return "nocp"
    if cp == 0:
        return "start"
    if cp == len(query):
        return "end"
    return f"abs+{cp}"


def _q_cp_tag(sq) -> str:
    """
    [INFIX] Метка курсора берётся из поля cp_tag запроса: её ставит генератор относительно места вставки
    (pX@g+1, pG@g0, pSlot@g0, c@nocp, pBrk@…, pEnd@e0 …), от длины сида она не зависит. Префиксная _cp_tag
    искала сид в строке целиком — в инфиксе сид разорван вставкой, поэтому она не годится.
    """
    tag = getattr(sq, "cp_tag", "") or ""
    return tag or _cp_tag_fallback(sq.query, sq.cp_override)


def _strip_gap(label: str) -> str:
    """'g3|prep_in_plain_pG' → 'prep_in_plain_pG'. Номер места — отдельное поле трейса gap_index."""
    if label.startswith("g") and "|" in label:
        head, rest = label.split("|", 1)
        if head[1:].isdigit():
            return rest
    return label


def _structure_keys(sq, cp_tag: str) -> Tuple[str, str]:
    """
    → (family, structure) для одной записи трейса. Буква перебора и номер места вставки в ключ не входят
    (место — в лейбле g{N}|… и в поле gap_index).

      IA, IB, IC, ID, IS       family = форма (pG, plain_pX, wcA_pWc …)  structure = лейбл без места (dot_pG, prep_in_wcA_pX)
      IZ, IE, IDD, IBG, ITG    family = structure = имя структуры (zero_pG, plain_pX, sandwich_pX, dd, bigram, trigram)
      IPROBE                   family = structure = probe_zero_pG / probe_letter
      ICONN, IBGC              family = conn_L / conn_L_wc / op_L / bg_conn   structure = "conn_L:prep_in"
      IPAIR                    family = pair                             structure = "pair:art:prep_in"  (класс определителя, предлог)
      ISD                      family = структура                        structure = "7:wcA@c@g+1"  (цифра:структура@cp)
      ISDL                     family = структура                        structure = "7:dl@pX@g+3"
      ITRG                     family = вариант                          structure = "cp_sym:(" / "prep_letter:lparen_for"
      ITRG_IN, ITRG_V2, ITRG_DN family = вариант                         structure = "infix_letter:(" / "iv2_prep:(:for"
      IM_E / IM_A / IM_num     family = вид варианта (ds_it …)           structure = "ds_it:plain_pX" / "ds_it:wildcard_pG"
      IX_PQ                    family = structure = pq_letter / pq_slot
      IX_YEAR                  family = year                             structure = "year@pX@g+3" / "year@nocp@nocp"
      IBRK_G / _B / _SFX / _PFX family = вид поломки (cut1, merge …)      structure = "cut1_w2:brk_gap" / "merge_b1:brk_pBrk"
    """
    t = sq.suffix_type
    v = sq.variant or ""
    label = _strip_gap(sq.suffix_label or "")
    if t in ("IM_E", "IM_A", "IM_num"):
        kind = getattr(sq, "morph_kind", "") or "morph"
        tag = getattr(sq, "seed_variant", "") or kind
        if t == "IM_E":
            base = v
        else:
            base = label.split("|", 1)[1] if "|" in label else label
        return kind, f"{tag}:{base}"
    if t.startswith("IBRK"):
        kind = getattr(sq, "morph_kind", "") or "brk"
        tag = getattr(sq, "seed_variant", "") or kind
        return kind, f"{tag}:{v}"
    if t.startswith("IX_"):
        return (v or t), (f"{v}@{cp_tag}" if t == "IX_YEAR" else (v or t))
    if t in ("IA", "IB", "IC", "ID", "IS"):
        return (v or t), label
    if t in ("IZ", "IE", "IDD", "IBG", "ITG", "IPROBE"):
        return (v or t), (v or t)
    if t == "ISD":
        return v, f"{sq.suffix_val}:{v}@{cp_tag}"
    if t == "ISDL":
        digit = str(sq.suffix_val).split("_")[0]
        return v, f"{digit}:{v}@{cp_tag}"
    if t == "ITRG":
        if v == "prep_only" and label.startswith("trg_sp_") and label.endswith("_prep_only"):
            return v, f"{v}:{label[len('trg_sp_'):-len('_prep_only')]}"
        if v == "prep_letter" and label.startswith("trg_sp_"):
            return v, f"{v}:{label[len('trg_sp_'):].rsplit('_', 1)[0]}"
        return v, f"{v}:{sq.suffix_val}"
    if t in ("ITRG_IN", "ITRG_V2", "ITRG_DN"):
        if v in ("iv2_prep", "dense_prep"):
            parts = label.split("_")            # trg_iv2_t2_{символ}_{предлог}_{буква}
            prep = parts[-2] if len(parts) >= 2 else ""
            return v, f"{v}:{sq.suffix_val}:{prep}"
        return v, f"{v}:{sq.suffix_val}"
    if t in ("ICONN", "IBGC"):
        return v.split(":", 1)[0], v
    if t == "IPAIR":
        prep = label[len("pair_"):].rsplit("_", 1)[0] if label.startswith("pair_") else ""
        return "pair", f"{v}:{prep}"
    return (v or t), label


# [INFIX] Проба мест вставки: есть ли в подсказке вставка между двумя соседними словами сида
_EDGE_PUNCT = ".,;:!?()[]{}\"«»"


def _tokens(text: str) -> List[str]:
    out = []
    for w in (text or "").lower().split():
        w = w.strip(_EDGE_PUNCT)
        if w:
            out.append(w)
    return out


def _insertion_between(suggestion: str, left_word: str, right_word: str, seed_words: set) -> List[str]:
    """
    Вставка в место между left_word и right_word: в подсказке оба соседних слова сида целы, стоят в том же
    порядке, и между ними есть хотя бы одно слово не из сида. → вставленные слова; [] — вставки нет.
    Берётся ближайшая пара: правое слово и последнее левое перед ним, поэтому повтор слов сида в хвосте
    подсказки ("iphone repair screen repair") вставкой не считается.
    """
    toks = _tokens(suggestion)
    a = left_word.lower().strip(_EDGE_PUNCT)
    b = right_word.lower().strip(_EDGE_PUNCT)
    last_a = -1
    for j, tk in enumerate(toks):
        if tk == b and last_a >= 0:
            mid = toks[last_a + 1:j]
            if mid and any(m not in seed_words for m in mid):
                return mid
            last_a = -1                 # пара закрыта: следующее правое слово ищет своё левое заново
        if tk == a:
            last_a = j
    return []


# ── префиксные версии (для отката) ──
# # [PREFIX] суффиксные _cp_tag и _structure_keys закомментированы ниже; здесь — версии для префикса.

# def _cp_tag(query: str, cp: Optional[int], seed_lower: str) -> str:
#     """
#     Позиция курсора в виде, сравнимом между сидами разной длины. В префиксе сид стоит справа,
#     «печатаемое» — слева от него:
#       nocp        cp не отправлялся
#       start       cp = 0
#       end         cp = конец строки
#       start+N     левее сида, N символов от начала строки
#       seed_start  прямо перед сидом
#       seed_end    сразу после сида, когда правее ещё есть текст
#       end-N       правее сида, N символов до конца строки
#       w1_end / w1_sp / seed+N   внутри сида (в карте префикса таких запросов нет)
#     """
#     if cp is None:
#         return "end"            # парсер сам ставит cp = len(query)
#     if cp == -1:
#         return "nocp"
#     if cp == 0:
#         return "start"
#     if cp == len(query):
#         return "end"
#     idx = query.rfind(seed_lower) if seed_lower else -1
#     if idx < 0:
#         return f"start+{cp}"
#     rel = cp - idx
#     if rel < 0:
#         return f"start+{cp}"
#     if rel == 0:
#         return "seed_start"
#     if rel < len(seed_lower):
#         parts = seed_lower.split()
#         w1 = len(parts[0]) if parts else 0
#         if rel == w1:
#             return "w1_end"
#         if rel == w1 + 1:
#             return "w1_sp"
#         return f"seed+{rel}"
#     if rel == len(seed_lower):
#         return "seed_end"
#     return f"end-{len(query) - cp}"


# def _structure_keys(sq, cp_tag: str) -> Tuple[str, str]:
#     """
#     → (family, structure) для одной записи трейса. Буква перебора в ключ не входит.

#       PA, PA_tail, PB, PC, PD  family = форма (p0, pOp, g1_pS …)   structure = лейбл (dot_pOp, prep_in_g1_pS)
#       PE                       family = structure = имя структуры (cp1, sandwich, wcL_cpL …)
#       PSD                      family = структура                  structure = "7:wcL@start+3"  (цифра:структура@cp)
#       PSDL                     family = структура                  structure = "7:pdl_plain@start+3"
#       PTRG                     family = вариант                    structure = "cp_sym:(" / "prep_letter:lparen_for"
#       PM_E / PM_A / PM_num     family = вид варианта (ds_it …)     structure = "ds_it:cp1" / "ds_it:wildcard_pOp"
#       PX_PQ                    family = structure = pq_letter / pq_space
#       PX_YEAR                  family = year_prefix                structure = "year_prefix@start+3" / "@nocp"
#       PZ                       family = structure = zero_bare / zero_star / zero_trail
#       PCONN                    family = conn_L / conn_L_wc / conn_LL   structure = "conn_L:prep_in"
#       PQL                      family = q_L                        structure = "q_L:q_how"
#       PGAP                     family = gap                        structure = лейбл (prep_in_gap, q_how_gap)
#       PDD, PBG                 family = structure = dd / bigram
#     """
#     t = sq.suffix_type
#     v = sq.variant or ""
#     label = sq.suffix_label or ""
#     if t in ("PM_E", "PM_A", "PM_num", "PM_SEP"):
#         kind = getattr(sq, "morph_kind", "") or "morph"
#         tag = getattr(sq, "seed_variant", "") or kind
#         if t in ("PM_E", "PM_SEP"):
#             base = v
#         else:
#             base = label.split("|", 1)[1] if "|" in label else label
#         return kind, f"{tag}:{base}"
#     if t.startswith("PX_"):
#         return (v or t), (f"{v}@{cp_tag}" if t == "PX_YEAR" else (v or t))
#     if t in ("PA", "PA_tail", "PA_num", "PB", "PC", "PD"):
#         return (v or t), label
#     if t in ("PE", "PZ", "PDD", "PBG"):
#         return (v or t), (v or t)
#     if t == "PSD":
#         return v, f"{sq.suffix_val}:{v}@{cp_tag}"
#     if t == "PSDL":
#         digit = str(sq.suffix_val).split("_")[0]
#         return v, f"{digit}:{v}@{cp_tag}"
#     if t == "PTRG":
#         if v == "prep_only" and label.startswith("trg_sp_") and label.endswith("_prep_only"):
#             return v, f"{v}:{label[len('trg_sp_'):-len('_prep_only')]}"
#         if v == "prep_letter" and label.startswith("trg_sp_"):
#             return v, f"{v}:{label[len('trg_sp_'):].rsplit('_', 1)[0]}"
#         return v, f"{v}:{sq.suffix_val}"
#     if t in ("PCONN", "PQL"):
#         return v.split(":", 1)[0], v
#     return (v or t), label


# ── суффиксные версии (для отката) ──
# def _cp_tag(query: str, cp: Optional[int], seed_lower: str) -> str:
#     """
#     Позиция курсора в виде, сравнимом между сидами разной длины:
#       nocp        cp не отправлялся
#       start       cp = 0
#       end         cp = конец строки
#       w1_end      сразу после первого слова сида
#       w1_sp       после первого слова + пробел
#       seed+N      внутри сида, N символов от его начала
#       end-N       N символов до конца строки (всё, что правее сида)
#     """
#     if cp is None:
#         return "end"            # парсер сам ставит cp = len(query)
#     if cp == -1:
#         return "nocp"
#     if cp == 0:
#         return "start"
#     if cp == len(query):
#         return "end"
#     idx = query.find(seed_lower) if seed_lower else -1
#     if idx >= 0:
#         rel = cp - idx
#         if 0 < rel < len(seed_lower):
#             parts = seed_lower.split()
#             w1 = len(parts[0]) if parts else 0
#             if rel == w1:
#                 return "w1_end"
#             if rel == w1 + 1:
#                 return "w1_sp"
#             return f"seed+{rel}"
#     return f"end-{len(query) - cp}"


# def _structure_keys(sq, cp_tag: str) -> Tuple[str, str]:
#     """
#     → (family, structure) для одной записи трейса. Буква перебора в ключ не входит.

#       family     крупная группа: вариант структуры без символа/слова/цифры
#       structure  подробная строка: с символом, словом, цифрой и позицией курсора

#       A, A_num, B, C, D   family = v1/v2/v3/trail     structure = лейбл (colon_v2, prep_in_trail, num_7_v1)
#       E                   family = structure = имя структуры (plain, sandwich, …)
#       E_simple(_chr)      family = structure = letter / digit
#       SD                  family = структура           structure = "7:plain@end-2"   (цифра:структура@cp)
#       SDL                 family = структура           structure = "7:sdl_plain@end-2"
#       TRG                 family = вариант             structure = "cp_sym:(" / "prep_letter:lparen_for"
#       M_E/M_A/M_num/M_SEP family = вид поломки         structure = "brute_s_w2:plain" / "sep_ing_w2:prep_in"
#       X_PQ/X_ZP/X_JOIN/X_BG family = structure = вид   pq_letter / pq_space / zero_prefix / join_plus / bigram
#       X_YEAR              family = year_prefix         structure = "year_prefix@end" / "year_prefix@nocp"
#     """
#     t = sq.suffix_type
#     v = sq.variant or ""
#     label = sq.suffix_label or ""
#     # v0.3 — MORPH: family = вид поломки, structure = вариант сида + структура базового набора
#     if t in ("M_E", "M_A", "M_num", "M_SEP"):
#         kind = getattr(sq, "morph_kind", "") or "morph"
#         tag = getattr(sq, "seed_variant", "") or kind
#         if t in ("M_E", "M_SEP"):
#             base = v                                   # plain / sandwich / prep_in …
#         else:
#             base = label.split("|", 1)[1] if "|" in label else label   # wildcard_v2 / num_7_v1 / digit_7_plain
#         return kind, f"{tag}:{base}"
#     # v0.4 — ЭКСПЕРИМЕНТ: family = вид (pq_letter, zero_prefix, year_prefix, join_plus, bigram);
#     # у X_YEAR в структуре ещё позиция курсора
#     if t.startswith("X_"):
#         return (v or t), (f"{v}@{cp_tag}" if t == "X_YEAR" else (v or t))
#     if t in ("A", "A_num", "B", "C", "D"):
#         return (v or "v1"), label
#     if t == "E":
#         return v, v
#     if t in ("E_simple", "E_simple_chr"):
#         k = "digit" if str(sq.suffix_val).isdigit() else "letter"
#         return k, k
#     if t == "SD":
#         return v, f"{sq.suffix_val}:{v}@{cp_tag}"
#     if t == "SDL":
#         digit = str(sq.suffix_val).split("_")[0]
#         return v, f"{digit}:{v}@{cp_tag}"
#     if t == "TRG":
#         if v == "prep_only" and label.startswith("trg_sp_") and label.endswith("_prep_only"):
#             return v, f"{v}:{label[len('trg_sp_'):-len('_prep_only')]}"
#         if v == "prep_letter" and label.startswith("trg_sp_"):
#             return v, f"{v}:{label[len('trg_sp_'):].rsplit('_', 1)[0]}"
#         return v, f"{v}:{sq.suffix_val}"
#     return (v or t), label


USER_AGENTS_CHROME = [
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
]
USER_AGENTS_FF = [
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:121.0) Gecko/20100101 Firefox/121.0",
]
# Backward compat
USER_AGENTS = USER_AGENTS_FF

# ══════════════════════════════════════════════
# v0.4 — заголовки, метаданные подсказок, блоки «человеческая сессия» и «мобильный»
# ══════════════════════════════════════════════

# Телефон (Android Chrome). Версия та же, что у десктопных строк выше.
USER_AGENTS_ANDROID = [
    "Mozilla/5.0 (Linux; Android 10; K) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Mobile Safari/537.36",
]
# _UA_POOLS = {"chrome": USER_AGENTS_CHROME, "firefox": USER_AGENTS_FF, "android": USER_AGENTS_ANDROID}

# v0.5 — дополнительные агенты на полной карте
USER_AGENTS_SAFARI = [
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.1 Safari/605.1.15",
]
USER_AGENTS_OPERA = [
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36 OPR/106.0.0.0",
]
_UA_POOLS = {"chrome": USER_AGENTS_CHROME, "firefox": USER_AGENTS_FF, "android": USER_AGENTS_ANDROID,
             "safari": USER_AGENTS_SAFARI, "opera": USER_AGENTS_OPERA}

# Значения client=, которые идут по всей карте наравне с chrome и firefox
# EXTRA_AGENTS = ("safari", "opera", "chrome-omni", "gws-wiz")
# v0.8: + chrome-phone — профиль телефона на всей карте (решение Andrew 05.12.2026)
# EXTRA_AGENTS = ("safari", "opera", "chrome-omni", "gws-wiz", "chrome-phone")
# [PREFIX] без opera (решение Andrew: шесть агентов суффикса без opera, каждый по всей карте)
EXTRA_AGENTS = ("safari", "chrome-omni", "gws-wiz", "chrome-phone")
# Параметры, которые агент отправляет всегда
EXTRA_AGENT_PARAMS = {
    "chrome-omni": {"gs_ri": "chrome-ext-ansg"},   # адресная строка Chrome на компьютере (Chromium, template_url.cc)
    "gws-wiz": {"xssi": "t"},                      # страница google.com
}
EXTRA_AGENT_IPS = 3                                # IP на одного агента
# Откуда берутся IP доп. агентов: (роль прокси, сколько адресов)
EXTRA_AGENT_PROXY_ROLES = (("infix_research", 8), ("prefix_research", 4))

DEFAULT_REFERER = "https://www.google.com/"

# X-Client-Data выдумать нельзя — нужно настоящее значение из Chrome.
# Пока переменная окружения пуста, заголовок не отправляется.
X_CLIENT_DATA = os.getenv("GOOGLE_X_CLIENT_DATA") or None

# Типы подсказок Google (Chromium, third_party/omnibox_proto/types.proto).
# gws-wiz отдаёт число, chrome — название; в трейс пишется название.
SUGGEST_TYPE_NAMES = {0: "QUERY", 5: "NAVIGATION", 6: "CALCULATOR", 33: "TAIL",
                      35: "PERSONALIZED_QUERY", 44: "PROFILE", 46: "ENTITY", 69: "NATIVE_CHROME"}
SUBTYPE_TRENDS = 143          # тренд дня — в ключи не кладётся

# Биграммы: сколько подсказок отдаёт client=firefox, когда список обрезан.
# Берётся максимум из этого числа и наблюдаемого в прогоне: на редком сиде, где ни один
# ответ до лимита не дошёл, «полных» букв нет и биграммы не отправляются.
FIREFOX_SUGGEST_LIMIT = 10

# Блоки «человеческая сессия» и «мобильный»: столько сбоев подряд (429, ошибка сети) — и проход останавливается
EXPERIMENT_MAX_FAILS_IN_ROW = 5

# «Человеческая сессия»
HUMAN_PAUSE_SEC = (1.2, 3.5)              # пауза между запросами
HUMAN_NOISE_EVERY = (8, 15)               # шумовой запрос через каждые 8–15 обычных
HUMAN_NOISE_REFERERS = ("https://www.youtube.com/", "https://www.facebook.com/")

# «Мобильный блок»
MOBILE_PAUSE_SEC = (0.4, 1.0)
MOBILE_GEO_POINTS = {"dublin": (53.3498, -6.2603), "cork": (51.8985, -8.4756)}
# Что отправляет омнибокс Chrome на телефоне (Chromium, components/search_engines/template_url.cc)
MOBILE_PHONE_PARAMS = {"gs_ri": "chrome-mobile-ext-ansg", "gs_rn": "42", "xssi": "t", "oit": "4"}

# v0.8 — агент chrome-phone: тот же профиль, что вариант phone мобильного блока, но на всей карте.
# В запросе уходит client=chrome + параметры омнибокса телефона + User-Agent Android;
# в трейсе, статистике и на стенде агент называется chrome-phone.
EXTRA_AGENT_PARAMS["chrome-phone"] = dict(MOBILE_PHONE_PARAMS)
# метка агента -> (значение client= в запросе, семейство User-Agent)
EXTRA_AGENT_WIRE = {"chrome-phone": ("chrome", "android")}

# Роль прокси для блоков «человеческая сессия» и «мобильный»: IP, которые суффиксный
# прогон сам не использует, — чтобы на них не было параллельного потока запросов карты.
EXPERIMENT_PROXY_ROLE = "infix_research"


# v0.6 — агенты по очереди на всех IP пула
SEQUENTIAL_AGENTS = True          # False — раскладка v0.5: роли прокси, все агенты одновременно
STAGE_PER_IP_CONCURRENCY = 2      # одновременных запросов на один IP
# STAGE_PAUSE_SEC = 0.15            # пауза перед каждым запросом
STAGE_PAUSE_SEC = (0.35, 0.40)    # v0.9: пауза перед каждым запросом, случайная в диапазоне (решение Andrew)
FAIL_OK_STATUSES = ("ok", "empty")   # v0.9: всё остальное — сбой
STAGE_ROTATE_EVERY = 250             # v0.11: новое соединение на адрес каждые N запросов
STAGE_CLOSE_OLD_AFTER_SEC = 30       # v0.11: старое соединение закрывается через столько секунд
RETRYABLE_HTTP = ("http_403",)       # v0.11: эти ответы отправляются заново с новым соединением
PROBE_QUERY = "weather"              # v0.9: запрос проверки пула
STAGE_MAX_FAILS_IN_ROW = 5        # столько 429 / ошибок сети подряд — и адрес выводится из прогона
STAGE_MAX_RETRIES = 2             # сколько раз запрос с 429 / ошибкой сети отправляется заново с другого адреса


class _Suggestions(list):
    """Список текстов подсказок + метаданные Google.
       meta    [[тип, [подтипы], релевантность], …] — по одной записи на подсказку, в том же порядке
       trends  тренды дня (подтип 143) — в список подсказок не входят"""
    def __init__(self, *args):
        super().__init__(*args)
        self.meta: list = []
        self.trends: list = []


def _pb_varint(n: int) -> bytes:
    out = bytearray()
    while True:
        b = n & 0x7F
        n >>= 7
        if n:
            out.append(b | 0x80)
        else:
            out.append(b)
            return bytes(out)


def build_x_geo(lat: float, lng: float, accuracy_m: float = 20.0, precise: bool = True,
                timestamp_us: Optional[int] = None) -> str:
    """
    Значение заголовка X-Geo, как его собирает Chrome на Android
    (GeolocationHeader.java + partner_location_descriptor.proto):
      "w " + base64url( protobuf omnibox.LocationDescriptor )
        1  role = CURRENT_LOCATION (1)
        2  producer = DEVICE_LOCATION (12)
        3  timestamp, микросекунды
        5  latlng { 1: latitude_e7, 2: longitude_e7 }  (sfixed32)
        7  radius, мм (float)
        25 permission_granularity: 2 точная, 1 приблизительная
    """
    if timestamp_us is None:
        timestamp_us = int(time.time() * 1_000_000)
    latlng = b"\x0d" + struct.pack("<i", int(lat * 10_000_000)) + b"\x15" + struct.pack("<i", int(lng * 10_000_000))
    msg = (b"\x08\x01"
           + b"\x10\x0c"
           + b"\x18" + _pb_varint(timestamp_us)
           + b"\x2a" + _pb_varint(len(latlng)) + latlng
           + b"\x3d" + struct.pack("<f", float(int(accuracy_m * 1000)))
           + b"\xc8\x01" + (b"\x02" if precise else b"\x01"))
    return "w " + base64.urlsafe_b64encode(msg).decode("ascii")


class AdaptiveDelay:
    """Copied from main.py — auto-tuning delay between requests"""

    def __init__(self, initial_delay: float = 0.2, min_delay: float = 0.1, max_delay: float = 1.0):
        self.delay = initial_delay
        self.min_delay = min_delay
        self.max_delay = max_delay

    def get_delay(self) -> float:
        return self.delay

    def on_success(self):
        self.delay = max(self.min_delay, self.delay * 0.95)

    def on_rate_limit(self):
        self.delay = min(self.max_delay, self.delay * 1.5)


@dataclass
class InfixTraceEntry:
    """Trace data for a single suffix query"""
    suffix_val: str
    suffix_label: str
    suffix_type: str  # A, B, C, D, E
    priority: int
    query_sent: str
    cp_override: Optional[int] = None   # ← actual cp sent to Google
    results_count: int = 0
    results: List[str] = field(default_factory=list)
    time_ms: float = 0.0
    status: str = "pending"  # ok | empty | rate_limit | http_<code> | parse_error | error:<type> | blocked:<reason>
    # [EN-ALL] v0.2 — поля для статистики
    agent: str = ""                     # chrome / firefox
    client_id: str = ""                 # какой IP-слот отправил запрос
    http_status: Optional[int] = None   # код ответа Google (None — запрос не дошёл)
    variant: str = ""                   # вариант/имя структуры из карты
    family: str = ""                    # крупная группа структуры
    structure: str = ""                 # подробная строка структуры (без буквы)
    cp_tag: str = ""                    # позиция курсора, не зависящая от длины сида
    # v0.4 — метаданные Google
    meta: List = field(default_factory=list)        # [[тип, [подтипы], релевантность], …] — в порядке results
    trends: List[str] = field(default_factory=list) # тренды дня из этого ответа (в results и в ключи не входят)
    # [INFIX] место вставки (у блока поломок на краях сида gap_index = 0)
    gap_index: int = 0                  # номер места: после какого слова сида (с 1)
    gap_left: str = ""                  # часть сида слева от места
    gap_right: str = ""                 # часть сида справа от места
    gap_tags: List[str] = field(default_factory=list)   # метки места (digit_glue, prep_glue, question_head …) — метка, не запрет


@dataclass 
class InfixParseResult:
    """Full result of suffix parsing"""
    seed: str
    analysis: Dict
    all_keywords: List[Dict] = field(default_factory=list)  # [{keyword, sources, weight, is_suffix_expanded}]
    total_queries: int = 0
    successful_queries: int = 0
    empty_queries: int = 0
    error_queries: int = 0
    blocked_queries: int = 0
    total_time_ms: float = 0.0
    trace: List[Dict] = field(default_factory=list)
    summary_by_type: Dict = field(default_factory=dict)
    summary_by_suffix: Dict = field(default_factory=dict)
    request_log: List[Dict] = field(default_factory=list)   # per-request timing для load analysis
    # [EN-ALL] v0.2 — статистика
    rate_limited_queries: int = 0
    summary_by_family: List[Dict] = field(default_factory=list)
    summary_by_structure: List[Dict] = field(default_factory=list)
    summary_by_agent: Dict = field(default_factory=dict)
    health: Dict = field(default_factory=dict)
    geo: Dict = field(default_factory=dict)
    # v0.4 — блоки «человеческая сессия» и «мобильный»: свой трейс и сравнение, в общую статистику не входят
    experiments: Dict = field(default_factory=dict)


class InfixParserEN:
    """
    Orchestrates suffix generation + autocomplete fetching + tracing (English map).
    """

    def __init__(self, lang: str = "en", geo_db: dict = None, morph=None):
        self.generator = InfixGeneratorEN(lang=lang)
        self.adaptive_delay = AdaptiveDelay()
        self.geo_db: dict = geo_db or {}
        # [EN-ALL] pymorphy3 для английского не используется. Параметр morph принимается
        # для совместимости сигнатуры и игнорируется (русский анализатор исказил бы
        # английские слова в get_intent_fingerprint).
        # self.morph = morph or self.generator.morph
        self.morph = None

    def get_light_fingerprint(self, text: str) -> str:
        """
        Лёгкий fingerprint для Novelty Check — только очистка и сортировка, БЕЗ стемминга.
        Чувствительнее чем get_fingerprint — не склеивает разные формы слов.
        """
        text = text.lower()
        text = re.sub(r'[^а-яёa-z0-9\s]', '', text)
        words = text.split()
        return "|".join(sorted(set(words)))

    def get_fingerprint(self, text: str) -> str:
        """
        Normalize phrase to intent fingerprint for deduplication.
        "купить аккумулятор на скутер" == "аккумулятор скутер купить" → same fingerprint.
        """
        text = text.lower()
        text = re.sub(r'[^а-яёa-z0-9\s]', '', text)
        words = text.split()
        # Убираем короткие предлоги (кроме значимых)
        words = [w for w in words if len(w) > 2 or w in {"до", "из"}]
        # Грубый стемминг для схлопывания падежей
        stemmed = []
        for w in words:
            if len(w) > 6:
                stemmed.append(w[:-3])
            elif len(w) > 4:
                stemmed.append(w[:-2])
            else:
                stemmed.append(w)
        return "|".join(sorted(set(stemmed)))

    def get_intent_fingerprint(self, text: str, seed_lemmas: set) -> str:
        """
        Intent fingerprint для Novelty Check — pymorphy3 лемматизация.
        - Гео из geo_db → '__GEO__' (один токен на ключ)
        - Слова сида → пропускаем
        - Предлоги/союзы/частицы → пропускаем
        - Сортировка → порядок слов не важен
        Fallback на get_fingerprint если morph недоступен.
        """
        if not self.morph:
            return self.get_fingerprint(text)

        words = re.findall(r'[а-яёa-z0-9]+', text.lower())
        result = []
        geo_added = False

        for w in words:
            p = self.morph.parse(w)[0]
            lemma = p.normal_form

            # Слова сида пропускаем
            if lemma in seed_lemmas:
                continue

            # Гео → один токен
            if lemma in self.geo_db:
                if not geo_added:
                    result.append('__GEO__')
                    geo_added = True
                continue

            # Служебные части речи пропускаем
            if any(t in p.tag for t in ('PREP', 'CONJ', 'PRCL', 'INTJ')):
                continue

            result.append(lemma)

        return '|'.join(sorted(set(result))) if result else '__EMPTY__'

    def _clean_suggestion(self, text: str) -> str:
        """Strip HTML tags (<b>, </b> etc) from autocomplete suggestions."""
        return re.sub(r'<[^>]+>', '', text).strip()

    # [EN-ALL] v0.2: разбор ответа вынесен в _parse_suggest_payload (логика 1:1 с оригиналом),
    # запрос возвращает ещё и статус — чтобы 429 и сбои не выглядели как пустой ответ.

    def _extract_items(self, raw: list, strict: bool = True) -> List[str]:
        """Handles all known formats:
        firefox:  ["s1", "s2"]
        chrome:   [["s1",0,[512]], ["s2",0,[512]]]
        chrome cp=0: [{"suggestion":"s1","relevance":...}, ...]
        """
        result = []
        for item in raw:
            if isinstance(item, str):
                result.append(self._clean_suggestion(item))
            elif isinstance(item, list) and len(item) > 0 and (isinstance(item[0], str) or not strict):
                result.append(self._clean_suggestion(str(item[0])))
            elif isinstance(item, dict):
                s = item.get("suggestion") or item.get("value") or item.get("text", "")
                if s:
                    result.append(self._clean_suggestion(str(s)))
        return result

    def _parse_suggest_payload(self, response) -> Optional[List[str]]:
        """→ список подсказок; [] если ответ корректный, но пустой; None если ответ не разобран."""
        text = response.text.strip()

        # Try clean JSON first (firefox, chrome, chrome-omni)
        try:
            data = response.json()
            if isinstance(data, list) and len(data) > 1:
                raw = data[1]
                if isinstance(raw, list):
                    return self._extract_items(raw)
                return []
        except Exception:
            pass

        # Strip security prefix )]}'  (gws-wiz, psy-ab)
        if text.startswith(")]}'"):
            text = text[4:].strip()
            try:
                data = json.loads(text)
                if isinstance(data, list) and len(data) > 1:
                    raw = data[1]
                    if isinstance(raw, list):
                        return self._extract_items(raw)
            except Exception:
                pass

        # Strip JSONP callback: window.google.ac.h(...) or callback(...)
        jsonp_match = re.search(r'\((\[.+\])\)\s*;?\s*$', text, re.DOTALL)
        if jsonp_match:
            try:
                data = json.loads(jsonp_match.group(1))
                if isinstance(data, list) and len(data) > 1:
                    suggestions = data[1]
                    if isinstance(suggestions, list):
                        return self._extract_items(suggestions, strict=False)
            except Exception:
                pass

        return None

    # ── v0.4: разбор ответа с метаданными ────────────────────────────────
    # _parse_suggest_payload выше оставлен для отката и как запасной разбор.
    # Он читает подсказки из data[1]; у семейства gws-wiz (gws-wiz, gws-wiz-serp,
    # mobile-gws-wiz-hp) список лежит в data[0], поэтому их ответы он не разбирал.

    @staticmethod
    def _type_name(v) -> Optional[str]:
        if v is None:
            return None
        if isinstance(v, bool):
            return str(v)
        if isinstance(v, int):
            return SUGGEST_TYPE_NAMES.get(v, str(v))
        return str(v)

    def _meta_item(self, text: str, stype=None, subtypes=None, relevance=None) -> dict:
        subs = [x for x in (subtypes or []) if isinstance(x, int) and not isinstance(x, bool)]
        return {
            "text": text,
            "type": self._type_name(stype),
            "subtypes": subs,
            "relevance": relevance if isinstance(relevance, (int, float)) and not isinstance(relevance, bool) else None,
            "trend": SUBTYPE_TRENDS in subs,
        }

    def _parse_suggest_meta(self, response) -> Optional[List[dict]]:
        """
        → [{text, type, subtypes, relevance, trend}, …]; [] — ответ корректный, но пустой;
          None — ответ не разобран.

        Форматы:
          chrome / chrome-omni  ["q", ["s1","s2"], […], […], {"google:suggesttype": […],
                                 "google:suggestsubtypes": [[…]], "google:suggestrelevance": […]}]
                                (с xssi=t — тот же массив после префикса )]}')
          firefox               ["q", ["s1","s2"], […], {"google:suggestsubtypes": [[…]]}]
          safari и др.          ["q", [["s1", …, [подтипы], {…}], …], {…}]
          gws-wiz (семейство)   )]}' [[["<b>s1</b>", ТИП, [подтипы], {…}], …], {…}]
          JSONP                 callback([...])
        Тексты в форматах chrome/firefox чистятся так же, как в _parse_suggest_payload.
        """
        text = response.text.strip()
        if text.startswith(")]}'"):
            text = text[4:].strip()

        data = None
        try:
            data = json.loads(text)
        except Exception:
            m = re.search(r'\((\[.+\])\)\s*;?\s*$', text, re.DOTALL)
            if m:
                try:
                    data = json.loads(m.group(1))
                except Exception:
                    data = None
        if not isinstance(data, list) or not data:
            return None

        # ── семейство gws-wiz: список подсказок первым элементом ──
        if isinstance(data[0], list):
            out = []
            for item in data[0]:
                if not isinstance(item, list) or not item or not isinstance(item[0], str):
                    continue
                t = html.unescape(self._clean_suggestion(item[0]))
                if not t:
                    continue
                stype = item[1] if len(item) > 1 and isinstance(item[1], int) else None
                subs = item[2] if len(item) > 2 and isinstance(item[2], list) else None
                out.append(self._meta_item(t, stype, subs))
            return out

        if len(data) < 2:
            return None
        raw = data[1]
        if not isinstance(raw, list):
            return []

        # метаданные chrome / firefox: словарь с ключами google:* среди хвостовых элементов
        types, subtypes, relevance = [], [], []
        for extra in data[2:]:
            if isinstance(extra, dict):
                types = extra.get("google:suggesttype") or types
                subtypes = extra.get("google:suggestsubtypes") or subtypes
                relevance = extra.get("google:suggestrelevance") or relevance

        def _at(seq, i):
            return seq[i] if isinstance(seq, list) and i < len(seq) else None

        out = []
        for i, item in enumerate(raw):
            if isinstance(item, str):
                out.append(self._meta_item(self._clean_suggestion(item), _at(types, i), _at(subtypes, i), _at(relevance, i)))
            elif isinstance(item, list) and len(item) > 0:
                # safari / старый chrome: ["s1", …, [подтипы], {…}]
                stype = next((x for x in item[1:] if isinstance(x, int) and not isinstance(x, bool)), None)
                subs = next((x for x in item[1:] if isinstance(x, list)), None)
                out.append(self._meta_item(self._clean_suggestion(str(item[0])), stype, subs))
            elif isinstance(item, dict):
                sg = item.get("suggestion") or item.get("value") or item.get("text", "")
                if sg:
                    out.append(self._meta_item(self._clean_suggestion(str(sg)), item.get("type"),
                                               item.get("subtypes"), item.get("relevance")))
        return out

    # ── v0.4: заголовки — один User-Agent на IP на весь прогон ────────────

    @staticmethod
    def _ua_family(google_client: str) -> str:
        # v0.5: safari и opera — со своим User-Agent
        if google_client in ("safari", "opera"):
            return google_client
        # youtube — с Chrome UA (как в morph_parser.py); gws-wiz — клиент веб-страницы Google, тоже Chrome UA
        if "chrome" in google_client or google_client == "youtube" or "gws-wiz" in google_client:
            return "chrome"
        return "firefox"

    def _headers_for(self, client, google_client: str, language: str, country: str,
                     ua_family: Optional[str] = None, extra_headers: Optional[dict] = None) -> dict:
        """
        User-Agent выбирается один раз на соединение (= на IP) и семейство браузера и
        не меняется до конца прогона. Раньше — случайный на каждый запрос.
        """
        family = ua_family or self._ua_family(google_client)
        store = getattr(client, "_fgs_ua", None)
        if store is None:
            store = {}
            try:
                client._fgs_ua = store
            except Exception:
                pass
        ua = store.get(family)
        if ua is None:
            ua = random.choice(_UA_POOLS.get(family, USER_AGENTS_FF))
            store[family] = ua
        headers = {
            "User-Agent": ua,
            "Accept-Language": f"{language}-{country.upper()},{language};q=0.9",
            "Referer": DEFAULT_REFERER,
        }
        if X_CLIENT_DATA and family in ("chrome", "android"):
            headers["X-Client-Data"] = X_CLIENT_DATA
        if extra_headers:
            headers.update(extra_headers)
        return headers

    async def fetch_suggestions_ex(self, query: str, country: str, language: str,
                                   client: httpx.AsyncClient, google_client: str = "firefox",
                                   cursor_position: int = None,
                                   uule: str = None,
                                   extra_params: Optional[dict] = None,
                                   ua_family: Optional[str] = None,
                                   extra_headers: Optional[dict] = None) -> Tuple[List[str], str, Optional[int]]:
        """
        Google Autocomplete. → (results, status, http_status)
          status: ok | empty | rate_limit | http_<code> | parse_error | error:<ExceptionType>
        v0.4: results — список текстов с полями .meta и .trends (см. _Suggestions);
              тренды дня (подтип 143) в сам список не входят.
              ua_family — принудительное семейство User-Agent (chrome / firefox / android),
              extra_headers — заголовки поверх стандартных (X-Geo, другой Referer).
        """
        url = "https://www.google.com/complete/search"
        params = {
            "q": query,
            "client": google_client,
            "hl": language,
            "gl": country,
            "ie": "utf-8",
            "oe": "utf-8",
        }
        # uule: гео-таргетинг на уровне города (синхронизирован с gl)
        if uule:
            params["uule"] = uule
        # cp = cursor position
        # None → auto: cp=len(query) — tells Google "cursor is at the end"
        # -1 → don't send cp at all (old behavior)
        # 0+ → explicit value (e.g. 0 = cursor at start for prefix discovery)
        if cursor_position is not None and cursor_position == -1:
            pass  # don't add cp to params
        elif cursor_position is not None:
            params["cp"] = cursor_position
        else:
            params["cp"] = len(query)
        # v0.3: доп. параметры запроса (ds=it и т.п.)
        if extra_params:
            params.update(extra_params)
        # v0.4: один User-Agent на IP + Accept-Language и Referer (см. _headers_for).
        # Было: случайный User-Agent на каждый запрос.
        # # Выбираем UA в зависимости от агента (youtube — с Chrome UA, как в morph_parser.py)
        # if "chrome" in google_client or google_client == "youtube":
        #     headers = {"User-Agent": random.choice(USER_AGENTS_CHROME)}
        # else:
        #     headers = {"User-Agent": random.choice(USER_AGENTS_FF)}
        headers = self._headers_for(client, google_client, language, country, ua_family, extra_headers)

        try:
            # response = await client.get(url, params=params, headers=headers, timeout=10.0)
            # v0.14: у клиентов общей очереди таймаут свой (2 с) — зависший запрос быстрее повторить через другой адрес
            response = await client.get(url, params=params, headers=headers, timeout=getattr(client, "_fgs_timeout", 10.0))
        except Exception as e:
            return [], f"error:{type(e).__name__}", None

        code = response.status_code
        if code == 429:
            self.adaptive_delay.on_rate_limit()
            return [], "rate_limit", code

        self.adaptive_delay.on_success()

        if code != 200:
            return [], f"http_{code}", code

        # v0.4: разбор с метаданными; старый разбор — запасной
        # try:
        #     parsed = self._parse_suggest_payload(response)
        # except Exception:
        #     parsed = None
        # if parsed is None:
        #     return [], "parse_error", code
        # return parsed, ("ok" if parsed else "empty"), code
        try:
            items = self._parse_suggest_meta(response)
        except Exception:
            items = None
        if items is None:
            try:
                parsed = self._parse_suggest_payload(response)
            except Exception:
                parsed = None
            if parsed is None:
                return [], "parse_error", code
            return _Suggestions(parsed), ("ok" if parsed else "empty"), code
        out = _Suggestions()
        for it in items:
            if it["trend"]:
                out.trends.append(it["text"])
            else:
                out.append(it["text"])
                out.meta.append([it["type"], it["subtypes"], it["relevance"]])
        return out, ("ok" if out else "empty"), code

    async def fetch_suggestions(self, query: str, country: str, language: str,
                                 client: httpx.AsyncClient, google_client: str = "firefox",
                                 cursor_position: int = None,
                                 uule: str = None) -> List[str]:
        """Совместимость со старой сигнатурой: только список подсказок."""
        results, _status, _http = await self.fetch_suggestions_ex(
            query, country, language, client, google_client, cursor_position, uule=uule)
        return results

    async def fetch_suggestions_yandex(self, query: str, language: str,
                                        client: httpx.AsyncClient) -> List[str]:
        """Yandex Suggest — suggest-ff.cgi endpoint."""
        url = "https://suggest.yandex.ru/suggest-ff.cgi"
        params = {
            "part": query,
            "uil": language,
            "srv": "suggest_smart",
            "yu": "1",
        }
        headers = {"User-Agent": random.choice(USER_AGENTS)}
        try:
            response = await client.get(url, params=params, headers=headers, timeout=10.0)
            if response.status_code == 429:
                self.adaptive_delay.on_rate_limit()
                return []
            self.adaptive_delay.on_success()
            if response.status_code == 200:
                data = response.json()
                # Яндекс возвращает [query, [suggestion1, suggestion2, ...]]
                if isinstance(data, list) and len(data) > 1 and isinstance(data[1], list):
                    return [str(s) for s in data[1] if s]
        except Exception:
            pass
        return []

    async def fetch_suggestions_bing(self, query: str, language: str, country: str,
                                      client: httpx.AsyncClient) -> List[str]:
        """Bing Autosuggest — AS/Suggestions endpoint."""
        url = "https://www.bing.com/AS/Suggestions"
        params = {
            "q": query,
            "mkt": f"{language}-{country.upper()}",
            "cvid": "0",
            "qry": query,
        }
        headers = {"User-Agent": random.choice(USER_AGENTS)}
        try:
            response = await client.get(url, params=params, headers=headers, timeout=10.0)
            if response.status_code == 429:
                self.adaptive_delay.on_rate_limit()
                return []
            self.adaptive_delay.on_success()
            if response.status_code == 200:
                data = response.json()
                results = []
                for group in data.get("AS", {}).get("Results", []):
                    for item in group.get("Suggests", []):
                        text = item.get("Txt", "")
                        if text:
                            results.append(text)
                return results
        except Exception:
            pass
        return []

    # ══════════════════════════════════════════════
    # v0.4 — блоки «человеческая сессия» и «мобильный»
    # Каждый блок идёт на отдельном IP, последовательно, со своим трейсом.
    # В общий трейс, в ключи и в статистику структур их ответы НЕ попадают:
    # блоки повторяют простой перебор и исказили бы счётчики exclusive.
    # ══════════════════════════════════════════════

    @staticmethod
    def _exp_row(query: str, res, status: str, http: Optional[int], t0: float) -> dict:
        return {
            "query": query,
            "status": status,
            "http_status": http,
            "results": list(res or []),
            "meta": list(getattr(res, "meta", None) or []),
            "time_ms": round((time.time() - t0) * 1000, 1),
        }

    @staticmethod
    def _compare_runs(rows: List[dict], base_rows: List[dict]) -> dict:
        """
        Сравнение двух проходов по одним и тем же запросам.
          identical       ответ совпал полностью (те же подсказки в том же порядке)
          same_set        те же подсказки, другой порядок
          different       набор подсказок отличается (детали — в per_query)
          not_comparable  один из двух запросов не дал ответа (429, сбой) или его нет
          new_keys        ключи, которых нет ни в одном ответе базового прохода
          lost_keys       ключи базового прохода, которых нет здесь
        """
        # base = {r["query"]: r for r in base_rows}
        # [INFIX] одна и та же строка идёт с разными cp ("Lf R" с курсором в каждом месте, пары pair1/pair2):
        # сравнение — по (строка, cp, метка), а не по одной строке
        def _rk(r: dict) -> tuple:
            return (r["query"], r.get("cp"), r.get("label"))
        base = {_rk(r): r for r in base_rows}
        identical = same_set = different = not_comparable = 0
        per_query = []
        keys_here, keys_base = set(), set()
        for r in base_rows:
            keys_base.update(r["results"])
        for r in rows:
            keys_here.update(r["results"])
            # b = base.get(r["query"])
            b = base.get(_rk(r))               # [INFIX]
            if b is None or r["status"] not in ("ok", "empty") or b["status"] not in ("ok", "empty"):
                not_comparable += 1
                continue
            ra, rb = r["results"], b["results"]
            if ra == rb:
                identical += 1
            elif set(ra) == set(rb):
                same_set += 1
            else:
                different += 1
                per_query.append({
                    "query": r["query"],
                    "cp": r.get("cp"), "label": r.get("label"),      # [INFIX]
                    "only_here": [k for k in ra if k not in set(rb)],
                    "only_base": [k for k in rb if k not in set(ra)],
                })
        return {
            "requests": len(rows),
            "identical": identical,
            "same_set": same_set,
            "different": different,
            "not_comparable": not_comparable,
            "keys_here": len(keys_here),
            "keys_base": len(keys_base),
            "new_keys": sorted(keys_here - keys_base),
            "lost_keys": sorted(keys_base - keys_here),
            "per_query": per_query,
        }

    @staticmethod
    def _status_counts(rows: List[dict]) -> dict:
        out: Dict[str, int] = {}
        for r in rows:
            out[r["status"]] = out.get(r["status"], 0) + 1
        return dict(sorted(out.items()))

    # [PREFIX] суффиксная «человеческая сессия» ("seed a"…"seed z", "seed ", "seed 0"…"seed 9", без cp)
    # закомментирована, ниже — версия префикса.
    # async def _run_human_session(self, seed_lower: str, country: str, language: str,
    #                              uule: Optional[str], proxy: Optional[str],
    #                              trends_provider=None) -> dict:
    #     """
    #     «Человеческая сессия»: простой перебор с одного IP, по одному запросу, с паузами.
    #       • одно соединение = один IP, один User-Agent, cookie сохраняются между запросами
    #       • открытие сессии — пустой запрос (gws-wiz-serp): из его ответа берутся тренды дня
    #       • запросы: "seed a"…"seed z", "seed ", "seed 0"…"seed 9" — 37 штук, агент firefox, без cp
    #       • пауза HUMAN_PAUSE_SEC между запросами
    #       • каждые HUMAN_NOISE_EVERY запросов — шумовой запрос: тренд дня с Referer
    #         youtube.com / facebook.com; его ответ не сохраняется
    #       • контроль: те же 37 запросов с ТОГО ЖЕ IP обычным способом (новое соединение
    #         без cookie, без пауз и шума, одновременно столько запросов, сколько на IP шлёт основной прогон). Сравнение с другим IP ничего бы не показало:
    #         подсказки зависят от IP.
    #     Шум берётся только из трендов, которые вернул сам Google; словаря нет.
    #     Нет трендов — шумовые запросы пропускаются, это видно в noise_skipped.
    #     """
    #     queries = ([f"{seed_lower} {c}" for c in LETTER_SWEEP_EN] + [f"{seed_lower} "]
    #                + [f"{seed_lower} {d}" for d in "0123456789"])
    #     out: dict = {
    #         "status": "ok", "planned": len(queries), "session_open": {}, "trends_for_noise": [],
    #         "requests": [], "noise": [], "noise_skipped": 0, "control": [],
    #     }
    #     try:
    #         async with httpx.AsyncClient(proxy=proxy) as hc:
    #             zp, st, http = await self.fetch_suggestions_ex(
    #                 "", country, language, hc, "gws-wiz-serp", 0, uule=uule,
    #                 extra_params={"pq": seed_lower, "xssi": "t"}, ua_family="firefox")
    #             trends = list(getattr(zp, "trends", None) or [])
    #             out["session_open"] = {"status": st, "http_status": http, "trends": len(trends)}

    #             gap = random.randint(*HUMAN_NOISE_EVERY)
    #             since = 0
    #             n_noise = 0
    #             fails = 0
    #             for q in queries:
    #                 await asyncio.sleep(random.uniform(*HUMAN_PAUSE_SEC))
    #                 t0 = time.time()
    #                 res, st, http = await self.fetch_suggestions_ex(
    #                     q, country, language, hc, "firefox", -1, uule=uule)
    #                 out["requests"].append(self._exp_row(q, res, st, http, t0))
    #                 fails = 0 if st in ("ok", "empty") else fails + 1
    #                 if fails >= EXPERIMENT_MAX_FAILS_IN_ROW:
    #                     out["stopped"] = f"{fails} сбоев подряд, последний статус {st}"
    #                     break
    #                 since += 1
    #                 if since < gap:
    #                     continue
    #                 since = 0
    #                 gap = random.randint(*HUMAN_NOISE_EVERY)
    #                 if not trends and trends_provider is not None:
    #                     trends = list(trends_provider() or [])     # тренды из основного прогона (X_ZP)
    #                 if not trends:
    #                     out["noise_skipped"] += 1
    #                     continue
    #                 await asyncio.sleep(random.uniform(*HUMAN_PAUSE_SEC))
    #                 nq = trends[n_noise % len(trends)]
    #                 ref = HUMAN_NOISE_REFERERS[n_noise % len(HUMAN_NOISE_REFERERS)]
    #                 _res, nst, nhttp = await self.fetch_suggestions_ex(
    #                     nq, country, language, hc, "firefox", -1, uule=uule,
    #                     extra_headers={"Referer": ref})
    #                 out["noise"].append({"after_request": len(out["requests"]), "query": nq,
    #                                      "referer": ref, "status": nst, "http_status": nhttp})
    #                 n_noise += 1
    #             out["trends_for_noise"] = trends

    #         async with httpx.AsyncClient(proxy=proxy) as cc:
    #             # sem = asyncio.Semaphore(6)
    #             # v0.6: «обычный способ» = столько одновременных запросов на IP, сколько шлёт основной прогон
    #             sem = asyncio.Semaphore(STAGE_PER_IP_CONCURRENCY if SEQUENTIAL_AGENTS else 6)

    #             async def _ctrl(q: str) -> dict:
    #                 async with sem:
    #                     await asyncio.sleep(random.uniform(0.05, 0.15))
    #                     t0 = time.time()
    #                     res, st, http = await self.fetch_suggestions_ex(
    #                         q, country, language, cc, "firefox", -1, uule=uule)
    #                     return self._exp_row(q, res, st, http, t0)

    #             # контроль — только по тем запросам, которые сессия успела отправить
    #             sent_queries = [r["query"] for r in out["requests"]]
    #             out["control"] = list(await asyncio.gather(*[_ctrl(q) for q in sent_queries]))
    #     except Exception as e:
    #         out["status"] = f"error:{type(e).__name__}"

    #     out["statuses"] = self._status_counts(out["requests"])
    #     out["control_statuses"] = self._status_counts(out["control"])
    #     out["vs_control"] = self._compare_runs(out["requests"], out["control"])
    #     return out

    # [INFIX] префиксная «человеческая сессия» закомментирована ниже, здесь — версия инфикса.
    async def _run_human_session(self, seed_lower: str, country: str, language: str,
                                 uule: Optional[str], proxy: Optional[str],
                                 trends_provider=None, live_gaps=None) -> dict:
        """
        [INFIX] «Человеческая сессия» инфикса: запросы с одного IP, по одному, с паузами.
          • одно соединение = один IP, один User-Agent, cookie сохраняются между запросами
          • открытие сессии — пустой запрос (gws-wiz-serp, pq = сид): из его ответа берутся тренды дня
          • запросы — generator.human_session_queries(сид, живые места), решения Andrew 07.12.2026
            (22:25 — состав как в префиксе, но в месте вставки, на каждом живом месте; 21:35 и 22:11 — пары):
              на место: 26 "Lf L│ R" · "Lf │R" · 10 "Lf D│ R" · 13 "Lf *│ OP R" · 6 "Lf OP␣│␣R";
              пары «напечатал с пробелом → убрал»: pair1 — сид с буквой через пробел, pair2 — исходный сид,
              строка до правки уходит в gs_mss (четвёртое поле запроса — доп. параметры);
            агент firefox, cp отправляется
          • пауза HUMAN_PAUSE_SEC между запросами
          • каждые HUMAN_NOISE_EVERY запросов — шумовой запрос: тренд дня с Referer
            youtube.com / facebook.com; его ответ не сохраняется. Между pair1 и pair2 шум не ставится:
            пара неразрывна
          • контроль: те же запросы с теми же параметрами с ТОГО ЖЕ IP обычным способом (новое соединение
            без cookie, без пауз и шума, одновременно столько запросов, сколько на IP шлёт основной прогон)
        Шум берётся только из трендов, которые вернул сам Google; словаря нет.
        """
        plan = list(self.generator.human_session_queries(seed_lower, live_gaps))   # [(строка, cp, метка, доп. параметры), …]
        out: dict = {
            "status": "ok", "planned": len(plan), "session_open": {}, "trends_for_noise": [],
            "requests": [], "noise": [], "noise_skipped": 0, "control": [],
            "live_gaps": sorted(live_gaps) if live_gaps is not None else None,
        }
        try:
            async with httpx.AsyncClient(proxy=proxy) as hc:
                zp, st, http = await self.fetch_suggestions_ex(
                    "", country, language, hc, "gws-wiz-serp", 0, uule=uule,
                    extra_params={"pq": seed_lower, "xssi": "t"}, ua_family="firefox")
                trends = list(getattr(zp, "trends", None) or [])
                out["session_open"] = {"status": st, "http_status": http, "trends": len(trends)}

                gap = random.randint(*HUMAN_NOISE_EVERY)
                since = 0
                n_noise = 0
                fails = 0
                for q, cp, label, extra in plan:
                    await asyncio.sleep(random.uniform(*HUMAN_PAUSE_SEC))
                    t0 = time.time()
                    res, st, http = await self.fetch_suggestions_ex(
                        q, country, language, hc, "firefox", cp, uule=uule,
                        extra_params=dict(extra) if extra else None)
                    row = self._exp_row(q, res, st, http, t0)
                    row["cp"] = cp
                    row["label"] = label
                    row["extra_params"] = dict(extra) if extra else None
                    out["requests"].append(row)
                    fails = 0 if st in ("ok", "empty") else fails + 1
                    if fails >= EXPERIMENT_MAX_FAILS_IN_ROW:
                        out["stopped"] = f"{fails} сбоев подряд, последний статус {st}"
                        break
                    since += 1
                    if str(label).startswith("pair1_"):
                        continue                    # пара неразрывна: шум — только после pair2
                    if since < gap:
                        continue
                    since = 0
                    gap = random.randint(*HUMAN_NOISE_EVERY)
                    if not trends and trends_provider is not None:
                        trends = list(trends_provider() or [])     # тренды из основного прогона
                    if not trends:
                        out["noise_skipped"] += 1
                        continue
                    await asyncio.sleep(random.uniform(*HUMAN_PAUSE_SEC))
                    nq = trends[n_noise % len(trends)]
                    ref = HUMAN_NOISE_REFERERS[n_noise % len(HUMAN_NOISE_REFERERS)]
                    _res, nst, nhttp = await self.fetch_suggestions_ex(
                        nq, country, language, hc, "firefox", -1, uule=uule,
                        extra_headers={"Referer": ref})
                    out["noise"].append({"after_request": len(out["requests"]), "query": nq,
                                         "referer": ref, "status": nst, "http_status": nhttp})
                    n_noise += 1
                out["trends_for_noise"] = trends

            async with httpx.AsyncClient(proxy=proxy) as cc:
                sem = asyncio.Semaphore(STAGE_PER_IP_CONCURRENCY if SEQUENTIAL_AGENTS else 6)

                async def _ctrl(q: str, cp: int, label: str, extra: Optional[dict]) -> dict:
                    async with sem:
                        await asyncio.sleep(random.uniform(0.05, 0.15))
                        t0 = time.time()
                        res, st, http = await self.fetch_suggestions_ex(
                            q, country, language, cc, "firefox", cp, uule=uule,
                            extra_params=dict(extra) if extra else None)
                        row = self._exp_row(q, res, st, http, t0)
                        row["cp"] = cp
                        row["label"] = label
                        row["extra_params"] = dict(extra) if extra else None
                        return row

                # контроль — только по тем запросам, которые сессия успела отправить
                sent = [(r["query"], r["cp"], r["label"], r.get("extra_params")) for r in out["requests"]]
                out["control"] = list(await asyncio.gather(*[_ctrl(q, cp, lb, ex) for q, cp, lb, ex in sent]))
        except Exception as e:
            out["status"] = f"error:{type(e).__name__}"

        out["statuses"] = self._status_counts(out["requests"])
        out["control_statuses"] = self._status_counts(out["control"])
        out["vs_control"] = self._compare_runs(out["requests"], out["control"])
        return out

    # ── префиксная версия (для отката) ──
#     async def _run_human_session(self, seed_lower: str, country: str, language: str,
#                                  uule: Optional[str], proxy: Optional[str],
#                                  trends_provider=None) -> dict:
#         """
#         [PREFIX] «Человеческая сессия» префикса: запросы с одного IP, по одному, с паузами.
#           • одно соединение = один IP, один User-Agent, cookie сохраняются между запросами
#           • открытие сессии — пустой запрос (gws-wiz-serp, pq = сид): из его ответа берутся тренды дня
#           • запросы — generator.human_session_queries(сид), состав утверждён Andrew 06.12.2026 (до 56):
#               26 "L S" курсор после буквы · "S" курсор в начале · 10 "D S" курсор после цифры ·
#               13 "* OP S" курсор после звёздочки · 6 "OP  S" курсор между пробелами;
#             агент firefox, cp отправляется (в суффиксе cp не отправлялся: там он не нужен)
#           • пауза HUMAN_PAUSE_SEC между запросами
#           • каждые HUMAN_NOISE_EVERY запросов — шумовой запрос: тренд дня с Referer
#             youtube.com / facebook.com; его ответ не сохраняется
#           • контроль: те же запросы с ТОГО ЖЕ IP обычным способом (новое соединение без cookie,
#             без пауз и шума, одновременно столько запросов, сколько на IP шлёт основной прогон)
#         Шум берётся только из трендов, которые вернул сам Google; словаря нет.
#         """
#         plan = list(self.generator.human_session_queries(seed_lower))     # [(строка, cp, метка), …]
#         out: dict = {
#             "status": "ok", "planned": len(plan), "session_open": {}, "trends_for_noise": [],
#             "requests": [], "noise": [], "noise_skipped": 0, "control": [],
#         }
#         try:
#             async with httpx.AsyncClient(proxy=proxy) as hc:
#                 zp, st, http = await self.fetch_suggestions_ex(
#                     "", country, language, hc, "gws-wiz-serp", 0, uule=uule,
#                     extra_params={"pq": seed_lower, "xssi": "t"}, ua_family="firefox")
#                 trends = list(getattr(zp, "trends", None) or [])
#                 out["session_open"] = {"status": st, "http_status": http, "trends": len(trends)}

#                 gap = random.randint(*HUMAN_NOISE_EVERY)
#                 since = 0
#                 n_noise = 0
#                 fails = 0
#                 for q, cp, label in plan:
#                     await asyncio.sleep(random.uniform(*HUMAN_PAUSE_SEC))
#                     t0 = time.time()
#                     res, st, http = await self.fetch_suggestions_ex(
#                         q, country, language, hc, "firefox", cp, uule=uule)
#                     row = self._exp_row(q, res, st, http, t0)
#                     row["cp"] = cp
#                     row["label"] = label
#                     out["requests"].append(row)
#                     fails = 0 if st in ("ok", "empty") else fails + 1
#                     if fails >= EXPERIMENT_MAX_FAILS_IN_ROW:
#                         out["stopped"] = f"{fails} сбоев подряд, последний статус {st}"
#                         break
#                     since += 1
#                     if since < gap:
#                         continue
#                     since = 0
#                     gap = random.randint(*HUMAN_NOISE_EVERY)
#                     if not trends and trends_provider is not None:
#                         trends = list(trends_provider() or [])     # тренды из основного прогона
#                     if not trends:
#                         out["noise_skipped"] += 1
#                         continue
#                     await asyncio.sleep(random.uniform(*HUMAN_PAUSE_SEC))
#                     nq = trends[n_noise % len(trends)]
#                     ref = HUMAN_NOISE_REFERERS[n_noise % len(HUMAN_NOISE_REFERERS)]
#                     _res, nst, nhttp = await self.fetch_suggestions_ex(
#                         nq, country, language, hc, "firefox", -1, uule=uule,
#                         extra_headers={"Referer": ref})
#                     out["noise"].append({"after_request": len(out["requests"]), "query": nq,
#                                          "referer": ref, "status": nst, "http_status": nhttp})
#                     n_noise += 1
#                 out["trends_for_noise"] = trends

#             async with httpx.AsyncClient(proxy=proxy) as cc:
#                 sem = asyncio.Semaphore(STAGE_PER_IP_CONCURRENCY if SEQUENTIAL_AGENTS else 6)

#                 async def _ctrl(q: str, cp: int, label: str) -> dict:
#                     async with sem:
#                         await asyncio.sleep(random.uniform(0.05, 0.15))
#                         t0 = time.time()
#                         res, st, http = await self.fetch_suggestions_ex(
#                             q, country, language, cc, "firefox", cp, uule=uule)
#                         row = self._exp_row(q, res, st, http, t0)
#                         row["cp"] = cp
#                         row["label"] = label
#                         return row

#                 # контроль — только по тем запросам, которые сессия успела отправить
#                 sent = [(r["query"], r["cp"], r["label"]) for r in out["requests"]]
#                 out["control"] = list(await asyncio.gather(*[_ctrl(q, cp, lb) for q, cp, lb in sent]))
#         except Exception as e:
#             out["status"] = f"error:{type(e).__name__}"

#         out["statuses"] = self._status_counts(out["requests"])
#         out["control_statuses"] = self._status_counts(out["control"])
#         out["vs_control"] = self._compare_runs(out["requests"], out["control"])
#         return out

    async def _mobile_search_request(self, client, seed_lower: str, country: str, language: str,
                                     x_geo: str) -> dict:
        """Один переход на выдачу с телефона с заголовком X-Geo — как это делает Chrome на Android.
        Cookie, которые поставит Google, остаются в соединении для следующих запросов подсказок."""
        info: dict = {"status": "ok"}
        try:
            headers = self._headers_for(client, "chrome", language, country, ua_family="android",
                                        extra_headers={"X-Geo": x_geo})
            resp = await client.get("https://www.google.com/search",
                                    params={"q": seed_lower, "hl": language, "gl": country},
                                    headers=headers, timeout=15.0, follow_redirects=True)
            body = resp.text or ""
            host = str(getattr(getattr(resp, "url", None), "host", "") or "")
            info["http_status"] = resp.status_code
            info["final_host"] = host
            info["consent_page"] = "consent." in host
            try:
                info["cookies"] = sorted({c.name for c in client.cookies.jar})
            except Exception:
                info["cookies"] = []
            # Подпись внизу выдачи: "<место> - From your IP address" / "From your device"
            i = body.find("From your ")
            if i >= 0:
                snippet = re.sub(r"<[^>]+>", " ", body[max(0, i - 300): i + 40])
                info["location_footer"] = re.sub(r"\s+", " ", html.unescape(snippet)).strip()[-140:]
            else:
                info["location_footer"] = None
        except Exception as e:
            info["status"] = f"error:{type(e).__name__}"
        return info

    # async def _run_mobile_block(self, seed_lower: str, country: str, language: str,
    #                             proxy: Optional[str]) -> dict:
    async def _run_mobile_block(self, seed_lower: str, country: str, language: str,
                                proxy: Optional[str], live_gaps=None) -> dict:          # [INFIX] + live_gaps
        """
        [INFIX] «Мобильный блок» инфикса (решение Andrew 07.12.2026, 22:25): запросы — на каждое живое место
        "Lf a│ R"…"Lf z│ R" с курсором после буквы и "Lf │R" с курсором в месте вставки
        (generator.mobile_block_queries). Варианты, соединения, паузы и сравнения — как в префиксе (описание ниже).
        Нет живых мест — блок ничего не отправляет.

        [PREFIX] «Мобильный блок» префикса: один IP, варианты идут друг за другом, у каждого своё
        соединение (чистые cookie). Запросы в каждом варианте одни и те же: "a seed"…"z seed" с курсором
        после буквы и "seed" с курсором в начале (в суффиксе — "seed a"…"seed z" и "seed ", cp в конце).
        uule не отправляется.
          control_desktop          обычный агент chrome парсера — точка сравнения на этом IP
          phone                    client=chrome + параметры омнибокса телефона + User-Agent Android
          phone_xgeo_dublin        то же + заголовок X-Geo с координатами Дублина
          phone_xgeo_cork          то же + X-Geo с координатами Корка
          phone_search_chain_cork  один переход на выдачу с X-Geo Корка, затем перебор с теми же cookie
          mobile_web               client=mobile-gws-wiz-hp (страница google.com на телефоне) + User-Agent Android
        """
        # queries = [f"{seed_lower} {c}" for c in LETTER_SWEEP_EN] + [f"{seed_lower} "]
        # [PREFIX] (строка, cp)
        # queries = [(f"{c} {seed_lower}", 1) for c in LETTER_SWEEP_EN] + [(seed_lower, 0)]
        # [INFIX] (строка, cp, метка) — из карты, по живым местам
        queries = list(self.generator.mobile_block_queries(seed_lower, live_gaps))
        if not queries:
            return {"status": "skipped:no_live_gaps", "planned": 0, "geo_points": dict(MOBILE_GEO_POINTS),
                    "x_geo": {}, "variants": [], "live_gaps": sorted(live_gaps) if live_gaps is not None else None}
        xgeo = {name: build_x_geo(lat, lng) for name, (lat, lng) in MOBILE_GEO_POINTS.items()}
        phone = dict(MOBILE_PHONE_PARAMS)
        variants = [
            # id, client, семейство UA, параметры, заголовки, цепочка через выдачу
            ("control_desktop",         "chrome",            "chrome",  None,          None,                      False),
            ("phone",                   "chrome",            "android", phone,         None,                      False),
            ("phone_xgeo_dublin",       "chrome",            "android", phone,         {"X-Geo": xgeo["dublin"]}, False),
            ("phone_xgeo_cork",         "chrome",            "android", phone,         {"X-Geo": xgeo["cork"]},   False),
            ("phone_search_chain_cork", "chrome",            "android", phone,         None,                      True),
            ("mobile_web",              "mobile-gws-wiz-hp", "android", {"xssi": "t"}, None,                      False),
        ]
        # out: dict = {"status": "ok", "planned": len(queries) * len(variants),
        #              "geo_points": dict(MOBILE_GEO_POINTS), "x_geo": xgeo, "variants": []}
        out: dict = {"status": "ok", "planned": len(queries) * len(variants),
                     "geo_points": dict(MOBILE_GEO_POINTS), "x_geo": xgeo, "variants": [],
                     "live_gaps": sorted(live_gaps) if live_gaps is not None else None}      # [INFIX]
        for vid, gclient, family, params, hdrs, chain in variants:
            v: dict = {"id": vid, "status": "ok", "client": gclient, "ua_family": family,
                       "params": dict(params or {}), "headers": dict(hdrs or {}), "requests": []}
            try:
                async with httpx.AsyncClient(proxy=proxy) as mc:
                    if chain:
                        v["search_request"] = await self._mobile_search_request(
                            mc, seed_lower, country, language, xgeo["cork"])
                    fails = 0
                    # for q in queries:
                    # for q, cp in queries:                                  # [PREFIX]
                    for q, cp, _lb in queries:                             # [INFIX]
                        await asyncio.sleep(random.uniform(*MOBILE_PAUSE_SEC))
                        t0 = time.time()
                        res, st, http = await self.fetch_suggestions_ex(
                            # q, country, language, mc, gclient, len(q), uule=None,
                            q, country, language, mc, gclient, cp, uule=None,
                            extra_params=dict(params) if params else None,
                            ua_family=family, extra_headers=hdrs)
                        # v["requests"].append(self._exp_row(q, res, st, http, t0))
                        _row = self._exp_row(q, res, st, http, t0)
                        _row["cp"] = cp
                        _row["label"] = _lb                                # [INFIX]
                        v["requests"].append(_row)
                        fails = 0 if st in ("ok", "empty") else fails + 1
                        if fails >= EXPERIMENT_MAX_FAILS_IN_ROW:
                            v["stopped"] = f"{fails} сбоев подряд, последний статус {st}"
                            break
            except Exception as e:
                v["status"] = f"error:{type(e).__name__}"
            v["statuses"] = self._status_counts(v["requests"])
            out["variants"].append(v)

        by_id = {v["id"]: v for v in out["variants"]}
        for v in out["variants"]:
            if v["id"] != "control_desktop":
                v["vs_control"] = self._compare_runs(v["requests"], by_id["control_desktop"]["requests"])
            if v["id"] in ("phone_xgeo_dublin", "phone_xgeo_cork", "phone_search_chain_cork"):
                v["vs_phone"] = self._compare_runs(v["requests"], by_id["phone"]["requests"])
        return out

    @staticmethod
    def _finish_experiments(experiments: dict, map_keys: set) -> None:
        """После основного прогона: какие ключи блоков не дала вся карта целиком."""
        def _new(rows: List[dict]) -> List[str]:
            keys = set()
            for r in rows:
                keys.update(r["results"])
            return sorted(keys - map_keys)

        human = experiments.get("human")
        if isinstance(human, dict) and "requests" in human:
            human["new_vs_map"] = _new(human["requests"])
        mobile = experiments.get("mobile")
        if isinstance(mobile, dict):
            for v in mobile.get("variants", []):
                v["new_vs_map"] = _new(v["requests"])

    # ── v0.9: проверки перед прогоном ─────────────────────────────────────

    async def probe_pool(self, country: str = DEFAULT_COUNTRY, language: str = DEFAULT_LANGUAGE) -> dict:
        """
        Отошёл ли пул после блокировки: с каждого адреса по одному запросу клиентами gws-wiz и
        chrome-phone (на них блокировка была видна во втором прогоне). Адрес считается заблокированным,
        если хотя бы один из двух ответов — 403.
        → {"ips", "blocked": [метки], "errors": {метка: статус}, "ok": N, "statuses": {...}}
        """
        proxies: list = []
        if ProxyPool and hasattr(ProxyPool, "get_all_proxies"):
            proxies = list(dict.fromkeys(ProxyPool.get_all_proxies()))
        if not proxies:
            proxies = [os.getenv("GOOGLE_PROXY_URL") or None]
        labels = {p: f"ip{i + 1:02d}" for i, p in enumerate(proxies)}

        async def one(p):
            out = []
            try:
                async with httpx.AsyncClient(proxy=p) as c:
                    _r, st1, _h = await self.fetch_suggestions_ex(
                        PROBE_QUERY, country, language, c, "gws-wiz", -1,
                        extra_params=dict(EXTRA_AGENT_PARAMS.get("gws-wiz") or {}))
                    out.append(st1)
                    await asyncio.sleep(0.3)
                    _r, st2, _h = await self.fetch_suggestions_ex(
                        PROBE_QUERY, country, language, c, "chrome", len(PROBE_QUERY),
                        extra_params=dict(MOBILE_PHONE_PARAMS), ua_family="android")
                    out.append(st2)
            except Exception as e:  # noqa: BLE001
                out.append(f"error:{type(e).__name__}")
            return labels[p], out

        rows = await asyncio.gather(*[one(p) for p in proxies])
        blocked, errors, ok, statuses = [], {}, 0, {}
        for label, sts in rows:
            for st in sts:
                statuses[st] = statuses.get(st, 0) + 1
            if any(st == "http_403" for st in sts):
                blocked.append(label)
            elif any(st not in FAIL_OK_STATUSES for st in sts):
                errors[label] = next(st for st in sts if st not in FAIL_OK_STATUSES)
            else:
                ok += 1
        return {"ips": len(proxies), "blocked": sorted(blocked), "errors": errors, "ok": ok,
                "statuses": dict(sorted(statuses.items()))}

    async def probe_seed(self, seed: str, country: str = DEFAULT_COUNTRY, language: str = DEFAULT_LANGUAGE) -> dict:
        """Даёт ли сид подсказки: «сид» и «сид␣» клиентами firefox и chrome с одного адреса пула."""
        seed_lower = " ".join((seed or "").lower().split())
        proxies: list = []
        if ProxyPool and hasattr(ProxyPool, "get_all_proxies"):
            proxies = list(dict.fromkeys(ProxyPool.get_all_proxies()))
        if not proxies:
            proxies = [os.getenv("GOOGLE_PROXY_URL") or None]
        rows, total = [], 0
        for p in proxies[:3]:                     # до трёх адресов, если первый не отвечает
            rows, total, bad = [], 0, 0
            try:
                async with httpx.AsyncClient(proxy=p) as c:
                    for q in (seed_lower, seed_lower + " "):
                        for gc in ("firefox", "chrome"):
                            res, st, _h = await self.fetch_suggestions_ex(q, country, language, c, gc,
                                                                          -1 if gc == "firefox" else len(q))
                            n = len([r for r in (res or []) if r.strip().lower() != seed_lower])
                            rows.append({"query": q, "client": gc, "status": st, "suggestions": n})
                            total += n
                            bad += 0 if st in FAIL_OK_STATUSES else 1
                            await asyncio.sleep(0.3)
            except Exception as e:  # noqa: BLE001
                rows.append({"status": f"error:{type(e).__name__}"})
                bad = 4
            if bad < 4:
                break
        answered = any(r.get("status") in FAIL_OK_STATUSES for r in rows)
        return {"seed": seed_lower, "suggestions": total, "answered": answered, "alive": total > 0, "requests": rows}

    async def parse(self, seed: str, country: str = DEFAULT_COUNTRY, language: str = DEFAULT_LANGUAGE,
                    parallel_limit: int = 5, include_numbers: bool = False,
                    echelon: int = 0, google_client: str = "firefox",
                    cursor_position: int = None,
                    include_letters: bool = True,
                    city: str = None,
                    include_triggers: bool = True,
                    include_morph: bool = True,
                    include_base: bool = True,
                    include_experiments: bool = True,
                    include_human: bool = True,
                    include_mobile: bool = True,
                    include_extra_agents: bool = True,
                    extra_agents: Optional[tuple] = None,
                    progress: Optional[dict] = None,
                    stage_pause: Optional[tuple] = None,
                    abort_fail_share: Optional[float] = None,
                    exclude_ips: Optional[list] = None,
                    only_requests: Optional[list] = None,
                    # ip_pause: Optional[dict] = None) -> InfixParseResult:
                    # [INFIX] + include_trigrams, include_bigram_conn
                    ip_pause: Optional[dict] = None,
                    include_trigrams: bool = False,
                    # include_bigram_conn: bool = False) -> InfixParseResult:
                    include_bigram_conn: bool = False,
                    send_mode: Optional[str] = None,
                    send_prio: int = 0) -> InfixParseResult:
        """
        Main parse method.

        [INFIX]:
          include_trigrams     блок ITG — все триграммы в каждом живом месте (только пробный сид)
          include_bigram_conn  блок IBGC — «биграмма + связка» (только пробный сид)
          Порядок: проба мест вставки всеми агентами → карта по живым местам → блоки «человеческая
          сессия» и мобильный → агенты по очереди. Сид из одного слова — InfixSeedError.

        v0.4:
          include_experiments  блок ЭКСПЕРИМЕНТ карты (X_PQ, X_ZP, X_YEAR, X_JOIN) и биграммы (X_BG)
          include_human        блок «человеческая сессия» (отдельный IP, свой трейс)
          include_mobile       блок «мобильный» (отдельный IP, свой трейс)
          Все три работают только вместе с базовой картой: при include_base=False
          (проход «только MORPH») не запускаются.
        v0.5:
          include_extra_agents дополнительные агенты на всей карте прохода (по умолчанию EXTRA_AGENTS)
          extra_agents         свой список агентов вместо EXTRA_AGENTS
        v0.7:
          progress             словарь; парсер кладёт в него progress["snapshot"] — функцию,
                               возвращающую снимок идущего прогона
        v0.2 (31.12.2026):
          send_mode            "shared" — запросы идут через общую очередь parser/send_pool_en.py (по умолчанию),
                               "stages" — прежняя отправка этапами; для всех прогонов сразу — EN_SEND_MODE=stages
          send_prio            0 — прогон пользователя, 1 — исследование: идёт, только когда у пользователей пусто
          В общей очереди stage_pause и ip_pause не действуют: темп и счётчик адресов держит отправитель.

        Architecture:
        - A/B/C/D queries: run concurrently with semaphore
        - E queries: grouped by letter; all letters run in parallel,
          each letter's 14 queries are sequential (avoids Google rate limiting)
        """
        total_start = time.time()

        # ═══ DEBUG INSTRUMENTATION: per-request timing log ═══
        _req_log: list = []           # каждый запрос: t_start/t_end/client/struct/...
        _client_ids: dict = {}        # id(client_obj) -> "addon_chr_3" / "boevoy_chr_1"
        # ═════════════════════════════════════════════════════

        # [EN-ALL] region (кластеры символов UA/RU) в английской карте не используется
        # if country in ("ua", "by", "kz"):
        #     region = "ua"
        # elif country in ("ru",):
        #     region = "ru"
        # else:
        #     region = "ua"  # default to UA for non-RU markets
        region = country

        # uule: гео-таргетинг на уровне города
        # city=None → столица страны по умолчанию (Kyiv для ua, Moscow для ru, ...)
        # city="Lviv" → конкретный город из geo_uule.json
        # [EN-ALL] v0.2: Ирландия/Дублин по умолчанию; uule Дублина — стандартный формат
        # _uule = get_uule(country, city)
        city, _uule, _uule_canonical = _resolve_geo(country, city)
        _seed_lower = seed.lower().strip()

        # Step 1: Generate queries
        # analysis, all_queries = self.generator.generate(
        #     seed,
        #     include_numbers=include_numbers,
        #     include_letters=include_letters,
        #     region=region,
        #     include_triggers=include_triggers,
        #     include_morph=include_morph,
        #     include_base=include_base,
        #     include_experiments=include_experiments,
        # )
        # [PREFIX] у префиксной карты нет include_numbers и region (числовой блок есть всегда)
        # analysis, all_queries = self.generator.generate(
        #     seed,
        #     include_letters=include_letters,
        #     include_triggers=include_triggers,
        #     include_morph=include_morph,
        #     include_base=include_base,
        #     include_experiments=include_experiments,
        # )
        # analysis_summary = self.generator.summary(analysis, all_queries)
        # [INFIX] карта строится ПОСЛЕ пробы мест вставки (нужны номера живых мест) — в ветке этапов,
        # раздел «0. Проба». Здесь — только разбор сида и отказ, если мест вставки нет.
        analysis = self.generator.analyze_seed(seed)
        if not analysis.gaps:
            raise InfixSeedError(
                f"infix_parser_en: в сиде {analysis.seed!r} {analysis.word_count} слово — мест вставки нет. "
                f"Инфикс вставляет слова между словами сида; нужен сид из двух и более слов.")
        all_queries: List = []
        analysis_summary: Dict = {"seed": analysis.seed, "build": GENERATOR_BUILD,
                                  "word_count": analysis.word_count}
        analysis_summary["parser_build"] = PARSER_BUILD  # [EN-ALL] метка версии парсера в ответе

        # Step 2: Filter by echelon
        if echelon == 1:
            queries_to_send = [q for q in all_queries if q.priority == 1]
        elif echelon == 2:
            queries_to_send = [q for q in all_queries if q.priority == 2]
        else:
            queries_to_send = [q for q in all_queries if q.priority > 0]

        blocked_queries = [q for q in all_queries if q.priority == 0]

        # Step 3: Separate E / addon / other types
        e_queries_by_letter: Dict[str, List] = {}
        addon_sd_chr_queries: List = []              # SD addon chrome
        addon_sd_ff_queries: List = []               # SD addon firefox
        addon_sdl_chr_by_letter: Dict[str, List] = {}  # SDL addon chrome — по буквам
        addon_sdl_ff_by_letter: Dict[str, List] = {}   # SDL addon firefox — по буквам
        other_queries = []
        for q in queries_to_send:
            if q.suffix_type in ("E", "M_E"):   # v0.3: буквы морф-блока идут теми же треками
                letter = q.suffix_val
                if letter not in e_queries_by_letter:
                    e_queries_by_letter[letter] = []
                e_queries_by_letter[letter].append(q)
            elif getattr(q, 'is_new_research', False) and q.suffix_type == "SD":
                ag = getattr(q, 'agents', ('chrome',))
                if 'firefox' in ag:
                    addon_sd_ff_queries.append(q)
                else:
                    addon_sd_chr_queries.append(q)
            elif getattr(q, 'is_new_research', False) and q.suffix_type == "SDL":
                letter = q.suffix_val.split('_')[1] if '_' in q.suffix_val else q.suffix_val
                ag = getattr(q, 'agents', ('chrome',))
                if 'firefox' in ag:
                    if letter not in addon_sdl_ff_by_letter:
                        addon_sdl_ff_by_letter[letter] = []
                    addon_sdl_ff_by_letter[letter].append(q)
                else:
                    if letter not in addon_sdl_chr_by_letter:
                        addon_sdl_chr_by_letter[letter] = []
                    addon_sdl_chr_by_letter[letter].append(q)
            else:
                other_queries.append(q)

        # Step 4: Shared state (thread-safe via asyncio — single event loop)
        # all_keywords: keyword → {sources, weight, is_suffix_expanded}
        all_keywords: Dict[str, Dict] = {}
        trace_entries: List[InfixTraceEntry] = []
        # v0.4
        _kw_meta: Dict[str, dict] = {}       # ключ → {"types": set, "subtypes": set}
        _main_trends: List[str] = []         # тренды дня, встреченные в ответах (в ключи не идут)
        _bigram_info: dict = {"limit": None, "observed_max": None, "full_letters": [], "requests": 0}
        _experiments: dict = {}              # блоки «человеческая сессия» и «мобильный»
        # v0.7: снимок идущего прогона (для эндпоинта)
        _seq_info: dict = {}
        _progress_state: dict = {"stage": "prepare", "planned": None}
        # v0.9: темп и остановка по сбоям
        _pause_range = tuple(stage_pause) if stage_pause else STAGE_PAUSE_SEC
        if not isinstance(_pause_range, tuple):
            _pause_range = (float(_pause_range), float(_pause_range))
        # v0.12: своя пауза у отдельных адресов (метка ipNN → диапазон)
        _ip_pause: dict = {}
        for _k, _v in (ip_pause or {}).items():
            _ip_pause[str(_k)] = (tuple(float(x) for x in _v) if isinstance(_v, (list, tuple))
                                  else (float(_v), float(_v)))
        _fail_final = [0]                 # итоговых сбоев на этапах
        _abort: dict = {}                 # заполняется при остановке прогона
        # v0.14: "shared" — общая очередь (send_mode, иначе SEND_MODE); send_prio: 0 — прогон пользователя, 1 — исследование (после пользователей)
        _shared = bool(get_sender) and SEQUENTIAL_AGENTS and (send_mode or SEND_MODE) == "shared"

        def _snapshot() -> dict:
            return {
                "stage": _progress_state["stage"],
                "planned": _progress_state["planned"],
                "recorded": len(trace_entries),
                "keywords": len(all_keywords),
                "answers_429": sum(1 for r in _req_log if r.get("status") == "rate_limit"),
                "elapsed_s": round(time.time() - total_start, 1),
                "ips": _seq_info.get("ips"),
                "dead_ips": dict(_seq_info.get("dead_ips") or {}),
                "stages_done": list(_seq_info.get("stages") or []),
                "blocks_seconds": _seq_info.get("blocks_seconds"),
                "fails": _fail_final[0],            # v0.9
                "aborted": dict(_abort) if _abort else None,
                # [INFIX] итог пробы: живые и мёртвые места (None — проба ещё не закончена)
                "live_gaps": (_seq_info.get("probe") or {}).get("live_gaps"),
                "dead_gaps": (_seq_info.get("probe") or {}).get("dead_gaps"),
            }

        if progress is not None:
            progress["snapshot"] = _snapshot

        # Add blocked to trace
        for bq in blocked_queries:
            trace_entries.append(InfixTraceEntry(
                suffix_val=bq.suffix_val,
                suffix_label=bq.suffix_label,
                suffix_type=bq.suffix_type,
                priority=0,
                query_sent=bq.query,
                status=f"blocked:{bq.blocked_by}",
            ))

        # Допустимые одиночные буквы (предлоги/союзы)
        _ALLOWED_SINGLE_LETTERS = {"в", "с", "к", "у", "о", "а", "и", "б"}
        _BAD_SYMBOLS = set("-*|~%\\!:^@#$&+=[]{}()<>/?'\"")
        _seed_words = set(seed.lower().split())

        def _is_garbage_keyword(kw: str) -> bool:
            """Возвращает True если ключ содержит мусорные токены."""
            words = kw.split()
            for word in words:
                # слово целиком из спецсимволов (*, **, ***, -- и т.д.)
                if word and all(c in _BAD_SYMBOLS for c in word):
                    return True
                # одиночная буква не из допустимых
                if len(word) == 1 and word.isalpha() and word.lower() not in _ALLOWED_SINGLE_LETTERS:
                    return True
            # После слов сида должно быть хотя бы одно слово ≥4 букв
            tail = [w for w in words if w.lower() not in _seed_words]
            if tail and not any(len(w) >= 4 and w.isalpha() for w in tail):
                return True
            return False

        def _record_results(sq: "InfixQueryEN", results: List[str], elapsed_ms: float,
                            agent: str = "", client=None, status: Optional[str] = None,
                            http_status: Optional[int] = None):
            """Update shared state after fetch. Called from all code paths.
            [EN-ALL] v0.2: пишет агента, IP-слот, точный статус и ключ структуры."""
            # v0.4: метаданные Google приходят вместе со списком (см. _Suggestions)
            _meta = list(getattr(results, "meta", None) or [])
            _trends = list(getattr(results, "trends", None) or [])
            # results = results or []
            results = list(results or [])
            if len(_meta) != len(results):
                _meta = []
            if _trends:
                for _t in _trends:
                    if _t not in _main_trends:
                        _main_trends.append(_t)
            if status is None:
                status = "ok" if results else "empty"
            # cp_tag = _cp_tag(sq.query, sq.cp_override, _seed_lower)
            cp_tag = _q_cp_tag(sq)             # [INFIX] метка из поля cp_tag запроса
            family, structure = _structure_keys(sq, cp_tag)
            client_id = _client_ids.get(id(client), "") if client is not None else ""
            entry = InfixTraceEntry(
                suffix_val=sq.suffix_val,
                suffix_label=sq.suffix_label,
                suffix_type=sq.suffix_type,
                priority=sq.priority,
                query_sent=sq.query,
                cp_override=sq.cp_override,
                results_count=len(results),
                results=results,
                time_ms=round(elapsed_ms, 1),
                status=status,
                agent=agent,
                client_id=client_id,
                http_status=http_status,
                variant=sq.variant or "",
                family=family,
                structure=structure,
                cp_tag=cp_tag,
                meta=_meta,
                trends=_trends,
                # [INFIX] место вставки
                gap_index=getattr(sq, "gap_index", 0) or 0,
                gap_left=getattr(sq, "gap_left", "") or "",
                gap_right=getattr(sq, "gap_right", "") or "",
                gap_tags=getattr(sq, "gap_tags", None) or [],      # тот же список, что у запроса карты (не копия)
            )
            trace_entries.append(entry)

            source_info = {
                "suffix_type": sq.suffix_type,
                "suffix_val": sq.suffix_val,
                "suffix_label": sq.suffix_label,
                "priority": sq.priority,
                "agent": agent,
                "variant": sq.variant or "",
                "structure": structure,
                "cp": sq.cp_override,
                "cp_tag": cp_tag,
                "gap_index": getattr(sq, "gap_index", 0) or 0,       # [INFIX]
            }
            # v0.4: типы и подтипы Google по каждому ключу (объединение по всем ответам)
            for _i, kw in enumerate(results):
                if _meta:
                    _km = _kw_meta.setdefault(kw, {"types": set(), "subtypes": set()})
                    if _meta[_i][0]:
                        _km["types"].add(_meta[_i][0])
                    _km["subtypes"].update(_meta[_i][1] or [])
            for kw in results:
                # [EN-ALL] фильтр мусора отключён — пропускаем всё, что вернул Google.
                # Правила фильтра русские: одиночная буква вне списка в/с/к/у/о/а/и/б и
                # хвост без слова от 4 букв — на английском режут нормальные ключи.
                # if _is_garbage_keyword(kw):
                #     continue
                if kw not in all_keywords:
                    all_keywords[kw] = {
                        "sources": [],
                        "weight": 0,
                        "is_suffix_expanded": True,
                    }
                all_keywords[kw]["sources"].append(source_info)
                all_keywords[kw]["weight"] += 1

        # [EN-ALL] v0.2: запросы карты в том виде, как они уйдут: (агент, строка, cp).
        # Простой перебор «сид + буква/цифра» пропускает то, что уже есть в карте.
        def _sent_cp(sq):
            if sq.cp_override is not None:
                return sq.cp_override
            return -1 if cursor_position == -1 else None

        _planned_requests: set = set()
        for _q in queries_to_send:
            if getattr(_q, "client_override", None) or getattr(_q, "extra_params", None):
                continue   # v0.3: запросы с другим client/параметрами — не дубль простого перебора
            for _ag in (getattr(_q, "agents", None) or ("chrome", "firefox")):
                _planned_requests.add((_ag, _q.query, _sent_cp(_q)))
        _simple_skipped: List[str] = []

        def _simple_is_duplicate(agent: str, char: str) -> bool:
            if not include_base:
                return True    # v0.3: проход «только MORPH» — простой перебор исходного сида не нужен
            if (agent, f"{_seed_lower} {char}", -1) in _planned_requests:
                _simple_skipped.append(f"{agent}:{char}")
                return True
            return False

        # v0.5: план дополнительных агентов — вся карта прохода, каждый запрос один раз.
        # Запросы со своим client (youtube, gws-wiz-serp) агенту не принадлежат и не дублируются.
        _extra_agents: tuple = ()
        if include_extra_agents:
            _extra_agents = tuple(extra_agents) if extra_agents is not None else EXTRA_AGENTS
        _extra_plan: List = []
        if _extra_agents:
            _extra_seen: set = set()
            for _q in queries_to_send:
                if getattr(_q, "client_override", None):
                    continue
                _k = (_q.query, _sent_cp(_q), tuple(sorted((getattr(_q, "extra_params", None) or {}).items())))
                if _k in _extra_seen:
                    continue
                _extra_seen.add(_k)
                _extra_plan.append(_q)
            # [PREFIX] простой перебор «сид + буква/цифра» — запросы суффикса, в префиксе не отправляется
            # # простой перебор «сид + буква/цифра» — только то, чего в карте нет
            # if include_base:
            #     for _ch in list(LETTER_SWEEP_EN) + list("0123456789"):
            #         _sq = f"{_seed_lower} {_ch}"
            #         if (_sq, -1, ()) in _extra_seen:
            #             continue
            #         _extra_seen.add((_sq, -1, ()))
            #         _extra_plan.append(InfixQueryEN(
            #             query=_sq, suffix_val=_ch, suffix_label=f"simple_{_ch}",
            #             suffix_type="E_simple", priority=1, markers=["e_simple"], cp_override=-1,
            #         ))

        # Step 5a: Other queries (A/B/C/D) — concurrent with semaphore
        semaphore = asyncio.Semaphore(parallel_limit)

        # ═══ per-IP semaphore (создаются после клиентов, см. ниже) ═══
        _client_sems: dict = {}        # id(client_obj) -> asyncio.Semaphore(6)
        _PER_IP_CONCURRENCY = 6

        async def fetch_one_tracked(sq, client: httpx.AsyncClient, force_client: str = None,
                                    defer_fail: bool = False):
            """Fetch single query and record results. Per-IP semaphore protects IP from rate-limit.
            v0.6: возвращает статус запроса. defer_fail=True — ответ 429 / ошибка сети в трейс
            не пишется (запрос будет отправлен заново с другого адреса), только в request_log."""
            if sq.cp_override is not None:
                cp = sq.cp_override
            elif cursor_position == -1:
                cp = -1
            else:
                cp = None

            # v0.3: запрос может требовать свой client= (client_yt) и доп. параметры (ds_it)
            # gc = force_client or google_client
            gc = getattr(sq, "client_override", None) or force_client or google_client
            _extra = getattr(sq, "extra_params", None)
            # v0.5: параметры, которые агент отправляет всегда (chrome-omni, gws-wiz)
            _agent_params = EXTRA_AGENT_PARAMS.get(gc)
            if _agent_params:
                _extra = {**_agent_params, **(_extra or {})}
            sem = _client_sems.get(id(client))

            async def _do_fetch():
                t0 = time.time()
                # results, _st, _http = await self.fetch_suggestions_ex(sq.query, country, language, client, gc, cp, uule=_uule, extra_params=_extra)
                # v0.8: метка агента (gc) и то, что уходит в запросе, могут различаться (chrome-phone)
                _wire_client, _wire_ua = EXTRA_AGENT_WIRE.get(gc, (gc, None))
                results, _st, _http = await self.fetch_suggestions_ex(sq.query, country, language, client, _wire_client, cp, uule=_uule, extra_params=_extra, ua_family=_wire_ua)
                elapsed = (time.time() - t0) * 1000
                # _record_results(sq, results, elapsed, agent=gc, client=client, status=_st, http_status=_http)
                # _deferred = defer_fail and (_st == "rate_limit" or _st.startswith("error:"))
                _deferred = defer_fail and (_st == "rate_limit" or _st.startswith("error:")
                                            or _st in RETRYABLE_HTTP)          # v0.11
                if not _deferred:
                    _record_results(sq, results, elapsed, agent=gc, client=client, status=_st, http_status=_http)
                try:
                    _req_log.append({
                        "deferred": _deferred,
                        "status": _st,
                        "http_status": _http,
                        "t_start": round(t0 - total_start, 4),
                        "t_end":   round(t0 - total_start + elapsed/1000.0, 4),
                        "elapsed_ms": round(elapsed, 1),
                        "client_id": _client_ids.get(id(client), f"unk_{id(client) & 0xFFFF:04x}"),
                        "agent": gc,
                        "suffix_type": sq.suffix_type,
                        "suffix_label": sq.suffix_label,
                        "variant": sq.variant or "",
                        "query": sq.query,
                        "cp": cp,
                        "is_addon": bool(getattr(sq, "is_new_research", False)),
                        "n_results": len(results) if results else 0,
                    })
                except Exception:
                    pass
                return _st

            if sem is not None:
                async with sem:
                    # await _do_fetch()
                    return await _do_fetch()
            else:
                # await _do_fetch()
                return await _do_fetch()

        # async def fetch_one_firefox(sq, client: httpx.AsyncClient):
        #     """Firefox pass for E — same query, firefox agent, cp not sent."""
        #     # ОТКЛЮЧЕНО для лайт-серча (только Chrome)
        #     from dataclasses import replace as dc_replace
        #     sq_ff = dc_replace(
        #         sq,
        #         suffix_label=sq.suffix_label + "_ff",
        #         suffix_type="E_ff",
        #         cp_override=-1,
        #     )
        #     t0 = time.time()
        #     results = await self.fetch_suggestions(sq.query, country, language, client, "firefox", -1)
        #     elapsed = (time.time() - t0) * 1000
        #     _record_results(sq_ff, results, elapsed)

        # Step 5d: E_simple — алфавитный перебор через Chrome без cp
        # Отсортирован по частотности: высокочастотные первыми — Novelty Threshold
        # срабатывает на хвосте (щ/э/ю/я), а не в середине.
        # ALPHABET = list("ксрпмнадтбвгзеиёжлоуфхцчшйщэюя")
        ALPHABET = list(LETTER_SWEEP_EN)  # [EN-ALL] a–z, 26 букв

        async def run_e_simple(clients: list, sems: list):
            """FF E_simple: буквы распределены по FF клиентам через shared sems.
            Один Semaphore(5) на клиент — суммарно с ABCD не превышает 5 req/IP.
            [P0-FF-ALLOW] Только 27 букв с FF-exclusive ключами."""
            # [EN-ALL] все буквы алфавита
            # FF_E_SIMPLE_LETTERS = set("агдежзиклмнопрстуфхцчшщэюяё")
            # letters = [c for c in ALPHABET if c in FF_E_SIMPLE_LETTERS]
            letters = list(ALPHABET)

            async def fetch_simple_char(char: str, idx: int):
                if _simple_is_duplicate("firefox", char):
                    return
                slot = idx % len(clients)
                async with sems[slot]:
                    await asyncio.sleep(random.uniform(0.05, 0.15))
                    q = f"{seed} {char}"
                    sq_simple = InfixQueryEN(
                        query=q, suffix_val=char, suffix_label=f"simple_{char}",
                        suffix_type="E_simple", priority=1, markers=["e_simple"], cp_override=-1,
                    )
                    t0 = time.time()
                    results, _st, _http = await self.fetch_suggestions_ex(q, country, language, clients[slot], "firefox", -1, uule=_uule)
                    elapsed = (time.time() - t0) * 1000
                    _record_results(sq_simple, results, elapsed, agent="firefox", client=clients[slot], status=_st, http_status=_http)

            await asyncio.gather(*[fetch_simple_char(c, i) for i, c in enumerate(letters)])

        async def fetch_with_semaphore(sq, client):
            async with semaphore:
                await asyncio.sleep(0.3)
                await fetch_one_tracked(sq, client)

        # Структуры с 97-100% дублями на 5 сидах — убраны из Chrome E (6 шт)
        # hyp_wcL нестабилен в E_ff (66-84% уникальных) — оставляем в Firefox
        # П0: безопасные удаления (100% дублей + 0 GT-эксклюзивов на 4 датасетах)
        # Остаются активными: plain, trail, sandwich, wcB_cpMid
        # [EN-ALL] Chrome отправляет все структуры Type E
        # CHROME_E_SKIP = {
        #     'L_col', 'hyp_B_trail', 'hyp_Lwc', 'hyp_wcL',
        #     'Lwc_cpBL', 'L_hyp', 'col_B_trail', 'plain_nocp', 'Lwc_cpAL',
        # }
        CHROME_E_SKIP: set = set()
        # [P0-FF-ALLOW] Точный allowlist пар (буква, вариант) из all_70 GT анализа (4 датасета).
        # 12 E structured запросов вместо (5 вариантов × 26 букв = 130).
        # НЕ удалять — при добавлении Chrome агента или новых датасетов пересматривать.
        # [EN-ALL] allowlist отключён — Firefox отправляет все пары (буква, структура),
        # см. run_e_ff_parallel ниже.
        # FF_E_STRUCT_ALLOW = {
        #     ("а", "wcB_cpMid"), ("б", "col_B_trail"), ("б", "trail"),
        #     ("з", "wcB_cpMid"), ("к", "trail"),       ("н", "wcB_cpMid"),
        #     ("о", "trail"),     ("у", "Lwc_cpAL"),    ("у", "col_B_trail"),
        #     ("у", "trail"),     ("ф", "plain_nocp"),  ("э", "wcB_cpMid"),
        # }

        # Novelty Threshold — параметры
        # E_simple per-letter threshold:
        # если E_simple для буквы вернул < N результатов — E_chrome для неё бесполезен
        E_SIMPLE_MIN_RESULTS = 10  # П1: было 3

        # Fingerprint novelty threshold для батчей:
        # если батч из 5 букв принёс < N новых интентов — дальше не идём
        E_NOVELTY_BATCH = 5
        E_NOVELTY_MIN_NEW = 2

        async def fetch_e_chrome_one(sq: "InfixQueryEN", client: httpx.AsyncClient):
            """FF E structured — только пары из FF_E_STRUCT_ALLOW (12 запросов).
            Phase 2 стартует после ABCD → sems свободны, semaphore не нужен.
            """
            # [EN-ALL] allowlist отключён
            # if (sq.suffix_val, sq.variant) not in FF_E_STRUCT_ALLOW:
            #     return
            await asyncio.sleep(random.uniform(0.1, 0.3))
            await fetch_one_tracked(sq, client, force_client="firefox")

        # Step 5b2: E chrome с per-letter skip + fingerprint novelty threshold
        async def run_e_chrome_with_novelty(client: httpx.AsyncClient):
            """FF E structured с novelty threshold.
            Phase 2 — ABCD уже завершён, semaphore не нужен.
            """

            # Debug: что лежит в e_queries_by_letter и trace_entries
            e_simple_in_trace = [t for t in trace_entries if t.suffix_type == "E_simple"]
            print(
                f"[Phase2Start] seed={seed!r} "
                f"e_queries_by_letter keys={list(e_queries_by_letter.keys())[:5]}... "
                f"total={len(e_queries_by_letter)} "
                f"e_simple_in_trace={len(e_simple_in_trace)} "
                f"morph_available={self.morph is not None}"
            )
            # Строим карту: буква → кол-во результатов E_simple
            e_simple_counts: Dict[str, int] = {}
            for t in trace_entries:
                if t.suffix_type == "E_simple" and t.suffix_val:
                    e_simple_counts[t.suffix_val] = t.results_count

            letters = list(e_queries_by_letter.keys())
            skipped_simple = []
            active_letters = []

            # Per-letter skip: убираем буквы где E_simple дал < 3 результатов
            for L in letters:
                if e_simple_counts.get(L, 0) < E_SIMPLE_MIN_RESULTS:
                    skipped_simple.append(L)
                else:
                    active_letters.append(L)

            if skipped_simple:
                print(
                    f"[PerLetterSkip] seed={seed!r} "
                    f"skipped {len(skipped_simple)}/{len(letters)} letters "
                    f"(E_simple < {E_SIMPLE_MIN_RESULTS}): {skipped_simple}"
                )

            # Fingerprint novelty: батчи по 5 букв
            # Каждый батч — до 70 запросов через семафор Semaphore(3)
            # Запросы идут плавно, novelty check видит реальные результаты
            # Леммы сида для исключения из fingerprint
            if self.morph:
                seed_lemmas = {self.morph.parse(w)[0].normal_form
                               for w in re.findall(r'[а-яёa-z0-9]+', seed.lower())}
            else:
                seed_lemmas = set(seed.lower().split())

            def current_fps():
                return {self.get_intent_fingerprint(kw, seed_lemmas) for kw in all_keywords.keys()}

            for batch_start in range(0, len(active_letters), E_NOVELTY_BATCH):
                batch = active_letters[batch_start:batch_start + E_NOVELTY_BATCH]

                fps_before = current_fps()

                # Собираем все запросы батча и запускаем через семафор
                tasks = []
                for L in batch:
                    for sq in e_queries_by_letter.get(L, []):
                        tasks.append(fetch_e_chrome_one(sq, client))
                await asyncio.gather(*tasks)

                new_intents = len(current_fps() - fps_before)

                print(
                    f"[NoveltyCheck] seed={seed!r} batch={batch} "
                    f"new_intents={new_intents}"
                )

                if new_intents < E_NOVELTY_MIN_NEW:
                    skipped = active_letters[batch_start + E_NOVELTY_BATCH:]
                    print(
                        f"[NoveltyThreshold] seed={seed!r} "
                        f"stopped after {batch_start + E_NOVELTY_BATCH}/{len(active_letters)} active letters, "
                        f"skipped={skipped}"
                    )
                    break

        # Step 5c: E firefox — ОТКЛЮЧЕНО для лайт-серча
        # async def run_letter_firefox(letter_queries: List, client: httpx.AsyncClient):
        #     for sq in letter_queries:
        #         if sq.variant in FF_E_SKIP:
        #             continue
        #         await asyncio.sleep(0.3)
        #         await fetch_one_firefox(sq, client)

        # ── Chrome E structured: letter-parallel + intra-track parallel via per-IP sem ─────
        async def run_e_chr_letter(letter: str, queries: list, client: httpx.AsyncClient):
            """Chrome E буквенный трек. Запросы внутри буквы летят параллельно через per-IP semaphore(6)."""
            await asyncio.sleep(random.uniform(0, 0.3))  # mild jitter
            # Filter queries before gathering
            valid_qs = []
            for sq in queries:
                if "chrome" not in (getattr(sq, "agents", None) or ("chrome",)):
                    continue   # v0.3: запрос не для Chrome
                if sq.variant in CHROME_E_SKIP:
                    continue
                letter_skip = CHROME_E_LETTER_SKIP.get(sq.suffix_val, set())
                if sq.variant in letter_skip:
                    continue
                valid_qs.append(sq)
            await asyncio.gather(*(
                fetch_one_tracked(sq, client, force_client="chrome") for sq in valid_qs
            ))

        async def run_e_chr_parallel(clients: list):
            """Chrome E: все буквы параллельно, round-robin по 3 Chrome IP.
            26 букв / 3 IP = ~9 букв/IP с jitter → пиковая нагрузка ~3 req/IP.
            """
            letters = list(e_queries_by_letter.items())
            tasks = [run_e_chr_letter(L, qs, clients[i % len(clients)])
                     for i, (L, qs) in enumerate(letters)]
            await asyncio.gather(*tasks)

        # ── Addon SD/SDL: letter-parallel + intra-track parallel ─────────────
        async def run_addon_letter(letter: str, queries: list, client: httpx.AsyncClient, agent: str = "chrome"):
            """SDL addon трек: запросы внутри буквы летят параллельно через per-IP semaphore(6)."""
            await asyncio.sleep(random.uniform(0, 0.3))  # mild jitter для разнесения старта
            await asyncio.gather(*(
                fetch_one_tracked(sq, client, force_client=agent) for sq in queries
            ))

        async def run_addon_sd_letter(struct_name: str, queries: list, client: httpx.AsyncClient, agent: str = "chrome"):
            """SD addon трек: запросы параллельно через per-IP semaphore."""
            await asyncio.sleep(random.uniform(0, 0.3))
            await asyncio.gather(*(
                fetch_one_tracked(sq, client, force_client=agent) for sq in queries
            ))

        async def run_addon_chr_parallel(clients: list):
            """Addon Chrome: SDL буквы (plain+wcR) + SD типы параллельно."""
            tasks = []
            for i, (L, qs) in enumerate(addon_sdl_chr_by_letter.items()):
                tasks.append(run_addon_letter(L, qs, clients[i % len(clients)], agent="chrome"))
            sd_by_struct: Dict[str, list] = {}
            for sq in addon_sd_chr_queries:
                v = sq.variant or 'other'
                if v not in sd_by_struct: sd_by_struct[v] = []
                sd_by_struct[v].append(sq)
            for i, (struct_name, qs) in enumerate(sd_by_struct.items()):
                tasks.append(run_addon_sd_letter(struct_name, qs, clients[i % len(clients)], agent="chrome"))
            await asyncio.gather(*tasks)

        async def run_addon_ff(clients: list):
            """Addon Firefox: SDL буквы (plain+wcR) + SD типы параллельно."""
            if not addon_sdl_ff_by_letter and not addon_sd_ff_queries:
                return
            tasks = []
            for i, (L, qs) in enumerate(addon_sdl_ff_by_letter.items()):
                tasks.append(run_addon_letter(L, qs, clients[i % len(clients)], agent="firefox"))
            sd_by_struct: Dict[str, list] = {}
            for sq in addon_sd_ff_queries:
                v = sq.variant or 'other'
                if v not in sd_by_struct: sd_by_struct[v] = []
                sd_by_struct[v].append(sq)
            for i, (struct_name, qs) in enumerate(sd_by_struct.items()):
                tasks.append(run_addon_sd_letter(struct_name, qs, clients[i % len(clients)], agent="firefox"))
            await asyncio.gather(*tasks)

        # ── E_simple Chrome ───────────────────────────────────────────────
        async def run_e_simple_chrome(clients: list, sems: list):
            """Chrome E_simple: буквы + цифры 0-9 параллельно через shared sems.
            Цифры всегда включены (находят ключи типа "ремонт пылесосов в радиусе 800 м").
            """
            letters = [c for c in ALPHABET if c in CHROME_E_SIMPLE_LETTERS]
            digits = list("0123456789")
            chars = letters + digits  # 9 букв + 10 цифр = 19 запросов

            async def fetch_chr_char(char: str, idx: int):
                if _simple_is_duplicate("chrome", char):
                    return
                slot = idx % len(clients)
                async with sems[slot]:
                    await asyncio.sleep(random.uniform(0.05, 0.15))
                    q = f"{seed} {char}"
                    sq_chr = InfixQueryEN(
                        query=q, suffix_val=char, suffix_label=f"simple_{char}_chr",
                        suffix_type="E_simple_chr", priority=1, markers=["e_simple_chr"], cp_override=-1,
                    )
                    t0 = time.time()
                    results, _st, _http = await self.fetch_suggestions_ex(q, country, language, clients[slot], "chrome", -1, uule=_uule)
                    elapsed = (time.time() - t0) * 1000
                    _record_results(sq_chr, results, elapsed, agent="chrome", client=clients[slot], status=_st, http_status=_http)

            await asyncio.gather(*[fetch_chr_char(c, i) for i, c in enumerate(chars)])

        # ── Agent runners ─────────────────────────────────────────────────
        # 4 Chrome IP × Semaphore(6) = 24 concurrent Chrome ABCD
        # 2 FF IP    × Semaphore(6) = 12 concurrent FF ABCD
        chr_sems = [asyncio.Semaphore(_PER_IP_CONCURRENCY) for _ in range(4)]
        ff_sems  = [asyncio.Semaphore(_PER_IP_CONCURRENCY) for _ in range(2)]

        async def fetch_chr_abcd(sq: "InfixQueryEN", idx: int, clients: list):
            """Chrome A/B/C/D — round-robin по 4 IP, Semaphore(6) каждый."""
            if sq.suffix_label in CHROME_BCD_SKIP:
                return
            # Пропускаем если запрос явно не для Chrome (addon-маршрутизация)
            if hasattr(sq, 'agents') and sq.agents and 'chrome' not in sq.agents:
                return
            slot = idx % 4
            async with chr_sems[slot]:
                await asyncio.sleep(0.15)
                await fetch_one_tracked(sq, clients[slot], force_client="chrome")

        async def fetch_ff_abcd(sq: "InfixQueryEN", idx: int, clients: list):
            """Firefox A/B/C/D — round-robin по 2 IP, Semaphore(5) каждый."""
            if sq.suffix_label in FF_BCD_SKIP_VARIANTS:
                return
            # Пропускаем если запрос явно не для Firefox (addon-маршрутизация)
            if hasattr(sq, 'agents') and sq.agents and 'firefox' not in sq.agents:
                return
            slot = idx % 2
            async with ff_sems[slot]:
                await asyncio.sleep(0.15)
                await fetch_one_tracked(sq, clients[slot], force_client="firefox")

        async def run_chrome(clients: list, sems: list):
            """Chrome agent: ABCD + E_simple + E structured — все параллельно."""
            tasks = [fetch_chr_abcd(sq, i, clients) for i, sq in enumerate(other_queries)]
            tasks.append(run_e_simple_chrome(clients, sems))
            tasks.append(run_e_chr_parallel(clients))
            await asyncio.gather(*tasks)

        # [EN-ALL] Firefox E structured: все буквы и все структуры, round-robin по Firefox IP.
        # Зеркало run_e_chr_letter / run_e_chr_parallel. Per-letter skip и Novelty Threshold
        # (run_e_chrome_with_novelty) не применяются — функция выше оставлена для отката.
        async def run_e_ff_letter(letter: str, queries: list, client: httpx.AsyncClient):
            await asyncio.sleep(random.uniform(0, 0.3))  # mild jitter
            await asyncio.gather(*(
                fetch_one_tracked(sq, client, force_client="firefox") for sq in queries
                if "firefox" in (getattr(sq, "agents", None) or ("firefox",))   # v0.3: запрос не для Firefox — пропуск
            ))

        async def run_e_ff_parallel(clients: list):
            letters = list(e_queries_by_letter.items())
            tasks = [run_e_ff_letter(L, qs, clients[i % len(clients)])
                     for i, (L, qs) in enumerate(letters)]
            await asyncio.gather(*tasks)

        # v0.4: биграммы "seed xy". Вторая буква перебирается только там, где первая
        # ("seed x", агент firefox) вернула полный лимит клиента — значит, список обрезан.
        # Лимит: FIREFOX_SUGGEST_LIMIT либо больше, если в обычных ответах firefox этого прогона встретилось больше.
        # Один агент (firefox), одна структура, cp не отправляется — как у простого перебора.
        async def run_bigrams(clients: list):
            ff_ok = [t for t in trace_entries
                     if t.agent == "firefox" and t.status == "ok"
                     and not t.suffix_type.startswith(("M_", "X_"))]
            if not ff_ok:
                return
            # limit = max(t.results_count for t in ff_ok)
            observed = max(t.results_count for t in ff_ok)
            limit = max(observed, FIREFOX_SUGGEST_LIMIT)
            _bigram_info["observed_max"] = observed
            first: Dict[str, int] = {}
            for t in ff_ok:
                if t.suffix_type in ("E_simple", "E"):
                    k = t.query_sent.lower()
                    first[k] = max(first.get(k, 0), t.results_count)
            full = [c for c in ALPHABET if first.get(f"{_seed_lower} {c}", 0) >= limit]
            sqs = [InfixQueryEN(
                       query=f"{_seed_lower} {x}{y}", suffix_val=f"{x}{y}", suffix_label=f"bg_{x}{y}",
                       suffix_type="X_BG", priority=1, markers=["experiment", "bigram"],
                       cp_override=-1, variant="bigram", agents=("firefox",))
                   for x in full for y in ALPHABET]
            _bigram_info.update(limit=limit, full_letters=sorted(full), requests=len(sqs))

            async def fetch_bg(sq: "InfixQueryEN", idx: int):
                slot = idx % len(clients)
                async with ff_sems[slot]:
                    await asyncio.sleep(0.15)
                    await fetch_one_tracked(sq, clients[slot], force_client="firefox")

            await asyncio.gather(*[fetch_bg(sq, i) for i, sq in enumerate(sqs)])

        async def run_firefox(clients: list, sems: list):
            """Firefox agent: A/B/C/D + E_simple, затем E structured (все структуры)."""
            phase1 = [fetch_ff_abcd(sq, i, clients) for i, sq in enumerate(other_queries)]
            phase1.append(run_e_simple(clients, sems))
            await asyncio.gather(*phase1)
            try:
                # [EN-ALL]
                # await run_e_chrome_with_novelty(clients[0])
                await run_e_ff_parallel(clients)
            except Exception as e:
                print(f"[FirefoxE Error] seed={seed!r}: {e!r}")
            # v0.4: биграммы — после простого перебора и буквенных структур
            if include_experiments and include_base:
                try:
                    await run_bigrams(clients)
                except Exception as e:
                    print(f"[Bigram Error] seed={seed!r}: {e!r}")

        async def run_google(chr_clients: list, ff_clients: list):
            """Dual-agent: Chrome (3 IP) + Firefox (2 IP) параллельно."""
            await asyncio.gather(
                run_chrome(chr_clients, chr_sems),
                run_firefox(ff_clients, ff_sems),
            )

        async def run_yandex(client: httpx.AsyncClient):
            ya_sem = asyncio.Semaphore(5)

            async def fetch_ya(sq_orig, suffix_type, suffix_label):
                async with ya_sem:
                    await asyncio.sleep(0.1)
                    sq_ya = InfixQueryEN(
                        query=sq_orig.query, suffix_val=sq_orig.suffix_val,
                        suffix_label=suffix_label, suffix_type=suffix_type,
                        priority=sq_orig.priority, markers=sq_orig.markers, cp_override=-1,
                    )
                    results = await self.fetch_suggestions_yandex(sq_orig.query, language, client)
                    _record_results(sq_ya, results, 0)

            ya_tasks = []
            for sq in other_queries:
                if sq.suffix_type not in ("B", "C", "D"):
                    continue
                ya_tasks.append(fetch_ya(sq, sq.suffix_type + "_ya", sq.suffix_label + "_ya"))

            for char in ALPHABET:
                q = f"{seed} {char}"
                sq_char = InfixQueryEN(
                    query=q, suffix_val=char,
                    suffix_label=f"simple_{char}",
                    suffix_type="E_simple", priority=1,
                    markers=[], cp_override=-1,
                )
                ya_tasks.append(fetch_ya(sq_char, "E_simple_ya", f"simple_{char}_ya"))

            await asyncio.gather(*ya_tasks)

        async def run_bing(client: httpx.AsyncClient):
            if language == "ru":
                return  # Bing returns 0 results for Russian queries on all tested seeds
            bi_sem = asyncio.Semaphore(5)

            async def fetch_bi(sq_orig, suffix_type, suffix_label):
                async with bi_sem:
                    await asyncio.sleep(0.1)
                    sq_bi = InfixQueryEN(
                        query=sq_orig.query, suffix_val=sq_orig.suffix_val,
                        suffix_label=suffix_label, suffix_type=suffix_type,
                        priority=sq_orig.priority, markers=sq_orig.markers, cp_override=-1,
                    )
                    results = await self.fetch_suggestions_bing(sq_orig.query, language, country, client)
                    _record_results(sq_bi, results, 0)

            bi_tasks = []
            for sq in other_queries:
                if sq.suffix_type not in ("B", "C", "D"):
                    continue
                bi_tasks.append(fetch_bi(sq, sq.suffix_type + "_bi", sq.suffix_label + "_bi"))

            for char in ALPHABET:
                q = f"{seed} {char}"
                sq_char = InfixQueryEN(
                    query=q, suffix_val=char,
                    suffix_label=f"simple_{char}",
                    suffix_type="E_simple", priority=1,
                    markers=[], cp_override=-1,
                )
                bi_tasks.append(fetch_bi(sq_char, "E_simple_bi", f"simple_{char}_bi"))

            await asyncio.gather(*bi_tasks)

        # _seq_info: dict = {}      # v0.7: объявлен выше, рядом со снимком прогона
        # v0.6: SEQUENTIAL_AGENTS = False — раскладка v0.5 (ниже, без изменений, только сдвинута на отступ)
        if not SEQUENTIAL_AGENTS:
            # [PREFIX] раскладка по ролям отправляет суффиксный простой перебор и биграммы — для префикса не перенесена
            # raise RuntimeError("prefix_parser_en: SEQUENTIAL_AGENTS = False не поддерживается")
            # [INFIX] и для инфикса: проба и карта по живым местам сделаны только в ветке этапов
            raise RuntimeError("infix_parser_en: SEQUENTIAL_AGENTS = False не поддерживается")
            # Прокси из ProxyPool — 4 Chrome IP + 2 FF IP для boevoy (6 IP всего).
            # В v2 proxy_pool это разделено на 2 отдельные роли.
            # Fallback: GOOGLE_PROXY_URL из env (один IP для всех).
            if ProxyPool:
                chr_proxies = [ProxyPool.get("suffix_boevoy_chrome") for _ in range(4)]
                ff_proxies  = [ProxyPool.get("suffix_boevoy_firefox") for _ in range(2)]
                proxies = chr_proxies + ff_proxies
            else:
                _fb = os.getenv("GOOGLE_PROXY_URL") or None
                proxies = [_fb] * 6

            proxy_chr1, proxy_chr2, proxy_chr3, proxy_chr4 = proxies[0], proxies[1], proxies[2], proxies[3]
            proxy_ff1,  proxy_ff2                          = proxies[4], proxies[5]

            # Addon-клиенты: 2 Chrome + 2 FF в бета-архитектуре (v2 proxy_pool).
            # Раньше было 4 Chrome — урезано до 2 для влезания в 25-IP батч:
            # suffix 10 (4 boevoy chr + 2 boevoy ff + 2 addon chr + 2 addon ff) + infix 10 + prefix 5 = 25
            _N_ADDON_CHR_CLIENTS = 2
            _N_ADDON_FF_CLIENTS  = 2
            if ProxyPool:
                _addon_chr_proxies = [ProxyPool.get("suffix_addon_chrome") for _ in range(_N_ADDON_CHR_CLIENTS)]
                _addon_ff_proxies  = [ProxyPool.get("suffix_addon_firefox") for _ in range(_N_ADDON_FF_CLIENTS)]
            else:
                _fb = os.getenv("GOOGLE_PROXY_URL") or None
                _addon_chr_proxies = [_fb] * _N_ADDON_CHR_CLIENTS
                _addon_ff_proxies  = [_fb] * _N_ADDON_FF_CLIENTS

            # v0.4: по одному отдельному IP на блок «человеческая сессия» и на «мобильный»
            if ProxyPool:
                _human_proxy  = ProxyPool.get(EXPERIMENT_PROXY_ROLE) if (include_human and include_base) else None
                _mobile_proxy = ProxyPool.get(EXPERIMENT_PROXY_ROLE) if (include_mobile and include_base) else None
            else:
                _human_proxy = _mobile_proxy = os.getenv("GOOGLE_PROXY_URL") or None

            # v0.5: IP дополнительных агентов — по EXTRA_AGENT_IPS на агента
            _extra_proxies: Dict[str, list] = {}
            if _extra_agents:
                if ProxyPool:
                    _xpool = []
                    for _role, _n in EXTRA_AGENT_PROXY_ROLES:
                        _xpool += [ProxyPool.get(_role) for _ in range(_n)]
                else:
                    _xpool = [os.getenv("GOOGLE_PROXY_URL") or None]
                for _i, _ag in enumerate(_extra_agents):
                    _extra_proxies[_ag] = [_xpool[(_i * EXTRA_AGENT_IPS + _j) % len(_xpool)]
                                           for _j in range(EXTRA_AGENT_IPS)]

            async def run_extra_agent(agent: str, clients: list):
                """Вся карта прохода одним агентом: round-robin по его IP, до 6 запросов на IP одновременно."""
                sems = [asyncio.Semaphore(_PER_IP_CONCURRENCY) for _ in clients]

                async def fetch_extra(sq: "InfixQueryEN", idx: int):
                    slot = idx % len(clients)
                    async with sems[slot]:
                        await asyncio.sleep(0.15)
                        await fetch_one_tracked(sq, clients[slot], force_client=agent)

                try:
                    await asyncio.gather(*[fetch_extra(sq, i) for i, sq in enumerate(_extra_plan)])
                except Exception as e:
                    print(f"[ExtraAgent Error] agent={agent} seed={seed!r}: {e!r}")

            async def run_experiment_blocks():
                names, coros = [], []
                # проход «только MORPH» (include_base=False) блоки не запускает
                if include_human and include_base:
                    names.append("human")
                    coros.append(self._run_human_session(_seed_lower, country, language, _uule, _human_proxy,
                                                         trends_provider=lambda: list(_main_trends)))
                if include_mobile and include_base:
                    names.append("mobile")
                    coros.append(self._run_mobile_block(_seed_lower, country, language, _mobile_proxy))
                if not coros:
                    return
                done = await asyncio.gather(*coros, return_exceptions=True)
                for name, res in zip(names, done):
                    _experiments[name] = res if isinstance(res, dict) else {"status": f"error:{type(res).__name__}"}

            async with httpx.AsyncClient(proxy=proxy_chr1) as chr_c1,                    httpx.AsyncClient(proxy=proxy_chr2) as chr_c2,                    httpx.AsyncClient(proxy=proxy_chr3) as chr_c3,                    httpx.AsyncClient(proxy=proxy_chr4) as chr_c4,                    httpx.AsyncClient(proxy=proxy_ff1)  as ff_c1,                     httpx.AsyncClient(proxy=proxy_ff2)  as ff_c2:
                # Addon-клиенты открываем здесь чтобы они жили всё время прогона
                addon_chr_clients = [httpx.AsyncClient(proxy=p) for p in _addon_chr_proxies]
                addon_ff_clients  = [httpx.AsyncClient(proxy=p) for p in _addon_ff_proxies]

                # ─── DEBUG: tag clients for per-IP log analysis ───
                _client_ids[id(chr_c1)] = "boevoy_chr_1"
                _client_ids[id(chr_c2)] = "boevoy_chr_2"
                _client_ids[id(chr_c3)] = "boevoy_chr_3"
                _client_ids[id(chr_c4)] = "boevoy_chr_4"
                _client_ids[id(ff_c1)]  = "boevoy_ff_1"
                _client_ids[id(ff_c2)]  = "boevoy_ff_2"
                for i, c in enumerate(addon_chr_clients):
                    _client_ids[id(c)] = f"addon_chr_{i:02d}"
                for i, c in enumerate(addon_ff_clients):
                    _client_ids[id(c)] = f"addon_ff_{i:02d}"
                # v0.5: соединения дополнительных агентов
                extra_clients: Dict[str, list] = {
                    ag: [httpx.AsyncClient(proxy=p) for p in _extra_proxies[ag]] for ag in _extra_agents}
                for ag, cl in extra_clients.items():
                    for i, c in enumerate(cl):
                        _client_ids[id(c)] = f"extra_{ag}_{i + 1}"
                # ──────────────────────────────────────────────────

                # ─── PER-IP SEMAPHORE: max 6 concurrent requests per IP ───
                for _c in [chr_c1, chr_c2, chr_c3, chr_c4, ff_c1, ff_c2]:
                    _client_sems[id(_c)] = asyncio.Semaphore(_PER_IP_CONCURRENCY)
                for _c in addon_chr_clients:
                    _client_sems[id(_c)] = asyncio.Semaphore(_PER_IP_CONCURRENCY)
                for _c in addon_ff_clients:
                    _client_sems[id(_c)] = asyncio.Semaphore(_PER_IP_CONCURRENCY)
                # ──────────────────────────────────────────────────────────

                try:
                    await asyncio.gather(
                        run_google([chr_c1, chr_c2, chr_c3, chr_c4], [ff_c1, ff_c2]),
                        run_addon_chr_parallel(addon_chr_clients),
                        run_addon_ff(addon_ff_clients),
                        run_experiment_blocks(),   # v0.4: «человеческая сессия» и «мобильный» — на своих IP
                        *[run_extra_agent(ag, extra_clients[ag]) for ag in _extra_agents],   # v0.5
                        # run_yandex(ya_client),  # ОТКЛЮЧЕНО для лайт-серча
                        # run_bing(bi_client),    # ОТКЛЮЧЕНО для лайт-серча
                    )
                finally:
                    for c in addon_chr_clients + addon_ff_clients:
                        await c.aclose()
                    for cl in extra_clients.values():      # v0.5
                        for c in cl:
                            await c.aclose()



        else:
            # ══════════════════════════════════════════════════════════════
            # v0.6 — агенты по очереди, каждый на всех IP пула
            # ══════════════════════════════════════════════════════════════
            _all_proxies: list = []
            if ProxyPool and hasattr(ProxyPool, "get_all_proxies"):
                _all_proxies = list(dict.fromkeys(ProxyPool.get_all_proxies()))
            if not _all_proxies:
                _all_proxies = [os.getenv("GOOGLE_PROXY_URL") or None]
            _ip_label = {p: f"ip{i + 1:02d}" for i, p in enumerate(_all_proxies)}
            _dead_ips: Dict[str, dict] = {}       # адрес → на каком агенте и после какого статуса выведен
            _ip_fails: Dict[str, int] = {}        # адрес → сбоев подряд
            _stage_log: List[dict] = []
            _retries = [0]
            # v0.9: адреса, исключённые до старта (заблокированы по проверке пула)
            for _lbl in (exclude_ips or []):
                if _lbl in _ip_label.values() and len(_dead_ips) < len(_all_proxies) - 1:
                    _dead_ips[_lbl] = {"stage": "excluded", "last_status": "probe_403"}
            _live0 = [p for p in _all_proxies if _ip_label[p] not in _dead_ips]
            _seq_info.update(ips=len(_all_proxies), per_ip_concurrency=STAGE_PER_IP_CONCURRENCY,
                             stages=_stage_log, dead_ips=_dead_ips,
                             pause_sec=list(_pause_range), abort_fail_share=abort_fail_share,   # v0.9
                             rotate_every=STAGE_ROTATE_EVERY,                                    # v0.11
                             ip_pause={k: list(v) for k, v in _ip_pause.items()})                # v0.12

            # ── v0.14: общая очередь ──
            # Вызовы run_stage ниже те же, но этап не ждёт окончания прежнего: его план сразу встаёт в общую очередь на все адреса, парсеры и
            # прогоны. Темп и счётчик адресов держит отправитель (stage_pause и ip_pause здесь не действуют). Прежний run_stage остаётся ниже.
            _seq_info["send_mode"] = "shared" if _shared else "stages"
            _send_run = None
            if _shared:
                async def _shared_fetch(sq, c, agent, last, label):
                    _client_ids[id(c)] = label
                    _st = await fetch_one_tracked(sq, c, force_client=agent, defer_fail=not last)
                    _fail_final[0] = _send_run.fails
                    return _st

                def _shared_unsent(sq, agent, status):
                    _record_results(sq, [], 0.0, agent=getattr(sq, "client_override", None) or agent, status=status)

                _seq_info["send_pool"] = SEND_POOL_EN_BUILD
                _send_run = get_sender().open_run(
                    _shared_fetch, _shared_unsent, name=f"infix: {seed}"[:60], prio=send_prio, skip=list(_dead_ips),
                    fail_share=abort_fail_share, planned=lambda: _progress_state["planned"])
                # прогон отменили или он упал — его запросы уходят из очереди вместе с задачей
                _send_task, _send_cb = asyncio.current_task(), (lambda _t, _r=_send_run: _r.close())
                _send_task.add_done_callback(_send_cb)

            async def _shared_wait(done: bool = False):
                """Дождаться всех поставленных этапов; done=True — прогон закончен, итоги переносятся в сводку."""
                _logged = _seq_info.setdefault("_logged", [0])
                try:
                    for _s in list(_send_run.stages):
                        await _s.wait()
                finally:
                    if done:
                        _send_run.close()
                        _send_task.remove_done_callback(_send_cb)      # иначе долгая задача держала бы в памяти все свои прогоны
                for _s in _send_run.stages[_logged[0]:]:
                    _stage_log.append(_s.log_row())
                _logged[0] = len(_send_run.stages)
                _retries[0], _fail_final[0] = _send_run.retried, _send_run.fails
                if _send_run.aborted:
                    _abort.update(_send_run.aborted, recorded=len(trace_entries))
                for _l, _d in _send_run.dead.items():
                    _dead_ips.setdefault(_l, _d)
                if done:
                    _seq_info.pop("_logged", None)

            # [INFIX] блоки «человеческая сессия» и мобильный перенесены ниже, в раздел «0. Проба»: им нужны
            # номера живых мест. Они по-прежнему идут до этапов агентов, на двух адресах, по которым
            # ещё ничего не шло (проба эти два адреса не трогает). Префиксный код блока — для отката:
#             # ── 1. Блоки — первыми, на двух адресах, по которым ещё ничего не шло ──
#             _b_names, _b_coros = [], []
#             if include_human and include_base:
#                 _b_names.append("human")
#                 _b_coros.append(self._run_human_session(
#                     # _seed_lower, country, language, _uule, _all_proxies[0],
#                     _seed_lower, country, language, _uule, _live0[0],
#                     trends_provider=lambda: list(_main_trends)))
#             if include_mobile and include_base:
#                 _b_names.append("mobile")
#                 _b_coros.append(self._run_mobile_block(
#                     # _seed_lower, country, language, _all_proxies[1 % len(_all_proxies)]))
#                     _seed_lower, country, language, _live0[1 % len(_live0)]))
#             if _b_coros:
#                 _progress_state["stage"] = "blocks"
#                 _t_blocks = time.time()
#                 _b_done = await asyncio.gather(*_b_coros, return_exceptions=True)
#                 for _name, _res in zip(_b_names, _b_done):
#                     _experiments[_name] = _res if isinstance(_res, dict) else {"status": f"error:{type(_res).__name__}"}
#                 _seq_info["blocks_seconds"] = round(time.time() - _t_blocks, 1)

            # ── 2. Планы chrome и firefox: то же, что отправляла раскладка по ролям ──
            def _base_agent_plan(agent: str) -> list:
                bcd_skip = CHROME_BCD_SKIP if agent == "chrome" else FF_BCD_SKIP_VARIANTS
                plan = []
                for sq in queries_to_send:
                    if agent not in (getattr(sq, "agents", None) or ("chrome", "firefox")):
                        continue
                    is_letter = sq.suffix_type in ("E", "M_E")
                    is_addon = getattr(sq, "is_new_research", False) and sq.suffix_type in ("SD", "SDL")
                    if not is_letter and not is_addon and sq.suffix_label in bcd_skip:
                        continue
                    if agent == "chrome" and is_letter and (
                            sq.variant in CHROME_E_SKIP
                            or sq.variant in CHROME_E_LETTER_SKIP.get(sq.suffix_val, set())):
                        continue
                    plan.append(sq)
                # [PREFIX] простой перебор «сид + буква/цифра» в префиксе не отправляется
                # # простой перебор: Chrome — буквы и цифры, Firefox — буквы; только то, чего нет в карте
                # if agent == "chrome":
                #     chars = [c for c in ALPHABET if c in CHROME_E_SIMPLE_LETTERS] + list("0123456789")
                # else:
                #     chars = list(ALPHABET)
                # for ch in chars:
                #     if _simple_is_duplicate(agent, ch):
                #         continue
                #     if agent == "chrome":
                #         plan.append(InfixQueryEN(
                #             query=f"{seed} {ch}", suffix_val=ch, suffix_label=f"simple_{ch}_chr",
                #             suffix_type="E_simple_chr", priority=1, markers=["e_simple_chr"], cp_override=-1))
                #     else:
                #         plan.append(InfixQueryEN(
                #             query=f"{seed} {ch}", suffix_val=ch, suffix_label=f"simple_{ch}",
                #             suffix_type="E_simple", priority=1, markers=["e_simple"], cp_override=-1))
                return plan

            # Биграммы — та же логика, что в run_bigrams (раскладка по ролям)
            def _bigram_plan() -> list:
                ff_ok = [t for t in trace_entries
                         if t.agent == "firefox" and t.status == "ok"
                         and not t.suffix_type.startswith(("M_", "X_"))]
                if not ff_ok:
                    return []
                observed = max(t.results_count for t in ff_ok)
                limit = max(observed, FIREFOX_SUGGEST_LIMIT)
                _bigram_info["observed_max"] = observed
                first: Dict[str, int] = {}
                for t in ff_ok:
                    if t.suffix_type in ("E_simple", "E"):
                        k = t.query_sent.lower()
                        first[k] = max(first.get(k, 0), t.results_count)
                full = [c for c in ALPHABET if first.get(f"{_seed_lower} {c}", 0) >= limit]
                sqs = [InfixQueryEN(
                           query=f"{_seed_lower} {x}{y}", suffix_val=f"{x}{y}", suffix_label=f"bg_{x}{y}",
                           suffix_type="X_BG", priority=1, markers=["experiment", "bigram"],
                           cp_override=-1, variant="bigram", agents=("firefox",))
                       for x in full for y in ALPHABET]
                _bigram_info.update(limit=limit, full_letters=sorted(full), requests=len(sqs))
                return sqs

            # ── 3. Один этап: один агент, все живые адреса, общая очередь запросов ──
            # async def run_stage(agent: str, plan: list, stage: str):
            # [INFIX] skip_proxies — адреса, которые этап не берёт (у пробы — два адреса блоков; у этапов карты пусто)
            async def run_stage(agent: str, plan: list, stage: str, skip_proxies: tuple = ()):
                # if not plan:
                if not plan or _abort:              # v0.9: после остановки этапы не запускаются
                    return
                _progress_state["stage"] = stage
                t_stage = time.time()
                n_trace0 = len(trace_entries)
                retries0 = _retries[0]
                live = [p for p in _all_proxies if _ip_label[p] not in _dead_ips]
                if skip_proxies:                                     # [INFIX]
                    _kept = [p for p in live if p not in skip_proxies]
                    live = _kept or live                             # других живых адресов нет — идём по всем
                queue: asyncio.Queue = asyncio.Queue()
                for sq in plan:
                    queue.put_nowait((sq, 0))
                clients = {p: httpx.AsyncClient(proxy=p) for p in live}
                for p, c in clients.items():
                    _client_ids[id(c)] = _ip_label[p]
                # v0.11: смена соединения на адресе — по счётчику запросов и сразу после 403
                _sess = {p: {"c": c, "n": 0} for p, c in clients.items()}
                _old_clients: list = []
                _rot = {"count": 0, "403": 0}

                async def _close_later(old):
                    try:
                        await asyncio.sleep(STAGE_CLOSE_OLD_AFTER_SEC)
                        await old.aclose()
                    except Exception:
                        pass

                def _rotate(p, reason: str):
                    h = _sess[p]
                    old = h["c"]
                    _old_clients.append(old)
                    new_c = httpx.AsyncClient(proxy=p)
                    _client_ids[id(new_c)] = _ip_label[p]
                    h["c"], h["n"] = new_c, 0
                    clients[p] = new_c
                    _rot[reason] += 1
                    asyncio.ensure_future(_close_later(old))

                def _retryable(st) -> bool:
                    return st == "rate_limit" or str(st).startswith("error:") or st in RETRYABLE_HTTP

                async def worker(p, c):
                    label = _ip_label[p]
                    # while label not in _dead_ips:
                    while label not in _dead_ips and not _abort:        # v0.9
                        sq, attempt = await queue.get()
                        try:
                            # if label in _dead_ips:            # адрес вывели, пока ждали очередь
                            if label in _dead_ips or _abort:    # v0.9: или прогон остановлен
                                queue.put_nowait((sq, attempt))
                                break
                            # await asyncio.sleep(STAGE_PAUSE_SEC)
                            # await asyncio.sleep(random.uniform(*_pause_range))     # v0.9
                            await asyncio.sleep(random.uniform(*_ip_pause.get(label, _pause_range)))  # v0.12
                            last = attempt >= STAGE_MAX_RETRIES
                            # st = await fetch_one_tracked(sq, c, force_client=agent, defer_fail=not last)
                            # if st == "rate_limit" or str(st).startswith("error:"):
                            # v0.11: соединение берётся из _sess и меняется каждые STAGE_ROTATE_EVERY запросов
                            _h = _sess[p]
                            if _h["n"] >= STAGE_ROTATE_EVERY:
                                _rotate(p, "count")
                            c = _h["c"]
                            _h["n"] += 1
                            st = await fetch_one_tracked(sq, c, force_client=agent, defer_fail=not last)
                            if st in RETRYABLE_HTTP and _sess[p]["c"] is c:
                                _rotate(p, "403")            # соединение исчерпано — сразу новое
                            if _retryable(st):
                                _ip_fails[label] = _ip_fails.get(label, 0) + 1
                                if not last:
                                    _retries[0] += 1
                                    queue.put_nowait((sq, attempt + 1))
                                if _ip_fails[label] >= STAGE_MAX_FAILS_IN_ROW and label not in _dead_ips:
                                    _dead_ips[label] = {"stage": stage, "last_status": st}
                            else:
                                _ip_fails[label] = 0
                            # v0.9: итоговый сбой (запрос больше не будет отправлен заново)
                            # _deferred_retry = (st == "rate_limit" or str(st).startswith("error:")) and not last
                            _deferred_retry = _retryable(st) and not last          # v0.11
                            if st not in FAIL_OK_STATUSES and not _deferred_retry:
                                _fail_final[0] += 1
                                if (abort_fail_share is not None and not _abort and _progress_state["planned"]
                                        and _fail_final[0] > abort_fail_share * _progress_state["planned"]):
                                    _abort.update(stage=stage, fails=_fail_final[0],
                                                  planned=_progress_state["planned"],
                                                  recorded=len(trace_entries),
                                                  at_s=round(time.time() - total_start, 1))
                        finally:
                            queue.task_done()

                workers = [asyncio.ensure_future(worker(p, c))
                           for p, c in clients.items() for _ in range(STAGE_PER_IP_CONCURRENCY)]
                joiner = asyncio.ensure_future(queue.join())
                all_workers = asyncio.ensure_future(asyncio.gather(*workers, return_exceptions=True))
                try:
                    await asyncio.wait({joiner, all_workers}, return_when=asyncio.FIRST_COMPLETED)
                    if not joiner.done():
                        # все адреса выведены: остаток очереди записывается как неотправленный
                        joiner.cancel()
                        _was_abort = bool(_abort)
                        while not queue.empty():
                            sq, _attempt = queue.get_nowait()
                            _record_results(sq, [], 0.0,
                                            agent=getattr(sq, "client_override", None) or agent,
                                            # status="error:no_live_ip")
                                            status="error:aborted" if _was_abort else "error:no_live_ip")   # v0.9
                            if not _was_abort:
                                _fail_final[0] += 1          # v0.11: неотправленное из-за выведенных адресов — тоже сбой
                        # v0.11: живых адресов не осталось → прогон останавливается, если сбоев больше порога
                        if (not _abort and abort_fail_share is not None and _progress_state["planned"]
                                and _fail_final[0] > abort_fail_share * _progress_state["planned"]):
                            _abort.update(stage=stage, fails=_fail_final[0], planned=_progress_state["planned"],
                                          recorded=len(trace_entries), at_s=round(time.time() - total_start, 1),
                                          reason="no_live_ip")
                    else:
                        for w in workers:
                            w.cancel()
                        await asyncio.gather(*workers, return_exceptions=True)
                finally:
                    for c in clients.values():
                        await c.aclose()
                    for c in _old_clients:               # v0.11: закрыть и прежние соединения
                        try:
                            await c.aclose()
                        except Exception:
                            pass

                st_counts: Dict[str, int] = {}
                for t in trace_entries[n_trace0:]:
                    st_counts[t.status] = st_counts.get(t.status, 0) + 1
                _stage_log.append({
                    "stage": stage, "agent": agent, "requests": len(plan), "ips": len(live),
                    "statuses": dict(sorted(st_counts.items())),
                    "retried": _retries[0] - retries0,
                    "seconds": round(time.time() - t_stage, 1),
                    "rotations": dict(_rot),                 # v0.11
                })

            if _shared:                                      # v0.14: тот же вызов, но план уходит в общую очередь и этап не ждёт
                async def run_stage(agent: str, plan: list, stage: str, skip_proxies: tuple = ()):
                    if not plan or _send_run.aborted:
                        return
                    _progress_state["stage"] = "shared"
                    _send_run.submit(agent, plan, stage)

            # ══════════════════════════════════════════════════════════════
            # [INFIX] 0. Проба мест вставки → карта по живым местам → 1. блоки
            # ══════════════════════════════════════════════════════════════
            # адреса блоков: проба по ним не идёт, чтобы к началу блоков по ним ничего не шло
            _block_proxies = tuple(dict.fromkeys(
                ([_live0[0]] if (include_human and include_base) else [])
                + ([_live0[1 % len(_live0)]] if (include_mobile and include_base) else [])))
            _probe_plan = list(self.generator.probe_queries(seed))
            _probe_agents = ("chrome", "firefox") + tuple(a for a in _extra_agents if a not in ("chrome", "firefox"))
            for _ag in _probe_agents:
                await run_stage(_ag, _probe_plan, f"probe_{_ag}", skip_proxies=_block_proxies)
            if _shared:                                      # v0.14: места вставки выбираются по ответам всех агентов
                await _shared_wait()

            # место живое, если хотя бы один агент вернул хотя бы одну вставку
            _seed_word_set = set(analysis.words)
            _gap_by_index = {g.index: g for g in analysis.gaps}
            _probe_rows: Dict[int, dict] = {
                g.index: {"gap": g.index, "left": g.left, "right": g.right, "tags": list(g.tags),
                          "requests": 0, "answered": 0, "failed": 0, "insertions": 0,
                          "by_agent": {}, "examples": []}
                for g in analysis.gaps}
            _probe_recorded = 0
            for _t in trace_entries:
                if _t.suffix_type != "IPROBE":
                    continue
                _probe_recorded += 1
                _row = _probe_rows.get(_t.gap_index)
                if _row is None:
                    continue
                _row["requests"] += 1
                if _t.status in FAIL_OK_STATUSES:
                    _row["answered"] += 1
                else:
                    _row["failed"] += 1
                _g = _gap_by_index[_t.gap_index]
                _lw, _rw = _g.left.split()[-1], _g.right.split()[0]
                _q_toks = _tokens(_t.query_sent)
                for _kw in _t.results:
                    if _tokens(_kw) == _q_toks:
                        continue                      # эхо самого запроса — не вставка
                    if _insertion_between(_kw, _lw, _rw, _seed_word_set):
                        _row["insertions"] += 1
                        _row["by_agent"][_t.agent] = _row["by_agent"].get(_t.agent, 0) + 1
                        if len(_row["examples"]) < 5 and _kw not in _row["examples"]:
                            _row["examples"].append(_kw)
            for _row in _probe_rows.values():
                if _row["insertions"]:
                    _row["live"], _row["reason"] = True, "insertion"
                elif not _row["answered"]:
                    # ни одного ответа Google по месту: закрыть его нечем — место остаётся живым
                    _row["live"], _row["reason"] = True, "no_answer"
                else:
                    _row["live"], _row["reason"] = False, "no_insertion"
            _live_gaps = {k for k, r in _probe_rows.items() if r["live"]}
            _probe_info = {
                "agents": list(_probe_agents), "requests_per_agent": len(_probe_plan),
                "recorded": _probe_recorded,
                "live_gaps": sorted(_live_gaps),
                "dead_gaps": sorted(k for k in _probe_rows if k not in _live_gaps),
                "gaps": [_probe_rows[k] for k in sorted(_probe_rows)],
            }
            _seq_info["probe"] = _probe_info

            # карта — только по живым местам; блок поломок — по всему сиду
            analysis, all_queries = self.generator.generate(
                seed,
                include_letters=include_letters,
                include_triggers=include_triggers,
                include_morph=include_morph,
                include_base=include_base,
                include_experiments=include_experiments,
                live_gaps=set(_live_gaps),
                include_trigrams=include_trigrams,
                include_bigram_conn=include_bigram_conn,
            )
            analysis_summary.update(self.generator.summary(analysis, all_queries))
            analysis_summary["parser_build"] = PARSER_BUILD
            analysis_summary["probe"] = _probe_info
            analysis_summary["include_trigrams"] = bool(include_trigrams)
            analysis_summary["include_bigram_conn"] = bool(include_bigram_conn)

            # то же, что Step 2 и план доп. агентов выше, но по настоящей карте (там списки были пустыми)
            if echelon == 1:
                queries_to_send[:] = [q for q in all_queries if q.priority == 1]
            elif echelon == 2:
                queries_to_send[:] = [q for q in all_queries if q.priority == 2]
            else:
                queries_to_send[:] = [q for q in all_queries if q.priority > 0]
            blocked_queries[:] = [q for q in all_queries if q.priority == 0]
            for bq in blocked_queries:
                trace_entries.append(InfixTraceEntry(
                    suffix_val=bq.suffix_val,
                    suffix_label=bq.suffix_label,
                    suffix_type=bq.suffix_type,
                    priority=0,
                    query_sent=bq.query,
                    status=f"blocked:{bq.blocked_by}",
                    gap_index=bq.gap_index, gap_left=bq.gap_left, gap_right=bq.gap_right,
                    gap_tags=list(bq.gap_tags or []),
                ))
            _extra_plan.clear()
            if _extra_agents:
                _xseen: set = set()
                for _q in queries_to_send:
                    if getattr(_q, "client_override", None):
                        continue
                    _k = (_q.query, _sent_cp(_q), tuple(sorted((getattr(_q, "extra_params", None) or {}).items())))
                    if _k in _xseen:
                        continue
                    _xseen.add(_k)
                    _extra_plan.append(_q)

            # ── 1. Блоки — до этапов агентов, на двух адресах, по которым ещё ничего не шло ──
            # v0.14: в общей очереди блокам отдаются два адреса с наибольшим запасом; пока блоки идут, очередь эти адреса не трогает
            _lease = None
            if _shared and include_base and (include_human or include_mobile) and not _abort:
                _lease = get_sender().lease(2)
                _live0 = await _lease.take()
            _b_names, _b_coros = [], []
            if include_human and include_base:
                _b_names.append("human")
                _b_coros.append(self._run_human_session(
                    _seed_lower, country, language, _uule, _live0[0],
                    trends_provider=lambda: list(_main_trends), live_gaps=set(_live_gaps)))
            if include_mobile and include_base:
                _b_names.append("mobile")
                _b_coros.append(self._run_mobile_block(
                    _seed_lower, country, language, _live0[1 % len(_live0)], live_gaps=set(_live_gaps)))
            if _b_coros and not _abort:
                _progress_state["stage"] = "blocks"
                _t_blocks = time.time()
                # _b_done = await asyncio.gather(*_b_coros, return_exceptions=True)
                _b_done = await (_lease.run(_b_coros) if _lease else asyncio.gather(*_b_coros, return_exceptions=True))   # v0.14
                for _name, _res in zip(_b_names, _b_done):
                    _experiments[_name] = _res if isinstance(_res, dict) else {"status": f"error:{type(_res).__name__}"}
                _seq_info["blocks_seconds"] = round(time.time() - _t_blocks, 1)

            # ── 4. Агенты по очереди ──
            # await run_stage("chrome", _base_agent_plan("chrome"), "chrome")
            # await run_stage("firefox", _base_agent_plan("firefox"), "firefox")
            _chr_plan = _base_agent_plan("chrome")
            _ff_plan = _base_agent_plan("firefox")
            # v0.10: урезанная карта — только запросы из набора only_requests
            _only = {tuple(x) for x in only_requests} if only_requests else None

            def _in_map(agent: str, sq) -> bool:
                if _only is None:
                    return True
                _a = getattr(sq, "client_override", None) or agent
                # _ct = _cp_tag(sq.query, sq.cp_override, _seed_lower)
                _ct = _q_cp_tag(sq)            # [INFIX]
                _fam, _st = _structure_keys(sq, _ct)
                return (_a, sq.suffix_type, _st, _ct, sq.suffix_label or "") in _only

            _extra_plans = {_ag: _extra_plan for _ag in _extra_agents}
            if _only is not None:
                _chr_plan = [sq for sq in _chr_plan if _in_map("chrome", sq)]
                _ff_plan = [sq for sq in _ff_plan if _in_map("firefox", sq)]
                _extra_plans = {_ag: [sq for sq in _extra_plan if _in_map(_ag, sq)] for _ag in _extra_agents}
            # _progress_state["planned"] = len(_chr_plan) + len(_ff_plan) + len(_extra_plan) * len(_extra_agents)
            # _progress_state["planned"] = len(_chr_plan) + len(_ff_plan) + sum(len(v) for v in _extra_plans.values())
            # [INFIX] + записанные запросы пробы: они уже лежат в трейсе и входят в «записано»
            _seq_info["map_planned"] = len(_chr_plan) + len(_ff_plan) + sum(len(v) for v in _extra_plans.values())
            _progress_state["planned"] = _probe_recorded + _seq_info["map_planned"]
            await run_stage("chrome", _chr_plan, "chrome")
            await run_stage("firefox", _ff_plan, "firefox")
            # [PREFIX] отдельного этапа биграмм нет: все биграммы лежат в карте (тип PBG) и идут у каждого агента
            # if include_experiments and include_base:
            #     # await run_stage("firefox", _bigram_plan(), "firefox_bigrams")
            #     if _only is None:
            #         _bg_plan = _bigram_plan()
            #     else:
            #         _bg_plan = [sq for sq in (
            #             InfixQueryEN(query=f"{_seed_lower} {x}{y}", suffix_val=f"{x}{y}", suffix_label=f"bg_{x}{y}",
            #                         suffix_type="X_BG", priority=1, markers=["experiment", "bigram"],
            #                         cp_override=-1, variant="bigram", agents=("firefox",))
            #             for x in ALPHABET for y in ALPHABET) if _in_map("firefox", sq)]
            #         _bigram_info.update(requests=len(_bg_plan), from_map=True)
            #     await run_stage("firefox", _bg_plan, "firefox_bigrams")
            # _bigram_info.update(from_map=True, requests=sum(1 for _q in _ff_plan if _q.suffix_type == "PBG"))
            _bigram_info.update(from_map=True, requests=sum(1 for _q in _ff_plan if _q.suffix_type == "IBG"))   # [INFIX]
            for _ag in _extra_agents:
                # await run_stage(_ag, _extra_plan, _ag)
                await run_stage(_ag, _extra_plans[_ag], _ag)
            if _only is not None:
                _seq_info["only_requests"] = {"given": len(_only), "sent_plan": _progress_state["planned"]
                                              + (_bigram_info.get("requests") or 0)}
            if _shared:                                      # v0.14: все этапы стоят в очереди — дождаться их
                await _shared_wait(done=True)
            _seq_info["retried"] = _retries[0]
            _seq_info["fails_final"] = _fail_final[0]          # v0.9
            _seq_info["aborted"] = dict(_abort) if _abort else None
            _progress_state["stage"] = "finalize"

        # Ротация батча после прогона
        if ProxyPool:
            ProxyPool.rotate()
            # [EN-ALL] Phase 2 отключён в оригинале (вызов закомментирован), а расчёт кандидатов
            # обращается к self.morph, которого в английском парсере нет. Блок закомментирован целиком.
            # # ── Phase 2: candidate expansion (как в старом парсере) ──────
            # # Собираем слова которые встречаются 2+ раз в результатах
            # # Исключаем слова сида, делаем запрос сид + кандидат без cp
            # seed_words_set = set(seed.lower().split())
            # from collections import Counter
            # import re as _re
            # word_counter: Counter = Counter()
            # for kw in all_keywords:
            #     for word in kw.lower().split():
            #         if word not in seed_words_set and len(word) >= 4:
            #             # только кириллица, без символов и латиницы
            #             if _re.match(r'^[а-яёіїєґ]+$', word):
            #                 word_counter[word] += 1

            # def _is_geo(word: str) -> bool:
            #     if word in self.geo_db:
            #         return True
            #     lemma = self.morph.parse(word)[0].normal_form
            #     return lemma in self.geo_db

            # candidates = sorted(
            #     w for w, cnt in word_counter.items()
            #     if cnt >= 2 and not _is_geo(w)
            # )

            # p2_semaphore = asyncio.Semaphore(10)

            # async def fetch_candidate(cand: str):
            #     async with p2_semaphore:
            #         await asyncio.sleep(0.1)
            #         q = f"{seed.lower()} {cand}"
            #         sq_cand = InfixQueryEN(
            #             query=q,
            #             suffix_val=cand,
            #             suffix_label=f"cand_{cand}",
            #             suffix_type="P2",
            #             priority=1,
            #             markers=["candidate"],
            #             cp_override=-1,
            #         )
            #         t0 = time.time()
            #         results = await self.fetch_suggestions(q, country, language, g_http, google_client, -1)
            #         elapsed = (time.time() - t0) * 1000
            #         _record_results(sq_cand, results, elapsed)

            # # P2 временно отключён для замера времени
            # # if candidates:
            # #     await asyncio.gather(*[fetch_candidate(c) for c in candidates])

        total_time = (time.time() - total_start) * 1000

        # Step 6: Build result
        # [EN-ALL] v0.2: статусы считаются точно; rate_limit и сбои не смешиваются с empty.
        sent_entries = [t for t in trace_entries if not t.status.startswith("blocked")]
        ok_count = sum(1 for t in sent_entries if t.status == "ok")
        empty_count = sum(1 for t in sent_entries if t.status == "empty")
        blocked_count = sum(1 for t in trace_entries if t.status.startswith("blocked"))
        rate_limited_count = sum(1 for t in sent_entries if t.status == "rate_limit")
        failed_count = sum(1 for t in sent_entries if t.status not in ("ok", "empty", "rate_limit"))

        def _count_status(row: dict, status: str):
            row["requests"] += 1
            if status == "ok":
                row["ok"] += 1
            elif status == "empty":
                row["empty"] += 1
            elif status == "rate_limit":
                row["rate_limit"] += 1
            else:
                row["failed"] += 1

        def _new_row() -> dict:
            return {"requests": 0, "ok": 0, "empty": 0, "rate_limit": 0, "failed": 0, "suggestions": 0}

        def _group_stats(key_fn, fields: tuple) -> List[Dict]:
            """
            Статистика по группам. Последний элемент ключа — агент.
              keywords              разных ключей вернула группа
              exclusive             из них не вернула больше ни одна группа (включая ту же структуру у другого агента)
              exclusive_any_agent   из них не вернула ни одна ДРУГАЯ структура (второй агент не считается чужим)
              new_per_request       (v0.4) exclusive_any_agent / requests — новых ключей на один запрос
              keywords_per_request  (v0.4) keywords / requests
            """
            rows: Dict[tuple, dict] = {}
            row_kws: Dict[tuple, set] = {}
            kw_groups: Dict[str, set] = {}
            kw_groups_noagent: Dict[str, set] = {}
            for t in sent_entries:
                key = key_fn(t)
                row = rows.setdefault(key, _new_row())
                _count_status(row, t.status)
                row["suggestions"] += t.results_count
                kws = row_kws.setdefault(key, set())
                for kw in t.results:
                    kws.add(kw)
                    kw_groups.setdefault(kw, set()).add(key)
                    kw_groups_noagent.setdefault(kw, set()).add(key[:-1])
            out = []
            for key, row in rows.items():
                kws = row_kws[key]
                item = dict(zip(fields, key))
                item.update(row)
                item["keywords"] = len(kws)
                item["exclusive"] = sum(1 for kw in kws if len(kw_groups[kw]) == 1)
                item["exclusive_any_agent"] = sum(1 for kw in kws if len(kw_groups_noagent[kw]) == 1)
                _n = max(item["requests"], 1)
                item["new_per_request"] = round(item["exclusive_any_agent"] / _n, 3)
                item["keywords_per_request"] = round(item["keywords"] / _n, 3)
                out.append(item)
            out.sort(key=lambda x: (-x["exclusive_any_agent"], -x["exclusive"], -x["keywords"],
                                    tuple(str(x[f]) for f in fields)))
            return out

        # Крупно: тип + семейство структуры + агент (A:v1, E:plain, SD:dwcL, TRG:cp_sym …)
        summary_by_family = _group_stats(lambda t: (t.suffix_type, t.family, t.agent),
                                         ("type", "family", "agent"))
        # Подробно: тип + строка структуры + агент (A:colon_v2, SD:7:plain@end-2 …)
        summary_by_structure = _group_stats(lambda t: (t.suffix_type, t.structure, t.agent),
                                            ("type", "structure", "agent"))
        # По агентам: exclusive = ключи, которые дал только этот агент
        summary_by_agent = {}
        for item in _group_stats(lambda t: (t.agent,), ("agent",)):
            item.pop("exclusive_any_agent", None)
            # v0.4: у агента «новые» = ключи, которые дал только он
            item["new_per_request"] = round(item["exclusive"] / max(item["requests"], 1), 3)
            summary_by_agent[item.pop("agent")] = item

        # Health: что реально произошло с запросами — всего и по каждому IP
        status_counts: Dict[str, int] = {}
        by_client: Dict[str, dict] = {}
        for t in sent_entries:
            status_counts[t.status] = status_counts.get(t.status, 0) + 1
            crow = by_client.setdefault(t.client_id or "?", _new_row())
            _count_status(crow, t.status)
        for crow in by_client.values():
            crow.pop("suggestions", None)
        health = {
            "sent": len(sent_entries),
            "ok": ok_count,
            "empty": empty_count,
            "rate_limit": rate_limited_count,
            "failed": failed_count,
            "rate_limit_share": round(rate_limited_count / max(len(sent_entries), 1), 4),
            "by_status": dict(sorted(status_counts.items())),
            "by_client": dict(sorted(by_client.items())),
            "simple_sweep_skipped_as_duplicate": len(_simple_skipped),
            # v0.4
            "bigram": dict(_bigram_info),
            "trends_seen": list(_main_trends),          # тренды дня: помечены в трейсе, в ключи не попали
            "x_client_data_sent": bool(X_CLIENT_DATA),
            # v0.5
            "extra_agents": {"agents": list(_extra_agents), "requests_per_agent": len(_extra_plan),
                             # "ips_per_agent": EXTRA_AGENT_IPS if _extra_agents else 0},
                             "ips_per_agent": (_seq_info.get("ips", 0) if SEQUENTIAL_AGENTS else EXTRA_AGENT_IPS) if _extra_agents else 0},
            # v0.6
            # "run_mode": "sequential" if SEQUENTIAL_AGENTS else "parallel_roles",
            "run_mode": "shared" if _shared else "sequential" if SEQUENTIAL_AGENTS else "parallel_roles",      # v0.14
            "sequential": _seq_info,
        }

        # v0.4: блоки «человеческая сессия» и «мобильный» — что нового относительно всей карты
        if _experiments:
            self._finish_experiments(_experiments, set(all_keywords))

        # Summary by suffix type
        summary_by_type = {}
        # [EN-ALL] типы берутся из трейса (A, A_num, B, C, D, E, SD, SDL, TRG, E_simple, E_simple_chr)
        # for stype in ["A_ua", "A_ru", "B", "C", "D", "E", "E_ff", "E_simple",
        #               "B_ya", "C_ya", "D_ya", "E_simple_ya",
        #               "B_bi", "C_bi", "D_bi", "E_simple_bi", "P2"]:
        for stype in sorted({t.suffix_type for t in trace_entries}):
            type_entries = [t for t in trace_entries if t.suffix_type == stype and not t.status.startswith("blocked")]
            summary_by_type[stype] = {
                "queries_sent": len(type_entries),
                "with_results": sum(1 for t in type_entries if t.status == "ok"),
                "empty": sum(1 for t in type_entries if t.status == "empty"),
                "rate_limit": sum(1 for t in type_entries if t.status == "rate_limit"),
                "failed": sum(1 for t in type_entries if t.status not in ("ok", "empty", "rate_limit")),
                "total_keywords": sum(t.results_count for t in type_entries),
                "avg_time_ms": round(
                    sum(t.time_ms for t in type_entries) / max(len(type_entries), 1), 1
                ),
            }

        # Summary by individual suffix
        # [EN-ALL] v0.2: ключ = лейбл|агент — раньше Chrome и Firefox затирали друг друга
        summary_by_suffix = {}
        for t in trace_entries:
            if not t.status.startswith("blocked"):
                # summary_by_suffix[t.suffix_label] = {
                summary_by_suffix[f"{t.suffix_label}|{t.agent}"] = {
                    "type": t.suffix_type,
                    "agent": t.agent,
                    "structure": t.structure,
                    "priority": t.priority,
                    "results_count": t.results_count,
                    "time_ms": t.time_ms,
                    "status": t.status,
                }

        # Build final keyword list sorted by weight desc, then alphabetically
        # [EN-ALL] v0.2: у каждого ключа — агенты, число разных структур и единственная структура,
        # если ключ пришёл только из неё
        keywords_list = []
        for kw, data in all_keywords.items():
            structs = sorted({f"{src['suffix_type']}|{src['structure']}" for src in data["sources"]})
            keywords_list.append({
                "keyword": kw,
                **data,
                "agents": sorted({src["agent"] for src in data["sources"] if src.get("agent")}),
                # v0.4: типы и подтипы Google, с которыми ключ приходил
                "google_types": sorted(_kw_meta.get(kw, {}).get("types", ())),
                "google_subtypes": sorted(_kw_meta.get(kw, {}).get("subtypes", ())),
                "n_structures": len(structs),
                "exclusive_structure": structs[0] if len(structs) == 1 else None,
            })
        keywords_list.sort(key=lambda x: (-x["weight"], x["keyword"]))

        # Считаем реально отправленные запросы из trace (не заблокированные)
        actual_sent = len(sent_entries)

        return InfixParseResult(
            seed=seed,
            analysis=analysis_summary,
            all_keywords=keywords_list,
            total_queries=actual_sent,
            successful_queries=ok_count,
            empty_queries=empty_count,
            error_queries=failed_count,
            blocked_queries=blocked_count,
            total_time_ms=round(total_time, 1),
            trace=[asdict(t) for t in trace_entries],
            summary_by_type=summary_by_type,
            summary_by_suffix=summary_by_suffix,
            request_log=_req_log,   # per-request timing
            rate_limited_queries=rate_limited_count,
            summary_by_family=summary_by_family,
            summary_by_structure=summary_by_structure,
            summary_by_agent=summary_by_agent,
            health=health,
            geo={
                "country": country,
                "language": language,
                "city": city,
                "uule": _uule,
                "uule_canonical": _uule_canonical,
            },
            experiments=_experiments,
        )
