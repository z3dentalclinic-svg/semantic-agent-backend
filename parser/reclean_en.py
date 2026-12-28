"""
Reclean EN v0.2 — ВРЕМЕННЫЙ скрипт (Andrew 28.12.2026, 19:52–20:02): повторная строгая проверка годных ключей, которые принял L3.
Причина: рабочая инструкция L3 (rules2) оставляет запросы про предмет сида вообще («ibuprofen dose» при сиде «can you take ibuprofen»).
Что проверяется: ключи с меткой VALID, которые решал L3 (последний прогон цепочки по сиду: w9, иначе w8), и годные ключи ночного добора.
Ключи, принятые без L3 (фильтры до моделей: «сид найден, хвост понятен», судья L2.5: 100), не трогаются.
Кто проверяет: вторая, независимая модель (GPT-6.1 Terra); если у OpenAI нет средств — Gemini 4 Hydrogen. Инструкция — строгая редакция
STRICT1 ниже; из справки о сиде модель получает только строку «Другое», уточнения сида и их замены — как в цепочке; в фильтр L3 она НЕ входит: filters/l3_filter_en.py не меняется, редакция добавляется только в память этого запуска.
Фильтры, цепочка, её итоги и сервис не меняются. Ответы хранятся в out/reclean/<сид>.json — повторный запуск за готовое не платит.
Потолок расхода — в ops/reclean_en_job.json; "limit" там же — проба на части ключей сида (ответы пробы в полном запуске не оплачиваются заново). На экран — числа; ключи с ответами — зашифрованной выгрузкой.
0.2: этап "stage": "second" — второй взгляд уточнённой редакцией STRICT2 только на ключи, которые удалила STRICT1; ответы — в <сид>-second.json.
0.4: этап "third" — ключи, которые второй взгляд вернул, спрашиваются той же редакцией ещё раз (второй взгляд вернул 40 из 257 ключей
про rtx 3060 ti — шум); ответы — в <сид>-third.json. Ключ возвращается в годные, только если уточнённая редакция оставила его оба раза.
0.5 (Andrew 28.12.2026, 20:44: «Да, потолок денег не ставь»): набор "scope": "rest" — годные, принятые БЕЗ L3, в которых нет хотя бы одного
слова сида; "stages" — этапы подряд в одном запуске; модель без budget_usd идёт без потолка расхода.
0.7 (Andrew 28.12.2026, 21:56: «да сделай пожалуйста»): набор "scope": "planner" — годные ключи планировщика из прогона цепочки g10; заодно выгружается ответ
планировщика на сид (только чтение) для пересборки общей базы.
0.6 (Andrew 28.12.2026, 21:22: «да давай»): набор "scope": "rest_all" — все годные, принятые без L3; ответы по уже проверенным ключам берутся готовыми.
"""
import argparse
import collections
import gzip
import hashlib
import json
import os
import re
import time

from parser.planner_deep_en import export                                                 # выгрузка ключом опытов
from parser.raw_count_en import slug_of
import filters.l3_filter_en as _l3

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RECLEAN_EN_BUILD = 'reclean_en_0.7'

STRICT1 = """Проверь список запросов: оставь только те, где человек ищет то же, что в сиде.

Сид — это запрос целиком: предмет, действие или вопрос о нём и условия (уточнения, место). В запросе должна быть каждая часть сида — теми же словами или другими с тем же смыслом.

Оставь (1) запрос, только если в нём есть:
— тот же предмет: сам предмет сида, другое его название (торговая марка, сокращение) или его вид, модель;
— то же действие или тот же вопрос, если они есть в сиде: те же слова, синоним, другая форма слова, другой порядок слов или близкое действие с тем же предметом. Действие или вопрос должны быть названы в запросе словами, а не подразумеваться;
— все условия сида: уточнения названы в строке «Уточнения сида» (годится равнозначная замена; если строки нет — уточнений у сида нет), место — город или страна из сида.
К этому в запросе могут быть добавлены подробности: цена, место, время, вид, количество, фирма, второй предмет, обстоятельства.

Удали (0) запрос, если:
— в сиде есть действие или вопрос, а в запросе их нет: только предмет, его виды, характеристики, применение, сравнение;
— предмет тот же, но действие или вопрос другие;
— нет уточнения сида или его равнозначной замены;
— нет города или страны, названных в сиде, или вместо них другой город или другая страна. «Near me» местом не считается: город вместо него — нормально;
— запрос про другой предмет (в справке это строка «Другое»);
— это обрывок, склейка или битый порядок слов.
Если сомневаешься — удали.

Ответь только цифрами через запятую: 1 (оставить) или 0 (удалить). Без пояснений и нумерации."""
# STRICT2 — уточнённая редакция для второго взгляда на ключи, которые STRICT1 удалила (28.12.2026, 20:35). Первая редакция оказалась
# нестабильной в трёх местах: близкое действие (mobile tyre repair при сиде про fitting — то удаляла, то оставляла; Andrew 20.12:
# «это очень ценные ключи, их нельзя в мусор никак»), слова сида вне уточнений (best), место внутри города сида (район, индекс).
STRICT2 = """Проверь список запросов: оставь только те, где человек ищет то же, что в сиде.

Сид — это запрос целиком: предмет, действие или вопрос о нём и условия (уточнения, место). В запросе должна быть каждая из этих частей сида — теми же словами или другими с тем же смыслом. Слова сида, которые не предмет, не действие, не вопрос, не уточнение из строки «Уточнения сида» и не место, необязательны.

Оставь (1) запрос, только если в нём есть:
— тот же предмет: сам предмет сида, другое его название (торговая марка, сокращение) или его вид, модель;
— то же действие или тот же вопрос, если они есть в сиде: те же слова, синоним, другая форма слова, другой порядок слов или близкое действие с тем же предметом. Близкое действие — часть той же работы, соседняя работа того же рода или другой способ получить тот же результат. Действие или вопрос должны быть названы в запросе словами, а не подразумеваться;
— все условия сида: уточнения названы в строке «Уточнения сида» (годится равнозначная замена; если строки нет — уточнений у сида нет), место — город или страна из сида либо место внутри них (район, улица, почтовый индекс).
К этому в запросе могут быть добавлены подробности: цена, место, время, вид, количество, фирма, второй предмет, обстоятельства.

Удали (0) запрос, если:
— в сиде есть действие или вопрос, а в запросе их нет: только предмет, его виды, характеристики, применение, сравнение;
— предмет тот же, но вопрос другой или действие другого рода;
— нет уточнения сида или его равнозначной замены;
— нет места сида или вместо него другой город или другая страна. «Near me» местом не считается: город вместо него — нормально;
— запрос про другой предмет (в справке это строка «Другое»);
— это обрывок, склейка или битый порядок слов.

Если в запросе названо действие с тем же предметом и ты сомневаешься, близкое ли оно к действию сида, — оставь. В остальных сомнениях — удали.

Ответь только цифрами через запятую: 1 (оставить) или 0 (удалить). Без пояснений и нумерации."""
# STRICT3 — STRICT2 с одним уточнением (28.12.2026, 20:50): проба STRICT2 вернула «ibuprofen overdose», «dosage of ibuprofen …» —
# слова о количестве и последствиях модель сочла названным действием. Действие — только глагол или название работы, услуги.
STRICT3 = STRICT2.replace(
    "Действие или вопрос должны быть названы в запросе словами, а не подразумеваться;",
    "Действие должно быть названо в запросе глаголом или названием работы, услуги; слова о самом предмете — количество, свойство, состояние, последствие — действием не считаются. Вопрос должен быть назван словами, а не подразумеваться;"
).replace(
    "Если в запросе названо действие с тем же предметом и ты сомневаешься, близкое ли оно к действию сида, — оставь.",
    "Если в запросе глаголом или названием работы, услуги названо другое действие человека с тем же предметом и ты сомневаешься, близкое ли оно к действию сида, — оставь.")
assert STRICT3 != STRICT2 and STRICT3.count("глаголом или названием работы") == 2
_l3.PROMPTS['strict1'] = STRICT1                                                          # только в памяти этого запуска
_l3.PROMPTS['strict2'] = STRICT2
_l3.PROMPTS['strict3'] = STRICT3
RATE = {'gpt-6.1-terra': 0.30, 'gemini-4-hydrogen': 0.40}                                 # прикидка $ за 1000 ключей до первого замера


def _toks(s):
    return re.findall(r"[a-z0-9]+", s.lower())


def _stem(t):
    return t if len(t) <= 4 else t[:max(4, len(t) - 3)]


def lacks(seed, key):
    """В ключе нет хотя бы одного слова сида (в любой форме: сравнение по началу слова; слитное написание считается)."""
    kt = _toks(key)
    ks, joined = {_stem(t) for t in kt}, ''.join(kt)
    return any(_stem(t) not in ks and t not in joined for t in _toks(seed) if t != 's')


def pool(base, seed, scope='l3'):
    """→ {ключ: [откуда, код цепочки, решение фильтров до моделей]}: годные, которые решал L3, и годные добора.
    scope 'rest' (0.5): годные, принятые БЕЗ L3, в которых нет хотя бы одного слова сида."""
    slug, out = slug_of(seed), {}
    tag = next((t for t in ('w9', 'w8') if os.path.isfile(os.path.join(base, f"{t}-{slug}", 'result.jsonl.gz'))), None)
    if scope == 'planner':                                   # 0.7: годные ключи планировщика по запросу сида, которых нет у парсера (прогон цепочки g10)
        f = os.path.join(base, f"g10-{slug}", 'result.jsonl.gz')
        if os.path.isfile(f):
            with gzip.open(f, 'rt', encoding='utf-8') as g:
                for line in g:
                    o = json.loads(line)
                    if o.get('label') == 'VALID':
                        out.setdefault(o['keyword'], ['планировщик', o.get('code'), o.get('reason')])
        return out, tag
    if scope in ('rest', 'rest_all'):                        # rest_all (0.6): все годные, принятые без L3 (и с недостающим словом сида, и без)
        with gzip.open(os.path.join(base, f"{tag}-{slug}", 'result.jsonl.gz'), 'rt', encoding='utf-8') as g:
            for line in g:
                o = json.loads(line)
                if o.get('label') == 'VALID' and o.get('l3') is None and str(o.get('code')) in ('V', 'U') and (scope == 'rest_all' or lacks(seed, o['keyword'])):
                    out.setdefault(o['keyword'], ['цепочка', o.get('code'), o.get('reason')])
        return out, tag
    for t, src in ((tag, 'цепочка'), ('dobor', 'добор')):
        f = os.path.join(base, f"{t}-{slug}", 'result.jsonl.gz')
        if t and os.path.isfile(f):
            with gzip.open(f, 'rt', encoding='utf-8') as g:
                for line in g:
                    o = json.loads(line)
                    if o.get('label') == 'VALID' and (src == 'добор' or o.get('l3') is not None or str(o.get('code')) not in ('V', 'U')):
                        out.setdefault(o['keyword'], [src, o.get('code'), o.get('reason')])
    return out, tag


def context(base, seed, tag):
    """Что получает модель о сиде: из справки — только строка «Другое» (строки «Что ищет человек» и «То же самое» шире сида
    и спорят со строгой инструкцией); уточнения сида и их подтверждённые замены — те же, с какими ключи шли к L3 в цепочке."""
    slug, lines, quals, repl = slug_of(seed), [], [], {}
    try:
        m = json.load(open(os.path.join(base, f"{tag}-{slug}", 'meta.json'), encoding='utf-8'))
        lines, quals, repl = list(m.get('card_lines') or []), list(m.get('qualifiers') or []), dict(m.get('replacements') or {})
    except Exception:                                         # noqa: BLE001
        pass
    if not lines:
        card = json.load(open(os.path.join(base, 'cards', slug + '.json'), encoding='utf-8'))
        lines, quals = _l3.card_lines(card), list(card.get('qualifiers') or [])
    other = [ln for ln in lines if ln.lower().startswith('другое')]
    return {'lines': other}, quals, repl


def chunks(xs):
    """Первая порция малая — по ней меряется цена; дальше по 640 ключей (32 пачки). Потолок проверяется перед каждой порцией."""
    i, n = 0, 200
    while i < len(xs):
        yield xs[i:i + n]
        i, n = i + n, 640


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(); ap.add_argument('--out-base', required=True)
    a = ap.parse_args(argv)
    job = json.load(open(os.path.join(ROOT, 'ops', 'reclean_en_job.json'), encoding='utf-8'))
    t0, all_spent = time.time(), 0.0
    for stage in (job.get('stages') or [job.get('stage') or 'first']):   # 0.5: этапы подряд в одном запуске
        rc, spent = run_stage(dict(job, stage=stage), a.out_base, t0)
        all_spent += spent
        if rc:
            print(f"этап {stage} не пройден — дальше не идём", flush=True)
            break
    print(f"РАСХОД ЗАПУСКА ${all_spent:.4f}", flush=True)
    return 0


def run_stage(job, base, t0):
    """Один этап: first — строгая редакция; second — уточнённая на отклонённые первой; third — уточнённая ещё раз на возвращённые. → (0 или 1, расход)."""
    scope = job.get('scope') or 'l3'
    store_dir = os.path.join(base, 'reclean'); os.makedirs(store_dir, exist_ok=True)
    third = job.get('stage') == 'third'                      # 0.4: третий взгляд — только ключи, которые второй взгляд вернул (той же редакцией)
    second = job.get('stage') == 'second' or third           # 0.2: второй взгляд — только ключи, которые первая редакция удалила
    pname, sfx = (job.get('prompt') or 'strict2', '-third' if third else '-second') if second else ('strict1', '')
    psha = hashlib.sha256(_l3.PROMPTS[pname].encode('utf-8')).hexdigest()[:12]
    psha1 = hashlib.sha256(STRICT1.encode('utf-8')).hexdigest()[:12]
    print(f"{RECLEAN_EN_BUILD}; этап {job.get('stage')}; набор {scope}; инструкция {pname} {psha}", flush=True)
    pools = {}
    lim, must = int(job.get('limit') or 0), set(job.get('must') or [])
    for seed in job['seeds']:
        keys, tag = pool(base, seed, scope)
        if second:
            f1 = os.path.join(store_dir, slug_of(seed) + '.json')
            first = json.load(open(f1, encoding='utf-8')) if os.path.isfile(f1) else {}
            keys = {k: v for k, v in keys.items() if (first.get(k) or {}).get('p') == psha1 and (first.get(k) or {}).get('a') == 0}
            if third:                                         # возвращённые вторым взглядом: спросить ещё раз, в другом составе пачек
                f2 = os.path.join(store_dir, slug_of(seed) + '-second.json')
                sec = json.load(open(f2, encoding='utf-8')) if os.path.isfile(f2) else {}
                keys = {k: v for k, v in keys.items() if (sec.get(k) or {}).get('p') == psha and (sec.get(k) or {}).get('a') == 1}
        if lim:                                               # проба: часть ключей сида (по отпечатку) и ключи, названные отпечатками в задании
            ks = sorted(keys, key=lambda k: hashlib.sha256(('rc|' + k).encode('utf-8')).hexdigest())
            pick = set(ks[:lim]) | {k for k in keys if hashlib.sha256(k.encode('utf-8')).hexdigest()[:12] in must}
            print(f"проба: {slug_of(seed)} — {len(pick)} ключей из {len(keys)} (названных отпечатками {len(pick) - len(set(ks[:lim]))})", flush=True)
            keys = {k: keys[k] for k in pick}
        pools[seed] = (keys, tag)
    seeds = sorted(job['seeds'], key=lambda s: len(pools[s][0]))
    print(f"ключей на проверку: {sum(len(p[0]) for p in pools.values())}; по сидам {[len(pools[s][0]) for s in seeds]}", flush=True)
    if scope == 'planner' and not second:                    # 0.7: заодно — ответ планировщика на сид целиком (ключ, частота по странам): нужен для пересборки общей базы; только чтение
        for seed in job['seeds']:
            f = os.path.join(base, 'planner', slug_of(seed) + '.json.gz')
            if os.path.isfile(f):
                d = json.load(gzip.open(f, 'rt', encoding='utf-8'))
                export('planner-ideas-' + slug_of(seed), {'seed': seed, 'asked': d.get('asked') or seed, 'when': d.get('when'), 'ideas': d.get('ideas') or {}})
                print(f"планировщик {slug_of(seed)}: стран {len(d.get('ideas') or {})}, идей {[len(v) for v in (d.get('ideas') or {}).values()]}", flush=True)
    if not any(len(p[0]) for p in pools.values()):
        print('ключей на этом этапе нет', flush=True)
        return 0, 0.0
    spec, cap, spent, rate = None, 0.0, 0.0, None
    s0 = next((s for s in seeds if len(pools[s][0]) >= 5), seeds[0])
    for cand in job['models']:                                # первая модель, которая отвечает: проба одной пачкой
        card, quals, repl = context(base, s0, pools[s0][1])
        cfg = _l3.L3ConfigEN(model_spec=cand['spec'], fallback_spec='', prompt=pname, max_retries=1)
        ans, st = _l3.judge_keys(sorted(pools[s0][0])[:5], s0, card, quals, repl, cfg)
        ok = bool(ans) and all(x is not None for x in ans)
        print(f"проба {cand['spec']}: {'отвечает' if ok else 'не отвечает'}; ${float(st.get('cost_usd') or 0):.4f}; {str(st.get('errors') or '')[:160]}", flush=True)
        if ok:
            spec, cap, spent = cand['spec'], float(cand.get('budget_usd') or 'inf'), float(st.get('cost_usd') or 0)   # 0.5: без budget_usd потолка нет
            break
    if not spec:
        print('ни одна модель не отвечает — останов'); return 1, 0.0
    model = spec.partition(':')[0]
    print(f"проверяет {spec}; потолок ${cap:.2f}", flush=True)
    total, stopped = collections.Counter(), ''
    for seed in seeds:
        slug = slug_of(seed)
        keys, tag = pools[seed]
        card, quals, repl = context(base, seed, tag)
        path = os.path.join(store_dir, slug + sfx + '.json')
        saved = json.load(open(path, encoding='utf-8')) if os.path.isfile(path) else {}
        have = {k: v['a'] for k, v in saved.items() if v.get('p') == psha and v.get('m') == spec and v.get('a') is not None}
        need = sorted(k for k in keys if k not in have)
        cost_seed, errs = 0.0, []
        for part in chunks(need):
            est = len(part) * (rate if rate is not None else RATE.get(model, 0.4)) / 1000.0
            if spent + est * 1.15 > cap:
                stopped = f"потолок: потрачено ${spent:.2f} из ${cap:.2f}, следующая порция около ${est:.2f}"
                break
            cfg = _l3.L3ConfigEN(model_spec=spec, fallback_spec='', prompt=pname, threads=int(job.get('threads') or 32))
            ans, st = _l3.judge_keys(part, seed, card, quals, repl, cfg)
            cost = float(st.get('cost_usd') or 0)
            spent, cost_seed = spent + cost, cost_seed + cost
            errs += list(st.get('errors') or [])
            got = sum(1 for x in ans if x is not None)
            if got:
                rate = max(rate or 0.0, cost / got * 1000.0)
            for k, x in zip(part, ans):
                saved[k] = {'a': x, 'm': spec, 'p': psha}
                if x is not None:
                    have[k] = x
            tmp = path + '.tmp'
            with open(tmp, 'w', encoding='utf-8') as f:
                json.dump(saved, f, ensure_ascii=False)
            os.replace(tmp, path)
            if got * 2 < len(part):
                stopped = f"модель перестала отвечать: ответов {got} из {len(part)}"
                break
        rows = [[k, v[0], v[1], v[2], have.get(k)] for k, v in sorted(keys.items())]
        c = collections.Counter('оставлено' if r[4] == 1 else 'удалено' if r[4] == 0 else 'нет ответа' for r in rows)
        total.update(c)
        print(f"== {slug} ({tag}): на проверке {len(keys)}, из них добор {sum(1 for v in keys.values() if v[0] == 'добор')}; спрошено {len(need)}, готовых {len(keys) - len(need)}; "
              f"{dict(c)}; уточнения {quals}; замены {len(repl)}; ${cost_seed:.4f}, всего ${spent:.4f}, цена ${rate or 0:.3f} за 1000; {sorted(set(e[:90] for e in errs))[:2]}; {time.time() - t0:.0f} с", flush=True)
        export({'rest': 'rest', 'rest_all': 'all', 'planner': 'plan'}.get(scope, 'reclean') + ('3' if third else '2' if second else '') + '-' + slug, {'seed': seed, 'tag': tag, 'model': spec, 'prompt': psha, 'rows': rows})
        if stopped:
            break
    print(f"ИТОГ этапа {job.get('stage')}: {dict(total)}; РАСХОД ${spent:.4f} из ${cap:.2f}; модель {spec}; {'ОСТАНОВЛЕНО — ' + stopped if stopped else 'все сиды пройдены'}", flush=True)
    return (1 if stopped else 0), spent


if __name__ == '__main__':
    raise SystemExit(main())
