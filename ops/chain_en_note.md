Задания для ops/chain_en_run.sh (файл ops/chain_en_job.json)
- seeds — какие сиды гнать; tag — имя папки итога out/<tag>-<сид>;
- paid — платные слои по порядку: l25 (судья Luna), l3 (сильная модель на спорных), control (второе мнение по всем ключам и
  арбитры на расхождениях, filters/l3_control_en.py), groups (темы целиком, filters/group_check_en.py);
- tails: true — вторая часть справки: другие названия предмета и замены уточнения из самих запросов (filters/seed_tails_en.py);
- rescue: true — вернуть из мусора ключи, где предмет или действие названы другим словом (filters/rescue_names_en.py);
- twins: true — ключи из одних и тех же слов в одну корзину (filters/twins_en.py), бесплатно;
- budget_usd — потолок расхода за запуск; повторный прогон без правок стоит ноль: ответы моделей хранятся по ключам;
- new_card, new_tails, new_rescue, new_groups — написать соответствующую часть заново (после этого ключи оплачиваются снова);
- keep_glue — вернуть в цепочку ключи с местами, подставленными Google (только для сверки с прежними итогами);
- force_pre — пересчитать пре-фильтр; stage: pre — только пре-фильтр;
- l3_model, l3_prompt, l25_prompt — другая модель или редакция инструкции; scores — печатать оценки парсинга.

Рабочий набор на 23.12.2026 (итог w6): paid = l25, l3, control, groups; tails, rescue, twins = true.
Версии: pre_en_0.6, l0_en_0.6, l15_en_0.9, l2_en_0.5, l25_en_0.9 (судья v2), tails_en_0.2, rescue_en_0.2, l3_en_0.1 (rules2),
control_en_0.2, groups_en_0.3, twins_en_0.1, chain_run_en_0.7. Самопроверки: python -m parser.<имя>_selftest_en.
