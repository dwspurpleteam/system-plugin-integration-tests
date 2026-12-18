# Production acceptance, 18 декабря 2026

Пять профилей прошли. `burst_20` воспроизвёл задержку активаций. Попытку запуска `burst` остановила проверка памяти до создания тестовых звонков.

| Профиль | Итог | Без ошибок | Webhook p95 / p99, мс | Отчёт |
|---|---|---:|---:|---|
| smoke | PASS | 2/2 | 16,88 / 16,88 | [HTML](smoke/reports/latest.html) · [JSON](smoke/reports/latest.json) |
| load | PASS | 100/100 | 15,76 / 26,98 | [HTML](load/reports/latest.html) · [JSON](load/reports/latest.json) |
| idempotency | PASS | 50/50 | 10,54 / 19,51 | [HTML](idempotency/reports/latest.html) · [JSON](idempotency/reports/latest.json) |
| out_of_order | PASS | 50/50 | 11,98 / 17,01 | [HTML](out_of_order/reports/latest.html) · [JSON](out_of_order/reports/latest.json) |
| soak | PASS | 200/200 | 6,54 / 10,69 | [HTML](soak/reports/latest.html) · [JSON](soak/reports/latest.json) |
| burst_20 | FAIL | 279/300 | 23,82 / 39,36 | [HTML](burst_20/reports/latest.html) · [JSON](burst_20/reports/latest.json) |
| burst | Не запущен | — | — | [Журнал](burst/runner.log) |

## Почему упал burst_20

В прогоне `e441c6411243` 21 из 300 активаций оставалась в `ACTIVATING` после дедлайна 15 секунд. Все 21 достигли `ACTIVE` на 7,72–8,22 секунды позже дедлайна и после деактивации дошли до `STOPPED`.

После таймаута тест пропустил отправку 11 событий на звонок и проверку финального состояния Attendance. Поэтому отправлено 3069 из 3300 событий. Ошибка `plugin_not_ended` в этих 21 случаях означает пропущенную проверку. Задержки отправленных webhook уложились в лимиты. После прогона проверенные контейнеры были healthy, без перезапусков и OOM.

В журналах Plugin Manager по каждой из 21 активации видны три попытки `ACTIVATE`. Интервалы между попытками составили около 6 и 16 секунд. Код развёрнутого коммита задаёт задержки повторов 5 и 15 секунд, а планировщик забирает задачи раз в секунду. Например, для `bd581376-b547-4f5b-8bd8-040b8070e260` Attendance сообщил о готовности примерно через 0,33 секунды после того, как Manager взял третью попытку. [Обработчик активации](https://github.com/dwspurpleteam/plugin-manager-service/blob/612e028c43dcb23dad85f1f470306d19565dd0b9/src/main/kotlin/ru/itmo/pluginmanager/worker/activation/DefaultActivationProcessor.kt)

Исход первых двух попыток не сохранился в доступных журналах. Для диагностики нужно логировать этап, код ошибки и время следующей попытки в ветке повтора, а в HTTP-доставке различать отказ по статусу, таймаут и ошибку соединения. Если 15 секунд являются требованием к продукту, расписание повторов нужно согласовать с ним, поскольку одни только паузы занимают 20 секунд.

## Почему не запустился burst

Штатный порог для 50 workers составляет 1280 MiB доступной памяти. После отказа на сервере было 1147 MiB. Runner завершился до вызова Python, поэтому HTML и JSON для этого профиля отсутствуют. По этому запуску сравнить нагрузку на Manager при 20 и 50 workers нельзя.
