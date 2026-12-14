# Physical qualification: план для 3 ноутбуков
Выполняется оператором на физических устройствах. Ни один локальный процессный эксперимент не засчитывается как физический. Используйте [быстрый запуск](HOME_QUICK_START_RU.md), [manifest](HARDWARE_MANIFEST_TEMPLATE.md). `python` замените на `py -3` или `python3` при необходимости. Все пути примеров относительно корня проекта. Для каждого запуска новое имя файла; существующий лог не перезаписывается.

## Этап A. Индивидуальный baseline (на всех трёх ноутбуках отдельно)
Остановить worker и coordinator на тестируемом устройстве; в идеале все другие измерения остановить. На fast:
```
python examples/home_bench.py --mode local --profile smoke --slots 2 --repeats 3 --label fast-local-smoke --output evidence/fast-local-smoke.jsonl
python examples/home_bench.py --mode local --profile home --slots 2 --repeats 10 --label fast-local --output evidence/fast-local.jsonl
```
На weak1/weak2: `--slots 1`, индивидуальные label и output (`weak1-local`, `weak2-local`). При наличии ресурсов отдельно измерить максимально разумное число слотов fast (не более доступных CPU) — иначе нельзя утверждать превосходство над сильным локальным baseline. Не использовать больше слотов, чем владелец разрешил. Опциональный локальный внешний baseline: установить joblib в отдельное виртуальное окружение, добавить `--joblib`; версия автоматически попадёт в лог. Нельзя сравнивать joblib с кластером как конкурентный распределённый runtime: это локальный baseline. Ray/Dask пока не экспериментально сравнены. `--profile home` включает одинаковые задачи для всех конфигураций (integral fine/coarse, montecarlo, stockout 100k/500k/2m). `smoke` — короткий отдельный профиль, `long` — 10m simulated months. Не сравнивать разные профили/size/chunk. Сохраняются warmup и измеряемые повторы, результаты, CPU-time, IQR в анализаторе. Измерение включает выполнение и сбор, но у локального режима заранее разбита задача и пул прогрет; кластер включает submit, dispatch, транспорт, persistence, polling, но исключает подготовку и перепроверку; оба режима повторно используют процессы. Пауза по умолчанию 2 с; увеличьте `--cooldown` для охлаждения при необходимости и используйте одинаково.

## Этап B. Физический масштаб 1/2/3
Координатор постоянно на fast. Все тесты с TLS, `fixed`, одинаковыми slot limits, lease 8, без иных клиентов/dashboard во время точных измерений. Подключите нужных workers, остановите остальных `leave`, дождитесь истечения lease и проверяйте `status` (exact online set обязателен). На fast:
```
python examples/home_bench.py --mode cluster --config ../dc-private/coordinator --nodes fast --profile smoke --repeats 3 --label one-smoke --output evidence/one-smoke.jsonl
python examples/home_bench.py --mode cluster --config ../dc-private/coordinator --nodes fast weak1 --profile smoke --repeats 3 --label two-smoke --output evidence/two-smoke.jsonl
python examples/home_bench.py --mode cluster --config ../dc-private/coordinator --nodes fast weak1 weak2 --profile smoke --repeats 3 --label three-smoke --output evidence/three-smoke.jsonl
```
Для основного эксперимента повторить с `--profile home --repeats 10`, labels `one`, `two`, `three`, files `one.jsonl`, `two.jsonl`, `three.jsonl`. Желательно чередовать порядок блоков 1/2/3 между независимыми сессиями (например 1-3-2, 3-2-1, 2-1-3), записать номер сессии и порядок, не выбирать только лучшие прогоны. Внутри каждого блока порядок условий рандомизирован с фиксированным seed; первая попытка по каждому case — warmup. Для режима 2 устройств повторить с `fast weak2`, если мощности слабых различаются. Начать с 1+1+1 слотов отдельным блоком для равного числа процессов на узел, затем 2+1+1 как рабочая конфигурация. Не смешивать labels. Учитывать, что coordinator одновременно использует ресурсы fast. Можно отдельно сделать fast coordinator-only + 2 weak workers, но это другая топология.

## Этап C. Отказы, reconnect и восстановление coordinator
Не смешивать с обычными измерениями. Запустить все 3 workers, проверить status. На fast:
```
python examples/home_fault.py --config ../dc-private/coordinator --nodes fast weak1 weak2 --fault worker --target weak1 --output evidence/fault-weak1-r01.jsonl
```
После `ACTION NOW` отключить Wi-Fi на weak1 или принудительно завершить его worker (не graceful leave); не выключать питание всего устройства. Записать фактическое UTC действия (не момент prompt), когда устройство снова подключено; держать weak1 offline до завершения. Job должен иметь retries, результат verified, audit OK. Если не успели отключить, job завершился до retry или нет offline observation — попытка не засчитана; сохранить её. Подключить сеть, при необходимости снова `join`, проверить статус и повторную задачу `home_bench --profile smoke --repeats 1` с тремя узлами, отдельный лог. Повторить минимум 3 раза; отдельно Wi-Fi loss и process stop. Отметить per-node вклад до/после и время от фактического действия до first retry, reassignment, completion. `home_fault` записывает polling, события, task rows, но не может сам знать физическое действие; синхронизировать часы устройств.

Coordinator restart: на fast оставить runner и workers, в терминале coordinator после prompt нажать Ctrl+C, подождать 12 с (lease 8), запустить `home.py server ../dc-private/coordinator` с прежним DB и сертификатом. Не удалять DB и не запускать init. Runner переживает временный сетевой отказ.
```
python examples/home_fault.py --config ../dc-private/coordinator --nodes fast weak1 weak2 --fault coordinator --output evidence/fault-coordinator-r01.jsonl
```
Три повторения, отметить UTC stop/start, downtime и правильность job. Это recovery после рестарта, не HA/failover. Если запуск не прошёл, сохранить вывод, не объявлять PASS.

## Этап D. Длительная работа и сеть
```
python examples/home_bench.py --mode cluster --config ../dc-private/coordinator --nodes fast weak1 weak2 --profile long --repeats 3 --label long-three --output evidence/long-three.jsonl
```
10m stockout trials, с отдельной полной валидацией. Следить за температурой, вентиляцией, RSS/CPU в Task Manager/Activity Monitor/top; фиксировать потребление до/во время/после, power mode, throttling, время сна. При дискомфорте владельца/перегреве прекратить. Записать network ping RTT/loss до/после на каждом узле (20 пакетов: Windows `ping -n 20 IP`, macOS/Linux `ping -c 20 IP`). При наличии Ethernet повторить фиксированную конфигурацию на Wi-Fi и wired; не изменять сеть чужих пользователей, не искусственно ухудшать интернет. В логах `worker_http_body_bytes` — тело JSON, НЕ TLS/IP bytes; status RTT — запрос приложения, НЕ ping; task CPU fraction — сумма CPU успешных задач / nominal slot wall time, НЕ host CPU utilization. Для полной RAM/CPU/traffic измерять ОС отдельно. Fault timings не входят в baseline. Не делать вывод о WAN из LAN.

## Этап E. Анализ и приёмка
Собрать JSONL всех ноутбуков в одну папку, без секретов. На fast (пример):
```
python examples/analyze_home.py evidence/fast-local.jsonl evidence/weak1-local.jsonl evidence/weak2-local.jsonl evidence/one.jsonl evidence/two.jsonl evidence/three.jsonl --reference-label fast-local --out evidence/home-summary.csv
```
Медианы, IQR, min/max, throughput, номинальное slot efficiency, JSON overhead. Для heterogeneous cluster эффективность на слот НЕ равна эффективности одинаковых CPU; сравнить с суммой индивидуальных скоростей на тех же размерах (T_cluster throughput / sum(T_device throughput), с согласованной топологией). Сравнить также T_fast multiprocessing / T_cluster, а не только serial. Per-node raw rows показывают доли задач, items, CPU-time. Привести failed runs, не удалять; при прерывании файл содержит частичный лог. Нужны attestations трех физических устройств, verified/audit, retries после worker disconnect, rejoin, persistent coordinator recovery, long job, документированная ОС; затем независимая установка и повтор. До этого статус RC. Если ускорения относительно fast pool нет, это результат, а не повод менять baseline. Не делать универсальных выводов из n=3.
