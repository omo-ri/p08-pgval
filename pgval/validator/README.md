# Офлайн-валидатор в Docker

Контракт и обычный запуск: [../README.md](../README.md).
Контейнер читает журналы, соединение с Kafka ему не требуется. Образ и Compose общие с [генератором](../generator/README.md); общая папка `runs` доступна валидатору только для чтения.

## Проверка двухуровневых окон

В `--minute-stats` и `--period-status` передаются JSONL со значениями из соответствующих топиков
одного запуска. Исполнитель читает `read_committed` и сохраняет каждую Kafka-запись по её
`(topic, partition, offset)` один раз. Одинаковые значения на разных offset сохраняются отдельно.
`--observed-inputs` сверяет с планом весь фактический `request`, включая хвост, по значениям
и кратностям. Расхождение даёт `invalid_input`. Без входного журнала результат относится к событиям плана.
Исполнитель передаёт `--complete` после закрытия проверяемого диапазона на **обоих** заданиях
по watermark всех участвующих разделов и сбора зафиксированного выхода с обоих топиков.
До подтверждения статус остаётся `incomplete`. [Команда для ручного примера](../../README.md#проверка-двухуровневых-окон)

Тот же пример запускается из корня репозитория через Compose.

```bash
mkdir -p runs reports
export PGVAL_UID="$(id -u)" PGVAL_GID="$(id -g)"
example=/data/pgval/validator/examples/two-level
docker compose -f pgval/compose.yaml build validator
docker compose -f pgval/compose.yaml run --rm validator \
  --plan "$example/plan.json" --minute-stats "$example/minute_stats.jsonl" \
  --period-status "$example/period_status.jsonl" --complete --report /reports/two-level-example.json
```

В ручном примере первый уровень собрал статистику трёх непустых минут с 1, 2 и 3 ответами 5xx.
Условие пользователя `status_counts.5xx <= 1` нарушено в двух минутах. При `m=1` и `n=2`
первый период получает `failed_minute_count=2` и `alert_level="crit"`. На 7 запросов
приходится 280 мс, среднее равно 40 мс, максимальный минутный p99 равен 160 мс.
Второй период начинается с восьмого запроса, содержит ноль нарушений и получает `ok`.
Если выбрать условие `p99_response_time <= 100` и те же пороги, в первом периоде его нарушает
одна минута и результатом становится `warn`. Оба правила используют одни и те же `minute_stats`.
[План и ручные ответы](examples/two-level/) · [Формат условия](../PLAN.md#условие-для-минуты-и-результат-за-период)

Отрицательный тест удаляет третью минуту и пересчитывает фактический период по оставшимся
четырём запросам. Чекер обнаруживает три пропущенных запроса на первой ступени. На второй
он отмечает пропущенную минуту, одно нарушение вместо двух и уровень `warn` при ожидаемом
`crit`. [Тесты Oracle и чекера](tests/unit/test_two_level.py)

Отчёт содержит отдельные результаты в `levels.minute_stats` и `levels.period_status`.
Доля `correct_result_fraction` учитывает ожидаемые окна с ровно одной верной записью.
В `issues` указаны начало окна, пропуски и лишние вклады с кратностями и расхождения по полям.
На первом уровне вкладом считается ID запроса, на втором — начало минуты.
Порядок элементов и записей произвольный. Средние сравниваются без округления с абсолютным
допуском `1e-9` мс и относительным `1e-12`. Остальные метрики сравниваются точно.
`permitted_repeated_results` считает дополнительные допустимые копии в A1.
Код завершения 0 означает `pass`, код 1 сопровождает `fail`, `incomplete` и `invalid_input`.

## Проверка нового плана v2

После выполнения плана SST исполнителем в папке запуска должны находиться `plan.json`,
фактический вход `click.jsonl` и выходные журналы. Из корня репозитория:

```bash
mkdir -p runs reports
export PGVAL_UID=$(id -u) PGVAL_GID=$(id -g)
docker compose -f pgval/compose.yaml build validator
docker compose -f pgval/compose.yaml run --rm validator \
  --plan /runs/sst-001/plan.json \
  --observed-inputs /runs/sst-001/click.jsonl \
  --outputs /runs/sst-001/output.jsonl \
  --late-outputs /runs/sst-001/lateOutput.jsonl \
  --complete --report /reports/sst-001-validation.json
```

События берутся из плана, отдельный `--inputs` не нужен. Если он передан, журнал
отправки дополнительно сверяется с планом. `--observed-inputs` сверяет фактический
вход Kafka; без него проверяется только соответствие выхода запланированному входу.
`--complete` означает, что вызывающая сторона подтвердила финализацию и полный сбор.
При запланированном отказе `fault_execution=not_checked`: проверка правильности
результата не подтверждает выполнение отказа.

## Проверка архивного запуска v1

Для старого плана события читаются из обязательного `--inputs`.
Следующая команда работает на сохранённом архиве без запуска Kafka и Flink:

```bash
mkdir -p runs reports
export PGVAL_UID=$(id -u) PGVAL_GID=$(id -g)
docker compose -f pgval/compose.yaml build
docker compose -f pgval/compose.yaml run --rm validator \
  --plan /data/pgval/validator/examples/sst-archive-plan.json \
  --inputs /data/pgval/app/checks/sst-gen/results/20261103T155921/input.tsv \
  --outputs /data/pgval/app/checks/sst-gen/results/20261103T155921/output.jsonl \
  --late-outputs /data/pgval/app/checks/sst-gen/results/20261103T155921/lateOutput.jsonl \
  --complete --report /reports/validation.json
```

Репозиторий монтируется только для чтения, `reports` — для записи; сеть отключена.
Код возврата 0 — pass, 1 — fail/incomplete/invalid_input. Полный результат сохраняется в JSON.

## Доступ к Docker

Docker — основной способ запуска валидатора в стенде. Если `docker version`
показывает `permission denied` для `/var/run/docker.sock`, проверьте:

```bash
systemctl is-active docker
ls -l /var/run/docker.sock
id -nG
sudo docker version
```

В проверенной среде daemon работает, сокет принадлежит `root:docker`,
а пользователь не входит в группу `docker`. Доступ через `sudo` работает.
Для команд выше можно использовать:

```bash
sudo docker compose -f pgval/compose.yaml build
sudo env PGVAL_UID="$(id -u)" PGVAL_GID="$(id -g)" \
  docker compose -f pgval/compose.yaml run --rm validator \
  --plan /data/pgval/validator/examples/sst-archive-plan.json \
  --inputs /data/pgval/app/checks/sst-gen/results/20261103T155921/input.tsv \
  --outputs /data/pgval/app/checks/sst-gen/results/20261103T155921/output.jsonl \
  --late-outputs /data/pgval/app/checks/sst-gen/results/20261103T155921/lateOutput.jsonl \
  --complete --report /reports/docker-validation.json
```

UID/GID передаются контейнеру, чтобы отчёт принадлежал текущему пользователю.
Сборка и этот запуск проверены: `pass`, 60/60 окон, без пропусков и лишних вкладов.
Права сокета и состав групп не изменялись.

## Описание применения генеративной модели

Участник «Валидатор» использовал OpenAI Codex (модель GPT-6) для помощи в разработке
Oracle и чекера двухуровневых окон. Работа с моделью включала сверку форматов сообщений
из PR #2 с планом v2, подготовку контрольного примера и тестов, проверку результатов по журналам.
