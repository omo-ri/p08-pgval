# P08 PGVal: сквозная проверка гарантий потоковой обработки

**Проектное задание:** P08. PGVal, `project-tasks/p08-pgval.md` в [репозитории курса](https://distsys.ru/osukhoroslov/nis2)

**Участники:**

- Ван Петр
- Долгий Александр
- Заварин Александр

**Исходный артефакт:** [jawadtahir/DSPF-BM@d74c9b80a3a1](https://github.com/jawadtahir/DSPF-BM/tree/d74c9b80a3a1) (Apache-2.0). Код артефакта в репозиторий не копируется.

## Сокращённый запуск

Команды технических проверок первой точки: [nis/checkpoints/01.md](nis/checkpoints/01.md).

Нужны Docker с Compose и клон `jawadtahir/DSPF-BM` на ревизии `d74c9b80a3a1` в `~/repos/DSPF-BM` (или путь в `DSPF_BM`).

```bash
pgval/app/baseline/build.sh          # сборка задания Flink автора -> pgval/app/target/topology.jar
docker compose -f pgval/app/compose.yaml up -d --wait   # стенд + SST; PG=a1 для at-least-once
pgval/app/checks/sst-small/run.sh    # чистый стенд + SST (E1) + малый пример с известным ответом
```

## Проверка прототипа исполнителя

Из корня репозитория в Linux или WSL:

```bash
bash pgval/executor/demo/check.sh runs/executor-demo
```

Команда собирает Java-цель, проверяет обычный запуск и SIGKILL на барьере перед ответом, затем сохраняет сводки и журналы. [Протокол и материалы](pgval/executor/README.md)

## Генерация плана теста

Генератор и независимый валидатор запускаются одноразовыми контейнерами из общего образа:

```bash
mkdir -p runs reports
export PGVAL_UID=$(id -u) PGVAL_GID=$(id -g)
docker compose -f pgval/compose.yaml build generator
docker compose -f pgval/compose.yaml run --rm generator \
  --generator sst-uniform --windows 2 --pages 2 --events-per-window 10 \
  --out-dir /runs/sst-001
```

Результат — `runs/sst-001/plan.json` с параметрами, событиями и действиями.
[Формат плана v2](pgval/PLAN.md), [добавление описаний отказов](pgval/generator/README.md#план-с-отказом),
[запуск валидатора](pgval/validator/README.md). План v2 можно выполнить на живом стенде
командой `python -m pgval.executor kafka`. [Команды для SST](pgval/executor/KAFKA.md)
При недоступном Docker-сокете см. [запуск через sudo](pgval/validator/README.md#доступ-к-docker).

## Проверка двухуровневых окон

Из корня репозитория запустите чекер на плане v2 и двух выходах, рассчитанных вручную.
Для примера достаточно Python 3.12.

```bash
example=pgval/validator/examples/two-level
mkdir -p reports
python3 -m pgval.validator --plan "$example/plan.json" \
  --minute-stats "$example/minute_stats.jsonl" --period-status "$example/period_status.jsonl" \
  --complete --report reports/two-level-example.json
```

Ожидается `pass` для 4 минутных и 2 десятиминутных окон. Для проверки прогона на стенде
передайте два журнала Kafka исполнителя и добавьте `--observed-inputs` с журналом `request`.
[Допущения о плане](pgval/PLAN.md#рабочий-контракт-двухуровневых-окон) · [Чтение отчёта](pgval/validator/README.md#проверка-двухуровневых-окон)

## Сквозной запуск КТ-2

Тот же ручной план можно выполнить на живом стенде. Из корня репозитория в Bash с Python 3.12 и Docker Compose 2.24.4+ выполните:

```bash
python3 -m pip install -r pgval/executor/requirements.txt
bash pgval/app/job/build.sh http
python3 -m pgval.executor kafka --profile pgval/app/http-profile.json \
  --plan pgval/validator/examples/two-level/plan.json --out runs/kt2-hand
python3 -m pgval.executor.audit --run runs/kt2-hand
```

Файл `runs/kt2-hand/validation.json` содержит вердикты для 4 измеряемых минут и 2 периодов. Исполнитель сохраняет фактический вход, подтверждённый выход, журнал отказов и подтверждение финализации.

Для повтора демонстрации со стадийным рестартом после сборки выполните сохранённый план. Ожидается подтверждённый рестарт TaskManager, совпадение 600 минут и 60 периодов с эталоном и вердикт аудита `pass`.

```bash
evidence=nis/checkpoints/evidence/kt2
python3 -m pgval.executor kafka --profile pgval/app/http-profile.json \
  --plan "$evidence/s11-stage/plan.json" --out runs/kt2-stage-replay
python3 -m pgval.executor.audit --run runs/kt2-stage-replay
```

Для сравнительной серии укажите новый каталог запуска.

```bash
python3 -u -m pgval.experiments.kt2_series --out runs/kt2-series --seeds 11 22 33
python3 -m pgval.experiments.kt2_results --series runs/kt2-series --out runs/kt2-tables
```

### Проверка сохранённых прогонов КТ-2

Для аудита и пересчёта по опубликованным данным достаточно Python 3.12. [Описание файлов и контрольная сумма архива](nis/checkpoints/evidence/kt2/README.md)

```bash
evidence=nis/checkpoints/evidence/kt2
python3 -m pgval.executor.audit --run "$evidence/s11-stage"
python3 -m zipfile -e "$evidence/series-data.zip" runs/kt2-published
python3 -m pgval.experiments.kt2_results --series runs/kt2-published --out runs/kt2-rebuilt
```

[Результаты КТ-2](nis/checkpoints/02.md) · [Описание выходов Flink](docs/topology-two-level.md) · [Файлы исполнителя](pgval/executor/KAFKA.md)

## Навигация

- [Описание проекта](nis/project.md)
- [План эксперимента](nis/experiment-plan.md)
- [Контрольная точка 1](nis/checkpoints/01.md)
- [Контрольная точка 2](nis/checkpoints/02.md)
- [Требования курса](requirements/README.md)
- [pgval/](pgval/README.md) — приложение и baseline, прототипы исполнителя, генератора и валидатора.
