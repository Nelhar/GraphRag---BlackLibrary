# Black Library · GraphRAG

**Версия [0.2.1](VERSION)** · [![License BLNC-1.0](docs/blnc.svg)](LICENSE) · [Аудит](AUDIT.md) · [Изменения](CHANGELOG.md)

**[Условия использования · License](LICENSE)**

Перед первым некоммерческим запуском, включая тесты и форки, один раз отправьте на [edandarkheart@gmail.com](mailto:edandarkheart@gmail.com) имя, псевдоним или название организации, версию или обозначение форка и краткую цель. Ждать ответа не нужно. Некоммерческие форки без запуска можно создавать и дорабатывать без уведомления. Распространяйте их бесплатно с исходниками и этой лицензией. Коммерческое использование, включая внутренние пилоты компаний, требует предварительного письменного соглашения.

Before the first noncommercial run, including tests and Forks, email [edandarkheart@gmail.com](mailto:edandarkheart@gmail.com) once with your name, pseudonym or organization, version or Fork identifier and brief purpose. No reply is required. Noncommercial forking and editing without execution require no notice. Share Forks free of charge with source and this license. Commercial use, including internal company pilots, requires a prior written agreement.

Ранее предоставленные права по [GPLv3](https://github.com/Nelhar/GraphRag---BlackLibrary/blob/ad0caa06da41c80f94846a08fb9377d5cae6c4cb/LICENSE) сохраняются. Prior GPLv3 grants remain in effect. The English license text controls where permitted by law.

Локальный сервер инструментов MCP для поиска по текстам и графу знаний. Клиент передаёт текст, описания изображений, утверждения и структурированные связи. Сервер возвращает фрагменты, идентификаторы и соседей графа. Ответ пользователю формирует подключённый клиент. Ollama в этом проекте вычисляет эмбеддинги.

Например, для вопроса «Какие системы затронет изменение события заказа?» сначала найдите описание события через `kb_search`, затем получите полный текст через `kb_fetch` и проверьте связи через `kb_neighbors`. Зависимости будут видны, если они уже внесены в граф. Соседство само по себе не доказывает использование конкретного поля.

В поставке есть код, схема, минимальный словарь и синтетические тесты. Корпус, готовый граф, веса модели и персональные настройки нужно предоставить отдельно. Автоматического чтения файлов по URI, OCR и генерации сущностей языковой моделью в сервере нет.

**Обновление 0.2.1.** В очереди решение и задание сохраняются до отправки. Обновляйте CLI и модули MCP вместе: старые процессы необходимо остановить до переключения. [Изменения и переход](docs/releases/0.2.1.md) · [Следующий этап: Observatory](docs/OBSERVATORY.md).

## Архитектура

```mermaid
flowchart LR
    Client["Клиент MCP"] -->|HTTP + Bearer| API["MCP и оркестратор"]
    API <--> L1["SQLite + sqlite-vec"]
    API --> O["Ollama · bge-m3"]
    API -->|ingest| K["Kafka"]
    K --> N["worker-neo4j"]
    K --> C["worker-clickhouse"]
    K --> E["worker-enrich"]
    N --> G[("Neo4j")]
    C --> T[("ClickHouse")]
    N --> O
    C --> O
    E -->|читает| G
    E -->|NEXT и MENTIONS| K
    N --> D["Kafka DLQ"]
    C --> D
    E --> D
    D -->|журнал отказов| L1
    API -. direct .-> G
    API -. direct .-> T
```

| Каталог | Назначение |
| --- | --- |
| [mcp](mcp/) | HTTP, права, очередь подтверждений, чанкинг, учёт партий, оркестрация |
| [common](common/) | Идентификаторы, качество, разделы, эмбеддинги, запросы и обогащение |
| [workers](workers/) | Обработка событий, повторы, запись в БД и ответы на запросы |
| [scripts](scripts/) | Инициализация, диагностика, импорт, пересчёт графа и обслуживание |
| [config](config/), [packs](packs/) | Профили доступа и допустимые типы сущностей и связей |
| [tests](tests/) | Автономные тесты, включая FastMCP, SQLite и имитацию отказов |

## Первый запуск

Нужны Docker с Linux-контейнерами и Compose v2 или новее, Bash, curl и Python 3.12. На Windows используйте Docker Desktop и Git Bash из корня репозитория. Для сборки нужны доступ к реестру образов, PyPI и словарю tiktoken, для модели — доступ к Ollama. Первый запуск на CPU может быть медленным.

**Используйте свободные порты.** Compose-проект называется `blacklibrary`. На 127.0.0.1 публикуются MCP 8765, Neo4j 7474 и 7687, ClickHouse 8123 и 9000, Ollama 11434. В кандидате 0.2.2 Kafka доступна только внутри сети проекта с mTLS. Если уже работает другой стек на этих портах, выберите отдельный хост или ВМ. Не подключайте к нему скрипты этой копии. Для параллельного запуска недостаточно сменить имя Compose.

### 1. Создайте локальную конфигурацию

В новом каталоге следующая команда создаёт `.env` с тремя независимыми случайными значениями. Существующий файл останется целым. Храните его как секрет. Скрипты Bash выполняют `source .env`, поэтому используйте только доверенный файл с LF и простыми значениями без shell-команд.

```bash
umask 077
python - <<'PY'
from pathlib import Path
import secrets
lines = Path(".env.example").read_text(encoding="utf-8").splitlines()
with open(".env", "x", encoding="utf-8", newline="\n") as out:
    for line in lines:
        if line in {"NEO4J_PASSWORD=", "CLICKHOUSE_PASSWORD=", "GRAPHRAG_MCP_TOKEN="}:
            line += secrets.token_hex(32)
        print(line, file=out)
PY
docker compose config -q
```

Из корня репозитория до запуска и в каждой новой сессии экспортируйте `COMPOSE_PROJECT_NAME` с точным именем выбранного проекта и `COMPOSE_FILE` с полным набором файлов (для CPU без переопределений — `export COMPOSE_FILE=docker-compose.yml`). Укажите все override явно, без `compose.tools.yaml`: `approve.sh` и `enrich.sh` добавляют его сами и отказывают без этих переменных в оболочке. Одной записи в `.env` недостаточно. Для NVIDIA при настроенном доступе Docker к GPU используйте следующий список файлов.

```bash
export COMPOSE_FILE="docker-compose.yml:compose.gpu.yaml"
export COMPOSE_PATH_SEPARATOR=:
docker compose config -q
```

### 2. Подготовьте инфраструктуру

Кандидат 0.2.2: только для чистой установки. Не подключайте тома предыдущей версии. До первого `up` подготовьте отдельный закрытый каталог ключей вне Git, установите в окружение оператора `cryptography==51.0.1`, задайте `BL_KAFKA_PKI_DIR` абсолютным путём к **новому** каталогу и экспортируйте его для всех вызовов Compose. Проверьте владельцев файлов по [инструкции генератора](scripts/kafka_pki.py). Сертификаты лабораторные, на 30 дней; смена CA требует согласованного обновления всех ролей. Прежние клиенты без сертификата несовместимы. Не выдавайте доступ к Docker пользователям MCP.

```bash
python scripts/kafka_pki.py "${BL_KAFKA_PKI_DIR:?set private output path}"
# Проверить доступ каждого контейнерного UID только к его каталогу до запуска.
docker compose build
docker compose -f docker-compose.yml -f compose.tools.yaml --profile tools build bl-inject bl-approve bl-maint
docker compose up -d --wait kafka neo4j clickhouse ollama
bash scripts/kafka_acl.sh
bash scripts/create_topics.sh
docker compose exec -T ollama ollama pull bge-m3
curl -fsS http://127.0.0.1:11434/api/tags
```

Скопируйте полное поле `digest` нужной модели из ответа в `EMBED_MODEL_DIGEST` в локальном `.env`. Пустое значение отключает сверку весов. До старта потребителей Kafka может ещё не создать `__consumer_offsets`. Проверьте этот топик повторно после запуска.

### 3. Создайте схемы и запустите обработчики

```bash
docker compose up -d mcp
bash scripts/init_schemas.sh
docker compose up -d worker-neo4j worker-clickhouse worker-enrich
docker compose ps
curl -fsS http://127.0.0.1:8765/health
bash scripts/verify.sh
```

Скрипт схем использует контейнер MCP для SQLite. При первом запуске дождитесь готовности БД и индексов. Если MCP перезапускается, проверьте `docker compose logs --tail 60 mcp` и совпадение digest. У работающего HTTP-процесса `/health` возвращает `status=ok`, модель, размерность и список паков. Готовность всех хранилищ проверяйте отдельно. Отсутствие снимка enrichment на новой базе ожидаемо.

## Настройки и доступ

| Переменная | Значение и эффект |
| --- | --- |
| `NEO4J_PASSWORD`, `CLICKHOUSE_PASSWORD` | Обязательны. Изменение файла само по себе не меняет пароль в существующей базе |
| `GRAPHRAG_MCP_TOKEN` | Обязательный токен административного профиля claude в Compose |
| `GRAPHRAG_TOKEN_LOCAL` | Отдельный токен для чтения. Пустое значение отключает профиль |
| `GRAPHRAG_TOKEN_*` | Остальные профили описаны в [agents.yaml](config/agents.yaml). Для каждого нужен уникальный секрет |
| `EMBED_MODEL`, `EMBED_DIM` | По умолчанию bge-m3 и 1024. Согласуйте с индексами, SQLite и ограничением ClickHouse |
| `READ_MODE` | `auto`, `kafka` или `direct`. Записи MCP всегда идут через Kafka после одобрения |
| `QUERY_TIMEOUT_MS`, `QUERY_CONCURRENCY` | 8000 мс ожидания веток, 4 потока на ответчик. Время подготовки запроса и получения эмбеддинга отдельно |
| `KAFKA_RETENTION_MS`, `KAFKA_RETENTION_BYTES` | При создании топиков 7 суток и 2 ГиБ на партицию. Для DLQ срок 30 суток через `KAFKA_DLQ_RETENTION_MS`. Лимит размера действует независимо |

В клиенте с поддержкой Streamable HTTP задайте URL `http://127.0.0.1:8765/mcp` и заголовок `Authorization: Bearer *** токена>`. Клиент сам подставляет секрет. Без токена запрос к MCP должен вернуть HTTP 401. Для обычного поиска выдавайте профиль `read`. Профиль local по умолчанию видит личные утверждения. Настройте `share_personal` до выдачи доступа. Это фильтр утверждений, полноценной изоляции документов между пользователями нет.

Профиль `write` добавляет запись, `admin` разрешает удаление. В режиме `client` подтверждение обеспечивает клиент. Режим `queue` оставляет запись в SQLite до решения человека, `elicit` запрашивает решение и при отсутствии поддержки использует очередь. Для недоверенного клиента не выдавайте административный токен. После смены переменных пересоздайте затронутые контейнеры через `docker compose up -d`.

## Проверка на собственном примере

Вызовите через MCP инструмент `kb_ingest_document` с аргументами ниже на отдельной тестовой базе. Этот вызов создаёт данные. Параметр URI служит стабильным идентификатором.

```json
{
  "uri": "example://demo/orders-v1",
  "title": "События заказов",
  "text": "Сервис заказов отправляет событие после подтверждения заказа. Сервис доставки читает событие и сохраняет номер заказа, чтобы подготовить отправку.",
  "entities": [{"name": "Сервис заказов", "kind": "technology"}]
}
```

1. Если получен `pending_approval`, просмотрите запрос через `bash scripts/approve.sh list` и `bash scripts/approve.sh show ID`. Команда `bash scripts/approve.sh approve ID` запрашивает одобрение и отправку. См. [порядок восстановления](docs/approval-021.md): одобрение само по себе не подтверждает доставку. Для отказа используйте `bash scripts/approve.sh reject ID "причина"`.
2. Передайте полученный `batch_id` в `kb_ingest_status`. Проверьте `pending`, `done`, `failed` и журнал отказов. Статус v1 отражает наличие части ожидаемых идентификаторов. Даже `done=1, pending=0, failed=0` не доказывает готовность графа, актуальность метаданных или отсутствие старых фрагментов. Не продолжайте импорт автоматически и не удаляйте оригинал по этим счётчикам. Сверяйте обе БД и редакцию отдельно. [Границы исправления BLR-01 и ограничения BLR-02](docs/reviews/BL-01_Resolution_Matrix.md).
3. Вызовите `kb_search` с `{"query":"Как доставка узнаёт номер заказа?"}`. Передайте один из найденных идентификаторов чанков в `kb_fetch` как `{"ids":["ID"]}`. Для графа используйте `kb_neighbors` с `{"id":"ID","depth":1}`.
4. При необходимости свяжите известные узлы через `kb_link`. Словарь [solution-architecture](packs/solution-architecture.yaml) задаёт допустимые типы. Для ручных утверждений есть `kb_ingest_claim`, для текстового описания изображения — `kb_ingest_image`. Статистика доступна через `kb_stats`. Для `kb_forget` сначала запросите превью без подтверждения.

### Что происходит при записи

Документ делится по заголовкам, абзацам и предложениям с приближённым подсчётом токенов через cl100k_base. ID источника зависит от URI, ID чанка — от источника, позиции и текста. Повтор с изменённым текстом может оставить старые чанки. Для новых редакций используйте версионные URI и контролируйте удаление предыдущей версии. Один вызов передаёт документ одним сообщением Kafka. Большие материалы предварительно делите на самостоятельные части.

Альтернативный импорт подготовленного JSONL доступен в [inject.py](scripts/inject.py). Одна строка содержит объект с `source.uri` и массивом `chunks` с полем `text`. Сначала выполните `python scripts/inject.py --file data/input.jsonl --dry-run` в окружении тестов. Для публикации используйте отдельный процесс в сети проекта с `publisher`, только его каталогом в `/run/bl-kafka:ro` и брокером `kafka:29092`. Без `--dry-run` скрипт пишет напрямую в Kafka, минуя MCP, его права, очередь подтверждений и реестр партий. ACL не различает операции внутри сообщения.

Для отдельного контейнера импорта (Bash, `INPUT` — абсолютный путь к существующему файлу, в Git Bash `export MSYS_NO_PATHCONV=1`):

```bash
docker compose -f docker-compose.yml -f compose.tools.yaml run --rm --no-deps -T -v "${INPUT:?set input file}:/input.jsonl:ro" bl-inject /tools/inject.py --file /input.jsonl --dry-run
```

Уберите `--dry-run` только для разрешённого импорта. Файлы `-f` выбирают проект явно: при нестандартной конфигурации сохраните все свои файлы в том же порядке и последним добавьте `compose.tools.yaml`. Обёртки `approve.sh` и `enrich.sh` добавляют его сами; запускайте из корня проекта с относительными именами в `COMPOSE_FILE`. Не выполняйте эти скрипты внутри MCP. Доступ к `publisher` означает доверие на запись **любых** событий ingest, включая удаление. `bl-maint` дополнительно имеет доступ к БД. Изоляция операций над содержимым не доказана.

### Обогащение

`worker-enrich` формирует NEXT для соседних чанков и MENTIONS по именам и алиасам известных сущностей. Воркеры работают независимо. Если запись узлов отстаёт, сверяйте результат после обработки очереди.

```bash
bash scripts/enrich.sh plan
bash scripts/enrich.sh plan --steps mentions,next
```

Полный план включает также ABOUT, SUPPORTED_BY, SIMILAR_TO, миграции сущностей и repack. [Спецификация](scripts/data/graph_v2.yaml) поставляется пустой. Частные данные храните вне Git. Для отдельной спецификации укажите `ENRICH_SPEC_FILE=./data/graph_private.yaml` в `.env` и пересоздайте worker-enrich через `docker compose up -d worker-enrich`. Воркер и скрипт полной обработки используют один файл.

После резервного копирования и проверки плана `bash scripts/enrich.sh apply` заново рассчитывает и публикует изменения. Возможны удаление устаревших системных связей и прямая запись repack в ClickHouse. Не запускайте пересчёт параллельно с массовой загрузкой. Дождитесь обработки, проверьте DLQ и повторите plan. Цель для неизменного набора — отсутствие новых изменений.

### Поиск

```mermaid
sequenceDiagram
    participant U as Клиент
    participant M as MCP
    participant O as Ollama
    participant L as SQLite L1
    participant G as Neo4j
    participant C as ClickHouse
    U->>M: kb_search
    M->>O: Вектор запроса
    O-->>M: Один вектор
    M->>L: Ближайшие записи
    par Ветки через Kafka или напрямую
        M->>G: Сущности и утверждения
        G-->>M: Кандидаты и связанные ID
    and
        M->>C: Чанки и лексическая оценка
        C-->>M: Кандидаты
    end
    M->>M: Фильтры, RRF, ограничение выдачи
    M-->>U: items, degraded, took_ms
    U->>M: kb_fetch или kb_neighbors
```

Лексическая оценка уточняет пул векторных кандидатов ClickHouse. Она не ищет независимо по всему корпусу. Оркестратор объединяет ранги с весами и ограничивает число результатов на источник. По умолчанию выдаёт до восьми кандидатов, `kb_fetch` принимает до пяти ID. `no_strong_match` сигнализирует о слабой выдаче. Проверяйте `degraded` перед выводами. В режиме auto прямая ветка включается при отрицательной проверке доступности брокера. Таймаут отдельного воркера автоматического повтора через БД не вызывает.

## Эксплуатация

```bash
docker compose ps
docker compose logs --tail 50 worker-neo4j worker-clickhouse worker-enrich
bash scripts/verify.sh
docker compose exec -T mcp python - list < scripts/failures.py
docker compose -f docker-compose.yml -f compose.tools.yaml run --rm --no-deps -T bl-maint /tools/reindex.py
```

Последняя команда показывает план переиндексации чанков той же моделью. При изменении весов или размерности создайте отдельный набор хранилищ и заново обработайте исходные данные. Старые векторы могут оказаться несовместимыми даже при одинаковой длине.

Храните согласованные резервные копии Neo4j, ClickHouse, SQLite, конфигурации и необходимых событий Kafka за пределами репозитория. Перед снимком ограничьте запись и проверьте отставание потребителей. Проверяйте восстановление отдельно. Удаление томов уничтожает данные. Ollama доступна локальным процессам без проверки токена MCP. Kafka проверяет технические сертификаты, не пользователя MCP. Установка ACL добавляет правила, но не удаляет прежние. `--test-reader` допустим только на одноразовом стенде. Не публикуйте порты наружу. В логах, DLQ и очереди подтверждений могут оставаться тексты и адреса документов.

## Тесты

Для полного прогона нужен Git checkout с объектами `997fdc8`, `e9102c2` и `e2d9448`. Архива исходников или shallow clone без этих объектов недостаточно: тесты проверяют прежние версии CLI и отпечатки.

```bash
python -m venv .venv
# Git Bash на Windows
source .venv/Scripts/activate
# В Linux вместо предыдущей команды используйте source .venv/bin/activate
python -m pip install -c constraints.txt -r tests/requirements.txt
python -m pip check
python -m pytest -q
```

[constraints.txt](constraints.txt) фиксирует версии проверенного окружения. Файл применяется также при сборке Python-образов. Теги базовых образов могут изменяться. Состав проверок и границы воспроизводимости описаны в [отчёте](AUDIT.md).

После сборки образов из корня проекта доступны две дополнительные проверки. Временные контейнеры не подключаются к сети и рабочим томам.

```bash
docker run --rm -i --network none blacklibrary-mcp python - < tests/smoke_mcp.py
python -m scripts.smoke_clickhouse
```

Первая проверка использует реальные HTTP-обработчики MCP в TestClient и SQLite с имитацией внешних зависимостей. Вторая исполняет схему и запросы на двух синтетических строках в clickhouse-local. Если образ ClickHouse 25.3 отсутствует, Docker сначала загрузит его. Для статической проверки в окружении с Ruff 0.17.8 выполните `ruff check common workers mcp scripts tests`.
