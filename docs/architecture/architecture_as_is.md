# AS-IS · Контейнеры и компоненты

Редакция 0.2.0 · 27.12.2026 · Проект для рецензирования · Набор BL-02

[Карта документов и отпечаток](../README.md) · [Vision 0.2.0](../../BLACK_LIBRARY_VISION.md) · [Аудит продукта 0.2.0](../../AUDIT.md) · Срез `fd48df1`

[Парный вид 0.2.0](architecture_to_be.md) · [Решение](../SOLUTION_DESIGN.md) · [Разрывы](../GAP_ANALYSIS.md)

Статический срез продукта 0.2.0, не свидетельство запуска. Источники: [Compose](../../docker-compose.yml), [архитектура в README](../../README.md#L11-L36), [аудит](../../AUDIT.md#L36-L65). Сервер моделей Ollama показан за границей приложения, хотя поставляется в Compose.

## C4 L2 · Пути данных

```plantuml
@startuml asis_l2
!include <C4/C4_Container>
LAYOUT_TOP_DOWN()
skinparam wrapWidth 175
System_Ext(client, "MCP-клиенты", "Запрашивают контекст")
System_Ext(model, "Сервер моделей", "Эмбеддинги")
System_Boundary(bl, "Black Library") {
 Container(api, "Сервер", "MCP", "Чтение и приём заданий")
 ContainerDb(reg, "Локальный реестр", "SQLite", "L1, очередь, ledger")
 Container(bus, "Брокер", "Kafka", "Запросы и события")
 Container(nw, "Графовый воркер", "Процесс", "Проекция и запросы")
 Container(cw, "Текстовый воркер", "Процесс", "Проекция и запросы")
 Container(ew, "Обогащение", "Процесс", "NEXT и MENTIONS")
 ContainerDb(neo, "Граф", "Neo4j", "Узлы и связи")
 ContainerDb(ch, "Тексты", "ClickHouse", "Чанки и векторы")
}
Rel(client, api, "Запрашивает", "MCP")
Rel(api, model, "Векторизует")
Rel(api, reg, "Читает и пишет")
Rel(api, bus, "Публикует")
Rel(bus, nw, "Доставляет")
Rel(bus, cw, "Доставляет")
Rel(bus, ew, "Доставляет")
Rel(nw, neo, "Читает и пишет")
Rel(cw, ch, "Читает и пишет")
Rel(ew, neo, "Читает")
Rel(ew, bus, "Предлагает связи")
Rel(api, neo, "Читает напрямую")
Rel(api, ch, "Читает напрямую")
@enduml
```

Три воркера читают события независимо. В режиме kafka два воркера также отдают ответы через брокер, при direct сервер использует общие модули чтения. На диаграмме опущены обратные ответы и вычисление векторов воркерами. Обогащение читает граф и публикует связи, не синхронизируя свои действия с обеими проекциями. См. [worker_enrich](../../workers/worker_enrich.py#L59-L155).

## C4 L3 · Внутри MCP-сервера

```plantuml
@startuml asis_l3
!include <C4/C4_Component>
LAYOUT_TOP_DOWN()
skinparam wrapWidth 175
System_Ext(client, "Клиент", "Внешний процесс")
ContainerDb(reg, "Реестр", "SQLite", "Локальные данные")
Container(bus, "Брокер", "Kafka", "Доставка")
ContainerDb(neo, "Граф", "Neo4j", "Чтение")
ContainerDb(ch, "Тексты", "ClickHouse", "Чтение")
Container_Boundary(api, "Сервер Black Library") {
Component(auth, "Доступ", "MCP", "Профиль инструмента")
Component(search, "Поиск", "Координатор", "L1 и две ветки")
Component(write, "Приём", "Оркестратор", "Согласование и публикация")
Component(status, "Состояние", "Сверка", "Наличие ID")
}
Rel(client, auth, "Запрос")
Rel(auth, search, "Чтение")
Rel(auth, write, "Запись")
Rel(auth, status, "Статус")
Rel(search, reg, "L1")
Rel(search, bus, "Запрос")
Rel(search, neo, "Direct")
Rel(search, ch, "Direct")
Rel(write, reg, "Регистрирует")
Rel(status, reg, "Проверяет")
Rel(status, neo, "Сверяет")
Rel(status, ch, "Сверяет")
Rel(write, bus, "Публикует до ledger")
@enduml
```

[Поиск](../../mcp/server.py#L115-L155) сначала получает вектор, ищет в L1 по первому паку и объединяет внешние ветки. [Оркестратор](../../mcp/orchestrator.py#L141-L148) при auto выбирает прямое чтение по состоянию брокера, а не каждого воркера. Fetch возвращает список. [Согласование](../../mcp/approval.py#L17-L46) различает доверие клиенту, интерактивный запрос и очередь. [Публикация](../../mcp/server.py#L91-L105) предшествует ledger. [Статус и health](../../mcp/server.py#L403-L429) не подтверждают наличие всех связей и готовность всех фоновых процессов. См. G01–G10.

Компоненты внутри рамки представляют роли кода одного процесса, а не независимые сервисы. Порядок событий см. в [последовательностях](../SOLUTION_DESIGN.md).

## BLR-01 и BLR-02 · уточнение G03

В [approve_pending:81–95](../../mcp/approval.py#L81-L95) между чтением pending и записью решения вызываются отправитель и ledger. [pending_decide:251–262](../../mcp/l1.py#L251-L262) возвращает число изменённых строк, но вызывающий код не проверяет его. Если в это время победил отказ, ответ всё равно содержит approved. Проверка после сети не отменит эффект. По [эксперименту рецензента](../reviews/BL-01_Review_fd48df1.md#L144-L169) это воспроизведено на SQLite с имитацией отправителя, не на брокере.

[Проверка чанков](../../mcp/db.py#L50-L57) обращается к ClickHouse. В примере рецензента с одним чанком без сущностей счётчики `1/0/0` не доказывают наличия копии в графе. Сервер v1 не возвращает поле complete. Оба ограничения остаются в 0.2.0.

## История

0.2.0 · 27.12.2026 · Отражены наблюдения BLR-01/02.

0.1.0 · 27.12.2026 · Сопоставимые виды L2 и L3 по аудиту 0.2.0 и Vision 0.2.0.
