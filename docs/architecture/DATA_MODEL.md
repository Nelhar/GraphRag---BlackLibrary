# Модель данных и контракт редакции

Редакция 0.1.0 · 27.12.2026 · Проект для рецензирования · Набор BL-01

[Карта документов и отпечаток](../README.md) · [Vision 0.2.0](../../BLACK_LIBRARY_VISION.md) · [Аудит продукта 0.2.0](../../AUDIT.md) · Срез `997fdc8`

Логическая схема для [решения](../SOLUTION_DESIGN.md), не DDL. Типы и уникальность относятся к целевой модели. Текущие ключи определены в [common/ids.py](../../common/ids.py#L6-L13) и [server.py](../../mcp/server.py#L229-L255). Смена схемы без таблицы соответствия нарушит ссылки.

| Запись | Ключ и связи | Инвариант |
|---|---|---|
| Space / Grant | space, principal, action, scope, policy_version, expiry | Запрет имеет приоритет; проект и пак не предоставляют доступа. |
| Document | space_id + document_id, canonical_uri, legacy_source_id | Один логический документ имеет много ревизий. Одинаковый URI в разных пространствах не объединяет права. |
| Revision | document_id + revision_id, parent, content_digest, pipeline_version | Содержимое неизменно; active указывает максимум на одну допустимую редакцию документа. |
| ChunkRef | space, revision, ordinal → legacy_chunk_id, digest | Логическая принадлежность отделена от физического повторного использования байтов. |
| Manifest | revision, projection, part, expected_ids, digests, required | Проверка множества и данных отдельно для каждой проекции. |
| Job / Outbox | job_id, intent_key, event_id, payload_ref, deadline, attempts | Уникальны intent_key в области субъекта и event_id для части. Одна транзакция с манифестом. |
| Receipt | projection + event_id, observed_digest, state | Повтор не означает новую запись. После сбоя между записью и квитанцией сначала сверить проекцию. |
| Evidence / Claim | revision + locator; claim_id + version | Основания сгруппированы: внутри группы AND, между группами OR. Источник, пересказ и вывод различимы. |
| Context / Decision / Outcome | package_id → decision_id → outcome_id | Редакция решения связана с пакетом и 0..N наблюдениями. Смена редакции требует нового одобрения. |
| Tombstone | scope, opaque_ref, erased_at, retention_rule | Минимум данных для блокировки возврата, без исходного текста. |

## Конкуренция и время

Сравнение `active == expected_parent` и переключение выполняются атомарно в реестре. Проигравшая запись становится `conflict`. Два читателя фиксируют срез в начале запроса; изменения полномочий и стирание проверяются повторно перед ответом. После отзыва новый доступ по исторической дате невозможен. Для утверждений храним интервалы действия и регистрации `[from, to)` в UTC с открытым концом; исправление создаёт новую запись истории.

## Предлагаемое событие v2

```json
{"v":2,"event_id":"fixture-e1","job_id":"fixture-j1","space_id":"test","document_id":"doc-a","revision_id":"r2","expected_parent":"r1","part":1,"parts":1,"manifest_ref":"fixture-m1","payload_ref":"fixture-p1","policy_version":"test-policy"}
```

Пример синтетический. Нумерация с единицы; выход за диапазон и несовместимая версия отклоняются. Ссылка непрозрачна и сама не даёт доступа. Воркер проверяет назначение, права и digest из манифеста. Изменённое содержимое при прежнем ключе повтора даёт конфликт. Контракт v1 передаёт текст: двойная публикация в старую тему для защищённых редакций запрещена.

## Ответ v2 и состояние задания

`items`, `coverage`, `match`, `as_of`, `revision_refs`, `warnings` составляют ответ. `coverage = full / partial / unavailable`; `match = strong / weak / none / unknown`. При потере всех веток нельзя вернуть `none`. Отказ авторизации — отдельная ошибка без перечисления скрытых областей.

У задания раздельны `delivery` (queued, unknown, acknowledged, rejected), `projection` (pending, verified, mismatch), `graph` (pending, verified, blocked, not_required) и `visibility` (staged, active, conflict, withdrawn). Отказ одной части не аннулирует остальные квитанции. Единый статус выводится из этих признаков, не из арифметики событий DLQ.

## История

0.1.0 · 27.12.2026 · Описаны ключи, ограничения и пример v2.
