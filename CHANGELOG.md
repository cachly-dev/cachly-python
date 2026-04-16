# Changelog – cachly SDK (python)

**Language:** Python  
**Package:** `cachly` on **PyPI**

> Full cross-SDK release notes: [../CHANGELOG.md](../CHANGELOG.md)

---

## [0.4.0] – 2026-04-13

### Added – SemanticCache

- **`set_threshold(namespace, *, threshold)`** – Manuelles Setzen des F1-kalibrierten Schwellenwerts (`POST /v1/sem/:token/threshold`)
- **`stats(namespace?)`** – Cache-Hit-Rate, Misses, Latenz; liest bei fehlendem `vector_url` lokale Valkey-Zähler (`GET /v1/sem/:token/stats`)
- **`stream_search(prompt, *, threshold, namespace)`** – SSE-Streaming semantischer Suchergebnisse (async generator, kein Extra-Dep, `POST /v1/sem/:token/search/stream`)
- **`batch_index(entries)`** – Bulk-Indexierung bis 500 Einträge (`POST /v1/sem/:token/entries/batch`)
- **`create_index(namespace, *, dimensions, model, metric, hybrid_enabled)`** – Neuen Vektor-Index anlegen (`POST /v1/sem/:token/indexes`)
- **`delete_index(namespace)`** – Index löschen (`DELETE /v1/sem/:token/indexes/:namespace`)
- **`set_metadata(entry_id, metadata)`** – JSONB-Metadaten an Eintrag hängen (`POST /v1/sem/:token/metadata`)
- **`filtered_search(prompt, *, namespace, threshold, filter, limit)`** – Semantische Suche mit Metadaten-Filter (`POST /v1/sem/:token/search/filtered`)
- **`set_guardrail(namespace?, *, pii_action, toxic_action, toxic_threshold)`** – Content-Safety-Regeln konfigurieren (`POST /v1/sem/:token/guardrails`)
- **`delete_guardrail(namespace?)`** – Guardrail-Konfiguration entfernen (`DELETE /v1/sem/:token/guardrails/:namespace`)
- **`check_guardrail(text, namespace?)`** – Text gegen Guardrails prüfen (`POST /v1/sem/:token/guardrails/check`)
- **`snapshot_warmup(namespace?, *, limit)`** – Cache aus bestehenden pgvector-Einträgen re-wärmen (`POST /v1/sem/:token/warmup/snapshot`)

### Added – CachlyClient

- **`set_tags(key, tags)`** – Cache-Key mit Tags verknüpfen (`POST /v1/cache/:token/tags`)
- **`invalidate_tag(tag)`** – Alle Keys mit Tag löschen (`POST /v1/cache/:token/invalidate`)
- **`get_tags(key)`** – Tags für Key abrufen (`GET /v1/cache/:token/tags/:key`)
- **`delete_tags(key)`** – Tag-Verknüpfungen für Key entfernen (`DELETE /v1/cache/:token/tags/:key`)
- **`swr_register(key, ttl_seconds, stale_window_seconds, *, fetcher_hint?)`** – Key für Stale-While-Revalidate registrieren
- **`swr_check()`** – Liste staler Keys abfragen
- **`swr_remove(key)`** – Key aus SWR-Registry entfernen
- **`bulk_warmup(entries)`** – KV-Bulk-Warmup via Server-Pipeline (`POST /v1/cache/:token/warm`)
- **`llm_proxy_stats()`** – LLM-Cache-Proxy-Statistiken (`GET /v1/llm-proxy/:token/stats`)
- **`.pubsub`** Property → `PubSubClient`
- **`.workflow`** Property → `WorkflowClient`

### Added – Neue Klassen

- **`PubSubClient`** (`pubsub_url=...`): `publish`, `subscribe` (SSE, async generator), `channels`, `stats`
- **`WorkflowClient`** (`workflow_url=...`): `save`, `list_runs`, `get_run`, `latest`, `delete_run`

### Added – Neue Result-Typen

`CacheStats`, `BatchIndexResult`, `GuardrailViolation`, `GuardrailCheckResult`,
`TagsResult`, `InvalidateTagResult`, `SwrEntry`, `SwrCheckResult`,
`BulkWarmupResult`, `SnapshotWarmupResult`, `LlmProxyStatsResult`,
`PubSubMessage`, `WorkflowCheckpoint`, `WorkflowRun`

### Added – CachlyConfig

- `pubsub_url`, `workflow_url`, `llm_proxy_url` Parameter

### Added – SSE-Helper

- `_http_sse_stream` – internes async-Generator-Utility für SSE (stdlib only, kein Extra-Dep)

### Tests

- 55 Tests grün (vorher 24 + Duplikate) · Fixture um `_tracer`, `_retry_cfg`, neue Attribute erweitert

---

## [0.2.0] – 2026-04-07

### Added

- **`mset(items)`** – bulk set with per-key TTL via Redis pipeline (`pipe.setex` / `pipe.set`)
- **`mget(keys)`** – bulk get in one round-trip via native `MGET`; returns `list[Any | None]`
- **`lock(key, *, ttl_ms, retries, retry_delay_ms)`** – distributed lock (SET NX PX + Lua release)
  - Returns `LockHandle` (supports `async with` context manager)
  - Auto-expires after `ttl_ms` to prevent deadlocks
- **`stream_set(key, chunks, *, ttl)`** – cache an `AsyncIterable[str]` token stream via RPUSH
- **`stream_get(key)`** – replay as `AsyncGenerator[str, None]`; returns `None` on miss

### Fixed

- `Known limitations` section updated – bulk ops are now implemented

---

## [0.1.0b1] – 2026-04-07

Initial beta release.

### Added

- `set(key, value, ttl=None)` / `get(key)` / `delete(*keys)` – basic key-value ops
- `exists(*keys)` / `expire(key, ttl)` / `ttl(key)` / `incr(key, amount)` – key utilities
- `get_or_set(key, fn, *, ttl)` – read-through pattern
- **Semantic cache:** `SemanticCache.get_or_set` with pgvector HNSW and SCAN fallback
  - §4 Namespace auto-detection (`detect_namespace`)
  - §7 int8 embedding quantization (`quantize_embedding`)
  - §8 Cache warmup (`warmup` / `import_from_log`)
  - §3 Hybrid BM25+Vector RRF search
  - §1 Adaptive threshold (`feedback` / `adaptive_threshold`)
- `LockHandle` class with `release()` and `async with` support
- TLS by default, EU data residency (German servers)


---

## [Unreleased]

See [../CHANGELOG.md](../CHANGELOG.md) for upcoming features.

