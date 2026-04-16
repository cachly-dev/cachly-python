import asyncio
import json
import math
import pytest
import fakeredis.aioredis as fakeredis

from cachly import (
    CachlyClient,
    SemanticCache,
    SemanticResult,
    CacheStats,
    BatchIndexResult,
    GuardrailCheckResult,
    TagsResult,
    InvalidateTagResult,
    SwrCheckResult,
    BulkWarmupResult,
    SnapshotWarmupResult,
    LlmProxyStatsResult,
    PubSubClient,
    WorkflowClient,
    WorkflowCheckpoint,
    WorkflowRun,
)
from cachly import RetryConfig, _NoopTracer


@pytest.fixture
async def redis():
    server = fakeredis.FakeRedis()
    yield server
    await server.aclose()


@pytest.fixture
async def client(redis):
    c = CachlyClient.__new__(CachlyClient)
    c._redis = redis
    c._semantic = None
    c._tracer = _NoopTracer()
    c._retry_cfg = RetryConfig()
    c._batch_url = None
    c._pubsub = None
    c._workflow = None
    c._llm_proxy_url = None
    yield c


# ── Basic key/value ───────────────────────────────────────────────────────────

async def test_set_and_get(client):
    await client.set("foo", {"bar": 1})
    assert await client.get("foo") == {"bar": 1}


async def test_get_missing_returns_none(client):
    assert await client.get("does_not_exist") is None


async def test_delete(client):
    await client.set("key", "value")
    await client.delete("key")
    assert await client.get("key") is None


async def test_exists_true(client):
    await client.set("present", 42)
    assert await client.exists("present") is True


async def test_exists_false(client):
    assert await client.exists("absent") is False


async def test_incr(client):
    assert await client.incr("counter") == 1
    assert await client.incr("counter") == 1 + 1
    assert await client.incr("counter", 5) == 7


async def test_get_or_set_miss_then_hit(client):
    calls = 0

    async def factory():
        nonlocal calls
        calls += 1
        return "expensive"

    v1 = await client.get_or_set("k", factory)
    v2 = await client.get_or_set("k", factory)
    assert v1 == "expensive"
    assert v2 == "expensive"
    assert calls == 1  # factory called only once


async def test_ttl_set(client):
    await client.set("expiring", "val", ttl=10)
    remaining = await client.ttl("expiring")
    assert 0 < remaining <= 10


# ── Semantic cache ────────────────────────────────────────────────────────────

def make_embed(fixed_vector: list[float]):
    """Return a deterministic embedding function that always returns the same vector."""
    async def embed(text: str) -> list[float]:
        return fixed_vector
    return embed


async def test_semantic_miss_then_hit(redis):
    vec = [1.0, 0.0, 0.0]
    sem = SemanticCache(redis, make_embed(vec))

    calls = 0
    async def fn():
        nonlocal calls
        calls += 1
        return "answer"

    r1 = await sem.get_or_set("question", fn, similarity_threshold=0.9)
    assert r1.hit is False
    assert r1.value == "answer"
    assert calls == 1

    r2 = await sem.get_or_set("question again", fn, similarity_threshold=0.9)
    assert r2.hit is True
    assert r2.value == "answer"
    assert calls == 1  # no second call


async def test_semantic_below_threshold_is_miss(redis):
    """Two orthogonal vectors should never hit."""
    call_count = 0

    async def embed_a(_: str) -> list[float]:
        return [1.0, 0.0]

    sem_a = SemanticCache(redis, embed_a)

    async def fn():
        nonlocal call_count
        call_count += 1
        return f"answer{call_count}"

    await sem_a.get_or_set("q1", fn, namespace="cachly:sem:test_orth", similarity_threshold=0.99)

    async def embed_b(_: str) -> list[float]:
        return [0.0, 1.0]  # orthogonal → similarity = 0

    sem_b = SemanticCache(redis, embed_b)
    r = await sem_b.get_or_set("q2", fn, namespace="cachly:sem:test_orth", similarity_threshold=0.99)
    assert r.hit is False
    assert call_count == 2


async def test_semantic_flush(redis):
    sem = SemanticCache(redis, make_embed([1.0, 0.0]))
    ns = "cachly:sem:flush_test"

    async def fn():
        return "x"

    await sem.get_or_set("q", fn, namespace=ns)
    assert await sem.size(namespace=ns) == 1

    deleted = await sem.flush(namespace=ns)
    assert deleted == 1  # one logical entry removed
    assert await sem.size(namespace=ns) == 0


async def test_semantic_invalidate(redis):
    sem = SemanticCache(redis, make_embed([1.0, 0.0]))
    ns = "cachly:sem:inv_test"

    async def fn():
        return "Paris"

    await sem.get_or_set("capital of France", fn, namespace=ns)
    entries = await sem.entries(namespace=ns)
    assert len(entries) == 1

    deleted = await sem.invalidate(entries[0]["key"])
    assert deleted == 1
    assert await sem.size(namespace=ns) == 0


async def test_semantic_entries(redis):
    sem = SemanticCache(redis, make_embed([1.0, 0.0]))
    ns = "cachly:sem:entries_test"
    prompts = ["what is Python?", "what is Rust?"]

    call_n = 0

    async def fn():
        nonlocal call_n
        call_n += 1
        return f"answer{call_n}"

    # Use slightly different vectors so they don't collide via similarity
    for i, p in enumerate(prompts):
        vec = [1.0 if j == i else 0.0 for j in range(len(prompts))]
        s = SemanticCache(redis, make_embed(vec))
        await s.get_or_set(p, fn, namespace=ns)

    entries = await sem.entries(namespace=ns)
    assert len(entries) == 2
    found_prompts = {e["prompt"] for e in entries}
    assert found_prompts == set(prompts)
    for e in entries:
        assert e["key"].startswith(ns)
        # New: emb keys have the :emb: segment
        assert ":emb:" in e["key"]


# ── Storage split ─────────────────────────────────────────────────────────────

async def test_semantic_storage_split_creates_two_keys(redis):
    """One get_or_set must create exactly one emb key and one val key."""
    sem = SemanticCache(redis, make_embed([1.0, 0.0]))
    ns = "cachly:sem:split_test"

    async def fn():
        return {"answer": 42}

    await sem.get_or_set("q", fn, namespace=ns)

    # Verify two Redis keys exist
    emb_keys = [k async for k in redis.scan_iter(f"{ns}:emb:*")]
    val_keys = [k async for k in redis.scan_iter(f"{ns}:val:*")]
    assert len(emb_keys) == 1
    assert len(val_keys) == 1

    # Verify UUID is shared between both keys
    emb_uuid = (emb_keys[0].decode() if isinstance(emb_keys[0], bytes) else emb_keys[0]).split(":")[-1]
    val_uuid = (val_keys[0].decode() if isinstance(val_keys[0], bytes) else val_keys[0]).split(":")[-1]
    assert emb_uuid == val_uuid


async def test_semantic_emb_key_is_lightweight(redis):
    """emb entry must NOT contain the value – only embedding and prompt."""
    sem = SemanticCache(redis, make_embed([0.5, 0.5]))
    ns = "cachly:sem:lightweight_test"

    async def fn():
        return "big LLM response " * 100  # simulate large value

    await sem.get_or_set("query", fn, namespace=ns)

    emb_keys = [k async for k in redis.scan_iter(f"{ns}:emb:*")]
    assert len(emb_keys) == 1

    raw = await redis.get(emb_keys[0])
    entry = json.loads(raw)
    assert "embedding" in entry
    assert "prompt" in entry
    assert "value" not in entry  # val is stored separately


async def test_semantic_invalidate_removes_both_keys(redis):
    """invalidate() must delete both emb and val Redis keys."""
    sem = SemanticCache(redis, make_embed([1.0, 0.0]))
    ns = "cachly:sem:both_test"

    async def fn():
        return "to be deleted"

    await sem.get_or_set("q", fn, namespace=ns)

    entries = await sem.entries(namespace=ns)
    assert len(entries) == 1

    await sem.invalidate(entries[0]["key"])

    emb_keys = [k async for k in redis.scan_iter(f"{ns}:emb:*")]
    val_keys = [k async for k in redis.scan_iter(f"{ns}:val:*")]
    assert len(emb_keys) == 0
    assert len(val_keys) == 0


async def test_semantic_flush_removes_both_key_types(redis):
    """flush() must remove all emb and val keys."""
    sem = SemanticCache(redis, make_embed([1.0, 0.0]))
    ns = "cachly:sem:flush_both_test"

    call_n = 0
    async def fn():
        nonlocal call_n
        call_n += 1
        return f"v{call_n}"

    # Write 3 entries with different orthogonal vectors
    for i in range(3):
        vec = [1.0 if j == i else 0.0 for j in range(3)]
        s = SemanticCache(redis, make_embed(vec))
        await s.get_or_set(f"q{i}", fn, namespace=ns, similarity_threshold=0.99)

    assert await sem.size(namespace=ns) == 3

    deleted = await sem.flush(namespace=ns)
    assert deleted == 3

    emb_keys = [k async for k in redis.scan_iter(f"{ns}:emb:*")]
    val_keys = [k async for k in redis.scan_iter(f"{ns}:val:*")]
    assert len(emb_keys) == 0
    assert len(val_keys) == 0


# ── _val_key helper ────────────────────────────────────────────────────────────

def test_val_key_derivation_simple():
    k = SemanticCache._val_key("cachly:sem:emb:abc-123-def")
    assert k == "cachly:sem:val:abc-123-def"


def test_val_key_derivation_nested_namespace():
    """Namespace containing colons must still derive the correct val key."""
    k = SemanticCache._val_key("my:custom:ns:emb:uuid-here")
    assert k == "my:custom:ns:val:uuid-here"


# ── Cosine similarity ─────────────────────────────────────────────────────────

def test_cosine_identical():
    v = [1.0, 2.0, 3.0]
    assert math.isclose(SemanticCache._cosine_similarity(v, v), 1.0)


def test_cosine_orthogonal():
    assert math.isclose(SemanticCache._cosine_similarity([1, 0], [0, 1]), 0.0)


def test_cosine_zero_vector():
    assert SemanticCache._cosine_similarity([0, 0], [1, 2]) == 0.0


# ── Error handling ────────────────────────────────────────────────────────────

def test_no_url_raises():
    with pytest.raises(ValueError, match="Provide either url= or config="):
        CachlyClient()


def test_semantic_without_embed_fn_raises():
    c = CachlyClient.__new__(CachlyClient)
    c._redis = None
    c._semantic = None
    with pytest.raises(RuntimeError, match="embed_fn"):
        _ = c.semantic


# ── New 0.4.0 features ────────────────────────────────────────────────────────

# ── CacheStats ────────────────────────────────────────────────────────────────

def test_cache_stats_from_dict():
    s = CacheStats({"hits": 100, "misses": 10, "hit_rate": 0.909, "total": 110})
    assert s.hits == 100
    assert s.misses == 10
    assert math.isclose(s.hit_rate, 0.909)
    assert s.total == 110


def test_cache_stats_repr():
    s = CacheStats({"hits": 5, "misses": 5, "hit_rate": 0.5, "total": 10})
    assert "CacheStats" in repr(s)


async def test_semantic_stats_via_valkey(redis):
    """stats() without vector_url reads local Valkey counters."""
    sem = SemanticCache(redis, make_embed([1.0, 0.0]))
    ns = "cachly:sem:stats_test"

    async def fn():
        return "answer"

    # First call → miss
    await sem.get_or_set("q1", fn, namespace=ns)
    # Let fire-and-forget create_task coroutines run
    await asyncio.sleep(0)
    # Second call → hit
    await sem.get_or_set("q1", fn, namespace=ns)
    await asyncio.sleep(0)

    stats = await sem.stats(namespace=ns)
    assert isinstance(stats, CacheStats)
    assert stats.hits >= 1
    assert stats.misses >= 1


# ── BatchIndexResult ──────────────────────────────────────────────────────────

def test_batch_index_result_from_dict():
    r = BatchIndexResult({"indexed": 42, "skipped": 3})
    assert r.indexed == 42
    assert r.skipped == 3
    assert "BatchIndexResult" in repr(r)


def test_batch_index_requires_vector_url(redis):
    import asyncio
    sem = SemanticCache(redis, make_embed([1.0]))

    async def _run():
        with pytest.raises(RuntimeError, match="vector_url"):
            await sem.batch_index([])

    asyncio.get_event_loop().run_until_complete(_run())


# ── GuardrailCheckResult ──────────────────────────────────────────────────────

def test_guardrail_check_result_safe():
    r = GuardrailCheckResult({"safe": True, "violations": []})
    assert r.safe is True
    assert r.violations == []


def test_guardrail_check_result_violation():
    r = GuardrailCheckResult({
        "safe": False,
        "violations": [{"type": "pii", "pattern": "email", "action": "block"}],
    })
    assert r.safe is False
    assert len(r.violations) == 1
    assert r.violations[0].type == "pii"
    assert r.violations[0].action == "block"


# ── TagsResult / InvalidateTagResult ─────────────────────────────────────────

def test_tags_result_from_dict():
    r = TagsResult({"key": "user:42", "tags": ["user:7", "orders"], "ok": True})
    assert r.key == "user:42"
    assert r.tags == ["user:7", "orders"]
    assert r.ok is True


def test_invalidate_tag_result_from_dict():
    r = InvalidateTagResult({"tag": "user:7", "keys_deleted": 5, "keys": ["a", "b"], "duration_ms": 12})
    assert r.tag == "user:7"
    assert r.keys_deleted == 5
    assert r.duration_ms == 12


def test_set_tags_requires_batch_url():
    import asyncio
    c = CachlyClient.__new__(CachlyClient)
    c._batch_url = None

    async def _run():
        with pytest.raises(RuntimeError, match="batch_url"):
            await c.set_tags("key", ["tag"])

    asyncio.get_event_loop().run_until_complete(_run())


def test_invalidate_tag_requires_batch_url():
    import asyncio
    c = CachlyClient.__new__(CachlyClient)
    c._batch_url = None

    async def _run():
        with pytest.raises(RuntimeError, match="batch_url"):
            await c.invalidate_tag("tag")

    asyncio.get_event_loop().run_until_complete(_run())


def test_get_tags_requires_batch_url():
    import asyncio
    c = CachlyClient.__new__(CachlyClient)
    c._batch_url = None

    async def _run():
        with pytest.raises(RuntimeError, match="batch_url"):
            await c.get_tags("key")

    asyncio.get_event_loop().run_until_complete(_run())


def test_delete_tags_requires_batch_url():
    import asyncio
    c = CachlyClient.__new__(CachlyClient)
    c._batch_url = None

    async def _run():
        with pytest.raises(RuntimeError, match="batch_url"):
            await c.delete_tags("key")

    asyncio.get_event_loop().run_until_complete(_run())


# ── SWR ──────────────────────────────────────────────────────────────────────

def test_swr_check_result_from_dict():
    r = SwrCheckResult({
        "stale_keys": [{"key": "cfg", "fetcher_hint": "reload", "stale_for": "5m", "refresh_at": "x"}],
        "count": 1,
        "checked_at": "2026-04-13T10:00:00Z",
    })
    assert r.count == 1
    assert r.stale_keys[0].key == "cfg"
    assert r.stale_keys[0].fetcher_hint == "reload"


def test_swr_register_requires_batch_url():
    import asyncio
    c = CachlyClient.__new__(CachlyClient)
    c._batch_url = None

    async def _run():
        with pytest.raises(RuntimeError, match="batch_url"):
            await c.swr_register("key", 3600, 300)

    asyncio.get_event_loop().run_until_complete(_run())


def test_swr_check_requires_batch_url():
    import asyncio
    c = CachlyClient.__new__(CachlyClient)
    c._batch_url = None

    async def _run():
        with pytest.raises(RuntimeError, match="batch_url"):
            await c.swr_check()

    asyncio.get_event_loop().run_until_complete(_run())


def test_swr_remove_requires_batch_url():
    import asyncio
    c = CachlyClient.__new__(CachlyClient)
    c._batch_url = None

    async def _run():
        with pytest.raises(RuntimeError, match="batch_url"):
            await c.swr_remove("key")

    asyncio.get_event_loop().run_until_complete(_run())


# ── BulkWarmupResult ─────────────────────────────────────────────────────────

def test_bulk_warmup_result_from_dict():
    r = BulkWarmupResult({"warmed": 42, "skipped": 0, "duration_ms": 80})
    assert r.warmed == 42
    assert r.skipped == 0
    assert r.duration_ms == 80


def test_bulk_warmup_requires_batch_url():
    import asyncio
    c = CachlyClient.__new__(CachlyClient)
    c._batch_url = None

    async def _run():
        with pytest.raises(RuntimeError, match="batch_url"):
            await c.bulk_warmup([])

    asyncio.get_event_loop().run_until_complete(_run())


# ── SnapshotWarmupResult ──────────────────────────────────────────────────────

def test_snapshot_warmup_result_from_dict():
    r = SnapshotWarmupResult({"warmed": 35, "duration_ms": 120})
    assert r.warmed == 35
    assert r.duration_ms == 120
    assert "SnapshotWarmupResult" in repr(r)


# ── LlmProxyStatsResult ───────────────────────────────────────────────────────

def test_llm_proxy_stats_result_from_dict():
    r = LlmProxyStatsResult({
        "total_requests": 500,
        "cache_hits": 420,
        "cache_misses": 80,
        "estimated_saved_usd": 1.234,
        "avg_latency_ms_cached": 2.0,
        "avg_latency_ms_uncached": 890.0,
    })
    assert r.total_requests == 500
    assert r.cache_hits == 420
    assert math.isclose(r.estimated_saved_usd, 1.234)
    assert "LlmProxyStatsResult" in repr(r)


def test_llm_proxy_stats_requires_url():
    import asyncio
    c = CachlyClient.__new__(CachlyClient)
    c._llm_proxy_url = None

    async def _run():
        with pytest.raises(RuntimeError, match="llm_proxy_url"):
            await c.llm_proxy_stats()

    asyncio.get_event_loop().run_until_complete(_run())


# ── PubSubClient ──────────────────────────────────────────────────────────────

def test_pubsub_client_init():
    ps = PubSubClient("https://api.cachly.dev/v1/pubsub/tok123")
    assert ps._url == "https://api.cachly.dev/v1/pubsub/tok123"


def test_pubsub_client_strips_trailing_slash():
    ps = PubSubClient("https://api.cachly.dev/v1/pubsub/tok123/")
    assert ps._url == "https://api.cachly.dev/v1/pubsub/tok123"


def test_pubsub_property_raises_without_url():
    c = CachlyClient.__new__(CachlyClient)
    c._pubsub = None
    with pytest.raises(RuntimeError, match="pubsub_url"):
        _ = c.pubsub


# ── WorkflowClient ────────────────────────────────────────────────────────────

def test_workflow_client_init():
    wf = WorkflowClient("https://api.cachly.dev/v1/workflow/tok456")
    assert wf._url == "https://api.cachly.dev/v1/workflow/tok456"


def test_workflow_checkpoint_from_dict():
    cp = WorkflowCheckpoint({
        "id": "uuid-1",
        "run_id": "run-42",
        "step_index": 0,
        "step_name": "fetch_data",
        "agent_name": "researcher",
        "status": "completed",
        "duration_ms": 1200,
    })
    assert cp.run_id == "run-42"
    assert cp.step_name == "fetch_data"
    assert cp.status == "completed"
    assert "WorkflowCheckpoint" in repr(cp)


def test_workflow_run_from_dict():
    r = WorkflowRun({"run_id": "run-42", "steps": 3, "latest_status": "completed"})
    assert r.run_id == "run-42"
    assert r.steps == 3
    assert "WorkflowRun" in repr(r)


def test_workflow_property_raises_without_url():
    c = CachlyClient.__new__(CachlyClient)
    c._workflow = None
    with pytest.raises(RuntimeError, match="workflow_url"):
        _ = c.workflow


# ── CachlyConfig – new URL params ─────────────────────────────────────────────

def test_cachly_config_new_url_params():
    from cachly import CachlyConfig

    cfg = CachlyConfig(
        url="redis://localhost:6379",
        pubsub_url="https://api.cachly.dev/v1/pubsub/tok/",
        workflow_url="https://api.cachly.dev/v1/workflow/tok/",
        llm_proxy_url="https://api.cachly.dev/v1/llm-proxy/tok/",
    )
    # Trailing slashes must be stripped
    assert cfg.pubsub_url == "https://api.cachly.dev/v1/pubsub/tok"
    assert cfg.workflow_url == "https://api.cachly.dev/v1/workflow/tok"
    assert cfg.llm_proxy_url == "https://api.cachly.dev/v1/llm-proxy/tok"


def test_cachly_config_none_urls():
    from cachly import CachlyConfig

    cfg = CachlyConfig(url="redis://localhost:6379")
    assert cfg.pubsub_url is None
    assert cfg.workflow_url is None
    assert cfg.llm_proxy_url is None


async def test_get_missing_returns_none(client):
    assert await client.get("does_not_exist") is None


async def test_delete(client):
    await client.set("key", "value")
    await client.delete("key")
    assert await client.get("key") is None


async def test_exists_true(client):
    await client.set("present", 42)
    assert await client.exists("present") is True


async def test_exists_false(client):
    assert await client.exists("absent") is False


async def test_incr(client):
    assert await client.incr("counter") == 1
    assert await client.incr("counter") == 1 + 1
    assert await client.incr("counter", 5) == 7


async def test_get_or_set_miss_then_hit(client):
    calls = 0

    async def factory():
        nonlocal calls
        calls += 1
        return "expensive"

    v1 = await client.get_or_set("k", factory)
    v2 = await client.get_or_set("k", factory)
    assert v1 == "expensive"
    assert v2 == "expensive"
    assert calls == 1  # factory called only once


async def test_ttl_set(client):
    await client.set("expiring", "val", ttl=10)
    remaining = await client.ttl("expiring")
    assert 0 < remaining <= 10


# ── Semantic cache ────────────────────────────────────────────────────────────

def make_embed(fixed_vector: list[float]):
    """Return a deterministic embedding function that always returns the same vector."""
    async def embed(text: str) -> list[float]:
        return fixed_vector
    return embed


async def test_semantic_miss_then_hit(redis):
    vec = [1.0, 0.0, 0.0]
    sem = SemanticCache(redis, make_embed(vec))

    calls = 0
    async def fn():
        nonlocal calls
        calls += 1
        return "answer"

    r1 = await sem.get_or_set("question", fn, similarity_threshold=0.9)
    assert r1.hit is False
    assert r1.value == "answer"
    assert calls == 1

    r2 = await sem.get_or_set("question again", fn, similarity_threshold=0.9)
    assert r2.hit is True
    assert r2.value == "answer"
    assert calls == 1  # no second call


async def test_semantic_below_threshold_is_miss(redis):
    """Two orthogonal vectors should never hit."""
    call_count = 0

    async def embed_a(_: str) -> list[float]:
        return [1.0, 0.0]

    sem_a = SemanticCache(redis, embed_a)

    async def fn():
        nonlocal call_count
        call_count += 1
        return f"answer{call_count}"

    await sem_a.get_or_set("q1", fn, namespace="cachly:sem:test_orth", similarity_threshold=0.99)

    async def embed_b(_: str) -> list[float]:
        return [0.0, 1.0]  # orthogonal → similarity = 0

    sem_b = SemanticCache(redis, embed_b)
    r = await sem_b.get_or_set("q2", fn, namespace="cachly:sem:test_orth", similarity_threshold=0.99)
    assert r.hit is False
    assert call_count == 2


async def test_semantic_flush(redis):
    sem = SemanticCache(redis, make_embed([1.0, 0.0]))

    async def fn():
        return "x"

    await sem.get_or_set("q", fn, namespace="cachly:sem:flush_test")
    assert await sem.size(namespace="cachly:sem:flush_test") == 1

    deleted = await sem.flush(namespace="cachly:sem:flush_test")
    assert deleted == 1
    assert await sem.size(namespace="cachly:sem:flush_test") == 0


async def test_semantic_invalidate(redis):
    sem = SemanticCache(redis, make_embed([1.0, 0.0]))

    async def fn():
        return "Paris"

    await sem.get_or_set("capital of France", fn, namespace="cachly:sem:inv_test")
    entries = await sem.entries(namespace="cachly:sem:inv_test")
    assert len(entries) == 1

    deleted = await sem.invalidate(entries[0]["key"])
    assert deleted == 1
    assert await sem.size(namespace="cachly:sem:inv_test") == 0


async def test_semantic_entries(redis):
    sem = SemanticCache(redis, make_embed([1.0, 0.0]))
    ns = "cachly:sem:entries_test"
    prompts = ["what is Python?", "what is Rust?"]

    call_n = 0

    async def fn():
        nonlocal call_n
        call_n += 1
        return f"answer{call_n}"

    # Use slightly different vectors so they don't collide via similarity
    for i, p in enumerate(prompts):
        vec = [1.0 if j == i else 0.0 for j in range(len(prompts))]
        s = SemanticCache(redis, make_embed(vec))
        await s.get_or_set(p, fn, namespace=ns)

    entries = await sem.entries(namespace=ns)
    assert len(entries) == 2
    found_prompts = {e["prompt"] for e in entries}
    assert found_prompts == set(prompts)
    for e in entries:
        assert e["key"].startswith(ns)


# ── Cosine similarity ─────────────────────────────────────────────────────────

def test_cosine_identical():
    v = [1.0, 2.0, 3.0]
    assert math.isclose(SemanticCache._cosine_similarity(v, v), 1.0)


def test_cosine_orthogonal():
    assert math.isclose(SemanticCache._cosine_similarity([1, 0], [0, 1]), 0.0)


def test_cosine_zero_vector():
    assert SemanticCache._cosine_similarity([0, 0], [1, 2]) == 0.0


# ── Error handling ────────────────────────────────────────────────────────────

def test_no_url_raises():
    with pytest.raises(ValueError, match="Provide either url= or config="):
        CachlyClient()


def test_semantic_without_embed_fn_raises():
    c = CachlyClient.__new__(CachlyClient)
    c._redis = None
    c._semantic = None
    with pytest.raises(RuntimeError, match="embed_fn"):
        _ = c.semantic

