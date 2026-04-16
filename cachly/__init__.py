"""
cachly – Official Python SDK for cachly.dev

Managed Valkey/Redis cache with semantic AI caching.
DSGVO-compliant · German servers · 30s provisioning

Usage::

    from cachly import CachlyClient

    # Basic cache
    cache = CachlyClient(url="redis://:password@host:port")

    # Semantic AI cache – with pgvector index (recommended for > 1 000 entries)
    cache = CachlyClient(
        url="redis://:password@host:port",
        embed_fn=my_embed_fn,
        vector_url="https://api.cachly.dev/v1/sem/YOUR_VECTOR_TOKEN",
    )
    result = await cache.semantic.get_or_set(
        prompt=user_question,
        fn=lambda: call_openai(user_question),
        similarity_threshold=0.90,
        ttl=3600,
    )
"""

from __future__ import annotations

import asyncio
import json
import math
import urllib.error
import urllib.parse
import urllib.request
import uuid
from typing import Any, Awaitable, Callable, Optional, TypeVar

import redis.asyncio as aioredis

__version__ = "0.4.0"
__all__ = [
    "CachlyClient", "SemanticCache", "CachlyConfig", "SemanticResult", "SemanticConfidence",
    "detect_namespace", "WarmupResult", "LockHandle",
    "BatchOp", "BatchResult",
    "PoolConfig", "RetryConfig",
    # New in 0.4.0
    "CacheStats", "BatchIndexResult", "GuardrailViolation", "GuardrailCheckResult",
    "TagsResult", "InvalidateTagResult", "SwrEntry", "SwrCheckResult",
    "BulkWarmupResult", "SnapshotWarmupResult", "LlmProxyStatsResult",
    "PubSubMessage", "WorkflowCheckpoint", "WorkflowRun",
    "PubSubClient", "WorkflowClient",
    # Edge Cache (Feature #5)
    "EdgeCacheClient", "EdgeCacheConfig", "EdgeCacheConfigUpdate", "EdgePurgeOptions", "EdgeCacheStats",
]

T = TypeVar("T")

EmbedFn = Callable[[str], Awaitable[list[float]]]

# Three-level confidence band for semantic cache hits.
SemanticConfidence = str  # Literal: 'high' | 'medium' | 'uncertain'

# ── §2 Retry with Exponential Backoff ──────────────────────────────────────────

import random
import time as _time


class RetryConfig:
    """Command-level retry configuration with AWS-style full-jitter exponential backoff.

    :param max_retries:   Maximum retries per command (default: 3). Set 0 to disable.
    :param base_delay_s:  Base delay in seconds for first retry (default: 0.05).
    :param max_delay_s:   Maximum delay cap in seconds (default: 2.0).
    :param is_retryable:  Custom predicate ``(Exception) -> bool``. Default: retries on
                          ``ConnectionError``, ``TimeoutError``, ``BrokenPipeError``,
                          and ``redis.ConnectionError``.
    """

    def __init__(
        self,
        max_retries: int = 3,
        base_delay_s: float = 0.05,
        max_delay_s: float = 2.0,
        is_retryable: Optional[Callable[[Exception], bool]] = None,
    ) -> None:
        self.max_retries = max_retries
        self.base_delay_s = base_delay_s
        self.max_delay_s = max_delay_s
        self.is_retryable = is_retryable or _is_transient_error


def _is_transient_error(exc: Exception) -> bool:
    """Default retryable-error check for transient network/Redis errors."""
    import redis.exceptions as rexc
    return isinstance(exc, (ConnectionError, TimeoutError, BrokenPipeError, OSError,
                            rexc.ConnectionError, rexc.TimeoutError, rexc.BusyLoadingError))


async def _with_retry(fn: Callable[[], Awaitable[T]], cfg: RetryConfig) -> T:
    """Execute *fn* with full-jitter exponential backoff."""
    last_err: Optional[Exception] = None
    for attempt in range(cfg.max_retries + 1):
        try:
            return await fn()
        except Exception as exc:
            last_err = exc
            if attempt >= cfg.max_retries or not cfg.is_retryable(exc):
                raise
            exp_delay = cfg.base_delay_s * (2 ** attempt)
            jittered = random.random() * min(cfg.max_delay_s, exp_delay)
            await asyncio.sleep(jittered)
    raise last_err  # type: ignore[misc]


# ── §3 OpenTelemetry Tracing (optional) ───────────────────────────────────────

# We use a duck-typed protocol so users can pass any OTEL tracer without us
# depending on the opentelemetry package at install time.


class _NoopSpan:
    """No-op span used when no OTEL tracer is configured."""
    def set_attribute(self, key: str, value: Any) -> "_NoopSpan": return self  # noqa: E704
    def set_status(self, status: Any) -> "_NoopSpan": return self  # noqa: E704
    def end(self) -> None: pass  # noqa: E704


class _NoopTracer:
    """No-op tracer – zero overhead when OTEL is not configured."""
    def start_span(self, name: str, **kwargs: Any) -> _NoopSpan:
        return _NoopSpan()

# ── Prompt normalisation ───────────────────────────────────────────────────────

_DEFAULT_FILLER_WORDS = [
    # EN
    "please", "hey", "hi", "hello",
    "could you", "can you", "would you", "will you",
    "just", "quickly", "briefly", "simply",
    "tell me", "show me", "give me", "help me", "assist me",
    "explain to me", "describe to me",
    "i need", "i want", "i would like", "i'd like", "i'm looking for",
    # DE
    "bitte", "mal eben", "schnell", "kurz", "einfach",
    "kannst du", "könntest du", "könnten sie", "würden sie", "würdest du",
    "hallo", "hi", "hey",
    "sag mir", "zeig mir", "gib mir", "hilf mir", "erkläre mir", "erklär mir",
    "ich brauche", "ich möchte", "ich hätte gerne", "ich suche",
    # FR
    "s'il vous plaît", "svp", "stp", "bonjour", "salut", "allô",
    "pouvez-vous", "pourriez-vous", "peux-tu", "pourrais-tu",
    "dis-moi", "dites-moi", "montre-moi", "montrez-moi",
    "j'ai besoin de", "je voudrais", "je cherche", "je souhaite",
    "expliquez-moi", "explique-moi", "aidez-moi", "aide-moi",
    # ES
    "por favor", "hola", "oye",
    "puedes", "podrías", "podría usted", "me puedes", "me podrías",
    "dime", "dígame", "muéstrame", "muéstreme", "dame", "deme",
    "necesito", "quisiera", "me gustaría", "quiero saber",
    "ayúdame", "ayúdeme", "explícame", "explíqueme",
    # IT
    "per favore", "perfavore", "ciao", "salve", "ehi",
    "potresti", "mi potresti", "potrebbe", "mi potrebbe",
    "dimmi", "mi dica", "mostrami", "dammi", "mi dia",
    "ho bisogno di", "vorrei", "mi piacerebbe",
    "aiutami", "mi aiuti", "spiegami", "mi spieghi",
    # PT
    "por favor", "olá", "oi", "ei",
    "pode", "poderia", "você poderia", "você pode", "podes",
    "me diga", "diga-me", "me mostre", "mostre-me", "me dê", "dê-me",
    "preciso de", "gostaria de", "quero saber", "estou procurando",
    "me ajude", "ajude-me", "explique-me", "me explique",
]


def _normalize_prompt(text: str, filler_words: list[str] | None = None) -> str:
    """Strip filler words, lowercase, collapse whitespace. +8–12% hit-rate uplift."""
    import re
    s = text.strip().lower()
    for fw in (filler_words or _DEFAULT_FILLER_WORDS):
        s = re.sub(rf"\b{re.escape(fw)}\b", "", s, flags=re.IGNORECASE)
    s = re.sub(r"\s+", " ", s)
    s = re.sub(r"[?!]+$", "?", s)
    return s.strip()


def _confidence_band(
    similarity: float, threshold: float, high_threshold: float
) -> SemanticConfidence:
    if similarity >= high_threshold:
        return "high"
    if similarity >= threshold:
        return "medium"
    return "uncertain"


# ── §4 Namespace Auto-Detection ────────────────────────────────────────────────

_CODE_KEYWORDS = [
    "function ", "def ", "class ", "import ", "const ", "let ", "var ",
    "return ", " => ", "void ", "public class", "func ", "#include", "package ",
    "struct {", "interface {", "async def", "lambda ", "#!/",
]
_TRANSLATION_KEYWORDS = [
    "translate", "übersetze", "auf deutsch", "auf englisch",
    "in english", "in german", "ins deutsche", "ins englische", "übersetz",
    "traduce", "traduis", "vertaal",
]
_SUMMARY_KEYWORDS = [
    "summarize", "summarise", "summary", "zusammenfass", "tl;dr", "tldr",
    "key points", "stichpunkte", "fasse zusammen", "give me a brief",
    "kurze zusammenfassung", "in a nutshell",
]
_QA_PREFIXES = [
    "what ", "who ", "where ", "when ", "why ", "how ", "which ",
    "is ", "are ", "was ", "were ", "does ", "do ", "did ",
    "can ", "could ", "would ", "should ", "will ",
    "wer ", "wie ", "wo ", "wann ", "warum ", "welche", "wieso ",
]


def detect_namespace(prompt: str) -> str:
    """
    §4 – Classify a prompt into one of 5 semantic namespaces using text heuristics.

    Overhead: < 0.1 ms. No embedding required.

    Returns one of:
    ``cachly:sem:code``, ``cachly:sem:translation``, ``cachly:sem:summary``,
    ``cachly:sem:qa``, ``cachly:sem:creative``
    """
    s = prompt.strip().lower()
    for kw in _CODE_KEYWORDS:
        if kw in s:
            return "cachly:sem:code"
    for kw in _TRANSLATION_KEYWORDS:
        if kw in s:
            return "cachly:sem:translation"
    for kw in _SUMMARY_KEYWORDS:
        if kw in s:
            return "cachly:sem:summary"
    for prefix in _QA_PREFIXES:
        if s.startswith(prefix):
            return "cachly:sem:qa"
    if s.rstrip().endswith("?"):
        return "cachly:sem:qa"
    return "cachly:sem:creative"


# ── §8 Cache-Warming types ─────────────────────────────────────────────────────

class WarmupResult:
    """Result of a :meth:`SemanticCache.warmup` call (§8)."""
    def __init__(self, warmed: int = 0, skipped: int = 0) -> None:
        self.warmed = warmed    # freshly computed and indexed
        self.skipped = skipped  # already present (hit during warmup)

    def __repr__(self) -> str:
        return f"WarmupResult(warmed={self.warmed}, skipped={self.skipped})"


class PoolConfig:
    """Connection pool & keep-alive configuration.

    :param keep_alive_s:       Interval in seconds between PING health-checks. Set 0 to disable. Default: 30.
    :param max_retries:        Maximum reconnect retries with exponential backoff. Default: 10.
    :param base_retry_delay_s: Base delay in seconds for the first retry. Default: 0.1.
    :param max_retry_delay_s:  Maximum retry delay cap in seconds. Default: 10.
    :param idle_timeout_s:     Close connection after this many seconds of inactivity. 0 = disabled. Default: 0.
    :param on_error:           Optional callback ``(Exception) -> None`` for connection errors.
    :param on_reconnect:       Optional callback ``() -> None`` fired on successful reconnect.
    """

    def __init__(
        self,
        keep_alive_s: float = 30.0,
        max_retries: int = 10,
        base_retry_delay_s: float = 0.1,
        max_retry_delay_s: float = 10.0,
        idle_timeout_s: float = 0,
        on_error: Optional[Callable[[Exception], None]] = None,
        on_reconnect: Optional[Callable[[], None]] = None,
    ) -> None:
        self.keep_alive_s = keep_alive_s
        self.max_retries = max_retries
        self.base_retry_delay_s = base_retry_delay_s
        self.max_retry_delay_s = max_retry_delay_s
        self.idle_timeout_s = idle_timeout_s
        self.on_error = on_error
        self.on_reconnect = on_reconnect


class CachlyConfig:
    """Configuration for :class:`CachlyClient`."""

    def __init__(
        self,
        url: str,
        connect_timeout: float = 5.0,
        embed_fn: Optional[EmbedFn] = None,
        vector_url: Optional[str] = None,
        batch_url: Optional[str] = None,
        pubsub_url: Optional[str] = None,
        workflow_url: Optional[str] = None,
        llm_proxy_url: Optional[str] = None,
        edge_url: Optional[str] = None,
        edge_api_url: Optional[str] = None,
        pool: Optional[PoolConfig] = None,
        retry: Optional[RetryConfig] = None,
        otel_tracer: Any = None,
    ) -> None:
        self.url = url
        self.connect_timeout = connect_timeout
        self.embed_fn = embed_fn
        self.vector_url = vector_url
        #: Cachly KV Batch API URL (``CACHLY_BATCH_URL`` from dashboard).
        #: Format: ``https://api.cachly.dev/v1/cache/{token}``
        #: When set, :meth:`CachlyClient.batch` sends all ops in one HTTP request.
        #: Also enables tag-management, SWR, and bulk-warmup methods.
        self.batch_url = batch_url.rstrip("/") if batch_url else None
        #: Cachly Pub/Sub URL (``CACHLY_PUBSUB_URL`` from dashboard).
        #: Format: ``https://api.cachly.dev/v1/pubsub/{token}``
        self.pubsub_url = pubsub_url.rstrip("/") if pubsub_url else None
        #: Cachly Workflow URL (``CACHLY_WORKFLOW_URL`` from dashboard).
        #: Format: ``https://api.cachly.dev/v1/workflow/{token}``
        self.workflow_url = workflow_url.rstrip("/") if workflow_url else None
        #: Cachly LLM Proxy URL (``CACHLY_LLM_PROXY_URL`` from dashboard).
        #: Format: ``https://api.cachly.dev/v1/llm-proxy/{token}``
        self.llm_proxy_url = llm_proxy_url.rstrip("/") if llm_proxy_url else None
        #: Cachly Edge Cache Worker URL (``CACHLY_EDGE_URL`` from dashboard).
        #: Format: ``https://edge.cachly.dev/v1/sem/{token}``
        #: When set, semantic-search reads are routed through the Cloudflare Edge Worker.
        self.edge_url = edge_url.rstrip("/") if edge_url else None
        #: Cachly Edge Cache Management API URL (``CACHLY_EDGE_API_URL`` from dashboard).
        #: Format: ``https://api.cachly.dev/v1/edge/{token}``
        #: When set, :attr:`CachlyClient.edge` is available for config/purge/stats.
        self.edge_api_url = edge_api_url.rstrip("/") if edge_api_url else None
        #: §4 – Connection pooling & keep-alive settings.
        self.pool = pool or PoolConfig()
        #: §2 – Command-level retry with exponential backoff.
        self.retry = retry or RetryConfig()
        #: §3 – OpenTelemetry Tracer instance (optional).
        #: Pass ``opentelemetry.trace.get_tracer("my-app")`` to instrument all operations.
        self.otel_tracer = otel_tracer


class SemanticResult:
    """Return value of :meth:`SemanticCache.get_or_set`."""

    def __init__(
        self,
        value: Any,
        hit: bool,
        similarity: Optional[float] = None,
        confidence: Optional[SemanticConfidence] = None,
    ) -> None:
        self.value = value
        self.hit = hit
        self.similarity = similarity
        self.confidence = confidence

    def __repr__(self) -> str:
        sim = f"{self.similarity:.3f}" if self.similarity is not None else "None"
        conf = f", confidence={self.confidence}" if self.confidence else ""
        return f"SemanticResult(hit={self.hit}, similarity={sim}{conf})"


# ── HTTP helpers (stdlib only – no extra deps) ─────────────────────────────────

async def _http_request(method: str, url: str, body: Optional[dict] = None) -> dict:
    """Run a synchronous urllib request in the thread pool to avoid blocking the event loop."""
    payload = json.dumps(body).encode() if body else None
    loop = asyncio.get_running_loop()

    def _sync() -> dict:
        req = urllib.request.Request(
            url,
            data=payload,
            headers={"Content-Type": "application/json"} if payload else {},
            method=method,
        )
        try:
            with urllib.request.urlopen(req, timeout=5) as resp:
                return json.loads(resp.read())
        except urllib.error.HTTPError as exc:
            return json.loads(exc.read()) if exc.fp else {}

    return await loop.run_in_executor(None, _sync)


async def _http_sse_stream(method: str, url: str, body: Optional[dict] = None):
    """
    Async generator that yields SSE ``data:`` events as parsed dicts.

    Runs a blocking urllib reader in a daemon thread and bridges events
    through an ``asyncio.Queue`` to avoid blocking the event loop.
    An empty JSON object ``{}`` from the backend is treated as the done-sentinel.
    """
    import queue as _queue
    import threading as _threading

    payload = json.dumps(body).encode() if body else None
    q: _queue.Queue = _queue.Queue(maxsize=512)

    def _reader() -> None:
        headers: dict = {"Accept": "text/event-stream"}
        if payload:
            headers["Content-Type"] = "application/json"
        req = urllib.request.Request(url, data=payload, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=60) as resp:
                for raw_line in resp:
                    q.put(raw_line)
            q.put(None)  # done sentinel
        except Exception as exc:  # noqa: BLE001
            q.put(exc)

    loop = asyncio.get_running_loop()
    _threading.Thread(target=_reader, daemon=True).start()

    while True:
        item = await loop.run_in_executor(None, q.get)
        if item is None:
            break
        if isinstance(item, Exception):
            raise item
        line = item.decode("utf-8", errors="replace").rstrip("\r\n") if isinstance(item, bytes) else str(item).rstrip("\r\n")
        if not line.startswith("data:"):
            continue
        data_str = line[5:].strip()
        if not data_str:
            continue
        try:
            obj = json.loads(data_str)
        except json.JSONDecodeError:
            obj = {"raw": data_str}
        if obj == {}:  # backend done-sentinel
            break
        yield obj


# ── Result types for new features (0.4.0) ────────────────────────────────────

class CacheStats:
    """Statistics returned by :meth:`SemanticCache.stats`."""

    def __init__(self, data: dict) -> None:
        self.hits: int = int(data.get("hits", 0))
        self.misses: int = int(data.get("misses", 0))
        self.hit_rate: float = float(data.get("hit_rate", 0.0))
        self.total: int = int(data.get("total", 0))
        self.namespaces: list = data.get("namespaces", [])
        self._raw = data

    def __repr__(self) -> str:
        return f"CacheStats(hits={self.hits}, misses={self.misses}, hit_rate={self.hit_rate:.3f})"


class BatchIndexResult:
    """Result of :meth:`SemanticCache.batch_index`."""

    def __init__(self, data: dict) -> None:
        self.indexed: int = int(data.get("indexed", 0))
        self.skipped: int = int(data.get("skipped", 0))

    def __repr__(self) -> str:
        return f"BatchIndexResult(indexed={self.indexed}, skipped={self.skipped})"


class GuardrailViolation:
    """A single guardrail violation."""

    def __init__(self, data: dict) -> None:
        self.type: str = data.get("type", "")
        self.pattern: str = data.get("pattern", "")
        self.action: str = data.get("action", "")

    def __repr__(self) -> str:
        return f"GuardrailViolation(type={self.type!r}, action={self.action!r})"


class GuardrailCheckResult:
    """Result of :meth:`SemanticCache.check_guardrail`."""

    def __init__(self, data: dict) -> None:
        self.safe: bool = bool(data.get("safe", True))
        self.violations: list[GuardrailViolation] = [GuardrailViolation(v) for v in data.get("violations", [])]

    def __repr__(self) -> str:
        return f"GuardrailCheckResult(safe={self.safe}, violations={len(self.violations)})"


class TagsResult:
    """Result of :meth:`CachlyClient.set_tags`."""

    def __init__(self, data: dict) -> None:
        self.key: str = data.get("key", "")
        self.tags: list[str] = data.get("tags", [])
        self.ok: bool = bool(data.get("ok", False))

    def __repr__(self) -> str:
        return f"TagsResult(key={self.key!r}, tags={self.tags})"


class InvalidateTagResult:
    """Result of :meth:`CachlyClient.invalidate_tag`."""

    def __init__(self, data: dict) -> None:
        self.tag: str = data.get("tag", "")
        self.keys_deleted: int = int(data.get("keys_deleted", 0))
        self.keys: list[str] = data.get("keys", [])
        self.duration_ms: int = int(data.get("duration_ms", 0))

    def __repr__(self) -> str:
        return f"InvalidateTagResult(tag={self.tag!r}, keys_deleted={self.keys_deleted})"


class SwrEntry:
    """A stale-while-revalidate key entry."""

    def __init__(self, data: dict) -> None:
        self.key: str = data.get("key", "")
        self.fetcher_hint: Optional[str] = data.get("fetcher_hint")
        self.stale_for: str = data.get("stale_for", "")
        self.refresh_at: str = data.get("refresh_at", "")

    def __repr__(self) -> str:
        return f"SwrEntry(key={self.key!r}, stale_for={self.stale_for!r})"


class SwrCheckResult:
    """Result of :meth:`CachlyClient.swr_check`."""

    def __init__(self, data: dict) -> None:
        self.stale_keys: list[SwrEntry] = [SwrEntry(e) for e in data.get("stale_keys", [])]
        self.count: int = int(data.get("count", 0))
        self.checked_at: str = data.get("checked_at", "")

    def __repr__(self) -> str:
        return f"SwrCheckResult(count={self.count})"


class BulkWarmupResult:
    """Result of :meth:`CachlyClient.bulk_warmup`."""

    def __init__(self, data: dict) -> None:
        self.warmed: int = int(data.get("warmed", 0))
        self.skipped: int = int(data.get("skipped", 0))
        self.duration_ms: int = int(data.get("duration_ms", 0))

    def __repr__(self) -> str:
        return f"BulkWarmupResult(warmed={self.warmed}, skipped={self.skipped})"


class SnapshotWarmupResult:
    """Result of :meth:`SemanticCache.snapshot_warmup`."""

    def __init__(self, data: dict) -> None:
        self.warmed: int = int(data.get("warmed", 0))
        self.duration_ms: int = int(data.get("duration_ms", 0))

    def __repr__(self) -> str:
        return f"SnapshotWarmupResult(warmed={self.warmed})"


class LlmProxyStatsResult:
    """Result of :meth:`CachlyClient.llm_proxy_stats`."""

    def __init__(self, data: dict) -> None:
        self.total_requests: int = int(data.get("total_requests", 0))
        self.cache_hits: int = int(data.get("cache_hits", 0))
        self.cache_misses: int = int(data.get("cache_misses", 0))
        self.estimated_saved_usd: float = float(data.get("estimated_saved_usd", 0.0))
        self.avg_latency_ms_cached: float = float(data.get("avg_latency_ms_cached", 0.0))
        self.avg_latency_ms_uncached: float = float(data.get("avg_latency_ms_uncached", 0.0))

    def __repr__(self) -> str:
        return (
            f"LlmProxyStatsResult(total={self.total_requests}, hits={self.cache_hits},"
            f" saved_usd={self.estimated_saved_usd:.4f})"
        )


class PubSubMessage:
    """A message received via :meth:`PubSubClient.subscribe`."""

    def __init__(self, data: dict) -> None:
        self.channel: str = data.get("channel", "")
        self.message: str = data.get("message", "")
        self.at: str = data.get("at", "")

    def __repr__(self) -> str:
        return f"PubSubMessage(channel={self.channel!r}, message={self.message!r})"


class WorkflowCheckpoint:
    """A workflow checkpoint."""

    def __init__(self, data: dict) -> None:
        self.id: str = data.get("id", "")
        self.run_id: str = data.get("run_id", "")
        self.step_index: int = int(data.get("step_index", 0))
        self.step_name: str = data.get("step_name", "")
        self.agent_name: str = data.get("agent_name", "")
        self.status: str = data.get("status", "")
        self.state: Optional[str] = data.get("state")
        self.output: Optional[str] = data.get("output")
        self.duration_ms: int = int(data.get("duration_ms", 0))
        self._raw = data

    def __repr__(self) -> str:
        return f"WorkflowCheckpoint(run_id={self.run_id!r}, step={self.step_name!r}, status={self.status!r})"


class WorkflowRun:
    """Summary of a workflow run."""

    def __init__(self, data: dict) -> None:
        self.run_id: str = data.get("run_id", "")
        self.steps: int = int(data.get("steps", 0))
        self.latest_status: str = data.get("latest_status", "")
        self._raw = data

    def __repr__(self) -> str:
        return f"WorkflowRun(run_id={self.run_id!r}, steps={self.steps}, status={self.latest_status!r})"


class SemanticCache:
    """
    Cache LLM responses by *meaning*, not just exact key.

    ### With pgvector index (recommended – pass ``vector_url`` to :class:`CachlyClient`)

    * Lookup: one PostgreSQL HNSW nearest-neighbour query – O(log n)
    * Storage: embedding stored in pgvector, value in Valkey
    * Scales to millions of entries without performance degradation

    ### Without pgvector (legacy fallback)

    Linear ``SCAN`` over ``{ns}:emb:*`` keys in Valkey.
    Suitable up to ~1 000 entries.

    Example with OpenAI::

        import openai
        client_ai = openai.AsyncOpenAI()

        async def embed(text: str) -> list[float]:
            resp = await client_ai.embeddings.create(
                model="text-embedding-3-small", input=text
            )
            return resp.data[0].embedding

        cache = CachlyClient(
            url=CACHLY_URL,
            embed_fn=embed,
            vector_url=CACHLY_VECTOR_URL,   # from dashboard
        )
        result = await cache.semantic.get_or_set(
            prompt="What is semantic caching?",
            fn=lambda: ask_gpt("What is semantic caching?"),
            similarity_threshold=0.92,
            ttl=3600,
        )
    """

    _NAMESPACE = "cachly:sem"

    def __init__(
        self,
        redis: aioredis.Redis,
        embed_fn: EmbedFn,
        vector_url: Optional[str] = None,
    ) -> None:
        self._redis = redis
        self._embed_fn = embed_fn
        self._vector_url = vector_url.rstrip("/") if vector_url else None
        self._edge_url: Optional[str] = None  # Set via _set_edge_url when edge caching enabled

    def _set_edge_url(self, edge_url: Optional[str]) -> None:
        """
        Enable or update the Cloudflare Edge Cache Worker URL.

        When set, search reads are routed through the edge for sub-1ms latency.
        Writes (index, delete, flush) always go to origin.

        :param edge_url: Edge Worker URL or ``None`` to disable.
        """
        self._edge_url = edge_url.rstrip("/") if edge_url else None

    @property
    def _search_url(self) -> Optional[str]:
        """Returns the effective search URL (edge when configured, origin otherwise)."""
        return self._edge_url or self._vector_url

    # ── Internal helpers ───────────────────────────────────────────────────────

    @staticmethod
    def _val_key(emb_key: str) -> str:
        """Derive the val key from an emb key: ``{ns}:emb:{uuid}`` → ``{ns}:val:{uuid}``."""
        i = emb_key.rfind(":")
        uuid_part = emb_key[i:]
        ns_type = emb_key[:i]
        j = ns_type.rfind(":")
        ns = ns_type[:j]
        return ns + ":val" + uuid_part

    @staticmethod
    def _uuid_from_key(key: str) -> str:
        """Extract UUID from a bare UUID string or a ``{ns}:*:{uuid}`` key."""
        i = key.rfind(":")
        return key[i + 1:] if i >= 0 else key

    @staticmethod
    def _cosine_similarity(a: list[float], b: list[float]) -> float:
        dot = sum(x * y for x, y in zip(a, b))
        norm_a = math.sqrt(sum(x * x for x in a))
        norm_b = math.sqrt(sum(x * x for x in b))
        if norm_a == 0 or norm_b == 0:
            return 0.0
        return dot / (norm_a * norm_b)

    # ── Public API ─────────────────────────────────────────────────────────────

    async def get_or_set(
        self,
        prompt: str,
        fn: Callable[[], Awaitable[T]],
        *,
        similarity_threshold: float = 0.85,
        ttl: Optional[int] = None,
        namespace: Optional[str] = None,
        auto_namespace: bool = False,
        normalize_prompt: bool = True,
        filler_words: Optional[list[str]] = None,
        high_confidence_threshold: float = 0.97,
        use_adaptive_threshold: bool = False,
        quantize: Optional[str] = None,  # None | "int8"  (§7)
        use_hybrid: bool = False,         # §3 BM25+Vector RRF
    ) -> SemanticResult:
        """
        Return a cached response for semantically similar prompts, or call *fn*
        and cache the result.

        :param prompt:                    The input text / user query.
        :param fn:                        The expensive coroutine to execute on cache miss.
        :param similarity_threshold:      Cosine similarity cutoff (0–1). Default: 0.85.
        :param ttl:                       Time-to-live in seconds for new cache entries.
        :param namespace:                 Redis key namespace (default: ``cachly:sem``).
        :param auto_namespace:            §4 – auto-classify into :code/:translation/:summary/:qa/:creative.
                                          Ignored when *namespace* is set explicitly. Default: ``False``.
        :param normalize_prompt:          Strip filler words before embedding (default: True).
        :param filler_words:              Custom filler words to strip.
        :param high_confidence_threshold: Similarity ≥ this → confidence='high'. Default: 0.97.
        :param use_adaptive_threshold:    Use server-side F1-calibrated threshold (§1). Requires vectorUrl.
        :param quantize:                  ``'int8'`` to quantize embedding payload ~8x (§7).
        :param use_hybrid:                Enable Hybrid BM25+Vector RRF search (§3). Requires vectorUrl.
        :returns:                         :class:`SemanticResult` with ``value``, ``hit``, ``similarity``, ``confidence``.
        """
        ns = namespace or self._NAMESPACE
        # §4 – auto-detect namespace when requested and no explicit namespace was given.
        if auto_namespace and not namespace:
            ns = detect_namespace(prompt)
        text_for_embed = _normalize_prompt(prompt, filler_words) if normalize_prompt else prompt

        # §1 – fetch adaptive threshold when requested.
        threshold = similarity_threshold
        if use_adaptive_threshold and self._vector_url:
            threshold = await self.adaptive_threshold(ns) or threshold

        query_embed = await self._embed_fn(text_for_embed)

        if self._vector_url:
            return await self._get_or_set_via_api(
                text_for_embed, query_embed, fn,
                similarity_threshold=threshold,
                ttl=ttl, ns=ns,
                high_confidence_threshold=high_confidence_threshold,
                quantize=quantize,
                use_hybrid=use_hybrid,
            )
        return await self._get_or_set_via_scan(
            text_for_embed, query_embed, fn,
            similarity_threshold=threshold,
            ttl=ttl, ns=ns,
            high_confidence_threshold=high_confidence_threshold,
            original_prompt=prompt,
        )

    # ── §8 Cache-Warming ───────────────────────────────────────────────────────

    async def warmup(
        self,
        entries: list[dict],
        *,
        similarity_threshold: float = 0.98,
        ttl: Optional[int] = None,
        namespace: Optional[str] = None,
        auto_namespace: bool = False,
        **kwargs: Any,
    ) -> "WarmupResult":
        """
        §8 – Pre-warm the semantic cache with a list of prompt/fn pairs.

        Each entry must be a dict ``{"prompt": str, "fn": Callable[[], Awaitable[Any]]}``.
        Optionally provide ``"namespace"`` per-entry to override the shared namespace.

        A high default threshold (0.98) means already-cached entries are returned as-is
        and only genuinely new prompts trigger *fn*.

        :returns: :class:`WarmupResult` with ``warmed`` and ``skipped`` counts.
        """
        result = WarmupResult()
        for entry in entries:
            prompt: str = entry.get("prompt", "")
            fn = entry.get("fn")
            if not prompt or not callable(fn):
                result.skipped += 1
                continue
            ns = entry.get("namespace") or namespace
            try:
                r = await self.get_or_set(
                    prompt, fn,  # type: ignore[arg-type]
                    similarity_threshold=similarity_threshold,
                    ttl=ttl,
                    namespace=ns,
                    auto_namespace=auto_namespace and not ns,
                    **kwargs,
                )
                if r.hit:
                    result.skipped += 1
                else:
                    result.warmed += 1
            except Exception:
                result.skipped += 1
        return result

    async def import_from_log(
        self,
        file_path: str,
        response_fn: Callable[[str], Awaitable[Any]],
        *,
        prompt_field: str = "prompt",
        batch_size: int = 50,
        namespace: Optional[str] = None,
        auto_namespace: bool = False,
        **kwargs: Any,
    ) -> "WarmupResult":
        """
        §8 – Import prompts from a JSONL file and warm the cache in batches.

        Each line must be a JSON object with a field named *prompt_field* (default: ``"prompt"``).
        *response_fn* is called for every cache miss.

        :param file_path:     Path to a JSONL file.
        :param response_fn:   ``async (prompt: str) → Any`` – called on cache miss.
        :param prompt_field:  JSON key that holds the prompt text (default: ``"prompt"``).
        :param batch_size:    Number of prompts processed per batch. Default: 50.
        :returns:             :class:`WarmupResult`.
        """
        import json as _json
        total = WarmupResult()

        with open(file_path, encoding="utf-8") as fh:
            lines = [l.strip() for l in fh if l.strip()]

        for i in range(0, len(lines), batch_size):
            batch_lines = lines[i : i + batch_size]
            entries: list[dict] = []
            for line in batch_lines:
                try:
                    obj = _json.loads(line)
                    p = str(obj.get(prompt_field, ""))
                    if not p:
                        continue
                    # Capture p in closure to avoid late-binding.
                    def _make_fn(prompt: str = p) -> Callable[[], Awaitable[Any]]:
                        async def _fn() -> Any:
                            return await response_fn(prompt)
                        return _fn
                    entries.append({"prompt": p, "fn": _make_fn(), "namespace": namespace})
                except Exception:
                    continue
            batch_result = await self.warmup(
                entries,
                auto_namespace=auto_namespace,
                **kwargs,
            )
            total.warmed += batch_result.warmed
            total.skipped += batch_result.skipped
        return total

    async def invalidate(self, key: str, namespace: Optional[str] = None) -> int:
        """
        Remove a single semantic cache entry.

        *key* may be a bare UUID or the full ``{ns}:emb:{uuid}`` format.
        When *key* contains the namespace (e.g. ``cachly:sem:myapp:emb:{uuid}``),
        the namespace is extracted automatically so the correct Redis keys are deleted.

        :returns: 1 if something was deleted, 0 otherwise.
        """
        # If namespace was not provided explicitly, try to extract it from the key.
        # Key format: "{ns}:emb:{uuid}" → ns = everything before the last ":emb:" segment.
        if namespace is None and ":emb:" in key:
            ns = key[: key.rfind(":emb:")]
        else:
            ns = namespace or self._NAMESPACE

        entry_id = self._uuid_from_key(key)
        val_key = f"{ns}:val:{entry_id}"
        n = await self._redis.delete(val_key)

        if self._vector_url:
            await _http_request("DELETE", f"{self._vector_url}/entries/{entry_id}")
            return 1
        emb_key = f"{ns}:emb:{entry_id}"
        n += await self._redis.delete(emb_key)
        return 1 if n > 0 else 0

    async def entries(self, namespace: Optional[str] = None) -> list[dict]:
        """
        List every cached prompt together with its entry ID.

        :returns: List of ``{"key": str, "prompt": str}`` dicts.
        """
        ns = namespace or self._NAMESPACE

        if self._vector_url:
            qs = urllib.parse.urlencode({"namespace": ns})
            data = await _http_request("GET", f"{self._vector_url}/entries?{qs}")
            return [
                {"key": f"{ns}:emb:{e['id']}", "prompt": e.get("prompt", "")}
                for e in data.get("data", [])
            ]

        result: list[dict] = []
        async for raw_key in self._redis.scan_iter(f"{ns}:emb:*", count=100):
            emb_key = raw_key.decode() if isinstance(raw_key, bytes) else raw_key
            entry_raw = await self._redis.get(emb_key)
            if not entry_raw:
                continue
            try:
                entry = json.loads(entry_raw)
                # Prefer original_prompt (stored since SDK 0.2.1) over normalized prompt.
                display_prompt = entry.get("original_prompt") or entry.get("prompt", "")
                result.append({"key": emb_key, "prompt": display_prompt})
            except (json.JSONDecodeError, KeyError):
                continue
        return result

    async def flush(self, namespace: Optional[str] = None) -> int:
        """
        Delete all entries in the namespace.

        :returns: Number of logical entries deleted.
        """
        ns = namespace or self._NAMESPACE

        # Always clean up Valkey val keys.
        val_keys = [k async for k in self._redis.scan_iter(f"{ns}:val:*", count=100)]
        if val_keys:
            await self._redis.delete(*val_keys)

        if self._vector_url:
            qs = urllib.parse.urlencode({"namespace": ns})
            data = await _http_request("DELETE", f"{self._vector_url}/flush?{qs}")
            return int(data.get("deleted", len(val_keys)))

        emb_keys = [k async for k in self._redis.scan_iter(f"{ns}:emb:*", count=100)]
        if emb_keys:
            await self._redis.delete(*emb_keys)
        return len(emb_keys)

    async def size(self, namespace: Optional[str] = None) -> int:
        """Return the number of entries currently in the semantic cache.
        O(1) with pgvector, O(n) SCAN otherwise."""
        ns = namespace or self._NAMESPACE

        if self._vector_url:
            qs = urllib.parse.urlencode({"namespace": ns})
            data = await _http_request("GET", f"{self._vector_url}/size?{qs}")
            return int(data.get("size", 0))

        count = 0
        async for _ in self._redis.scan_iter(f"{ns}:emb:*", count=100):
            count += 1
        return count

    # ── Private – pgvector API path ────────────────────────────────────────────

    # ── §1 Adaptive Threshold ──────────────────────────────────────────────────

    async def feedback(
        self,
        hit_id: str,
        accepted: bool,
        similarity: float = 0.0,
        namespace: Optional[str] = None,
    ) -> bool:
        """
        Record whether a cache hit was accepted as correct (§1 Adaptive Threshold).

        :param hit_id:     The entry UUID returned in :attr:`SemanticResult.hit_id`.
        :param accepted:   ``True`` if the cached answer was correct.
        :param similarity: Cosine similarity score of the hit.
        :param namespace:  Key namespace (default: ``cachly:sem``).
        :returns:          ``True`` on success, ``False`` when vectorUrl is not set.
        """
        if not self._vector_url or not hit_id:
            return False
        ns = namespace or self._NAMESPACE
        try:
            await _http_request("POST", f"{self._vector_url}/feedback", {
                "hit_id": hit_id,
                "accepted": accepted,
                "similarity": similarity,
                "namespace": ns,
            })
            return True
        except Exception:
            return False

    async def adaptive_threshold(self, namespace: Optional[str] = None) -> float:
        """
        Return the server-side F1-calibrated threshold for the namespace (§1).

        Falls back to ``0.85`` when no data exists or vectorUrl is not set.
        """
        if not self._vector_url:
            return 0.85
        ns = namespace or self._NAMESPACE
        try:
            resp = await _http_request("GET",
                f"{self._vector_url}/threshold?namespace={ns}")
            return float(resp.get("threshold", 0.85))
        except Exception:
            return 0.85

    # ── A: set_threshold ───────────────────────────────────────────────────────

    async def set_threshold(self, namespace: Optional[str] = None, *, threshold: float) -> bool:
        """
        Manually set the F1-calibrated similarity threshold for a namespace (§1).

        :param namespace:  Key namespace (default: ``cachly:sem``).
        :param threshold:  New threshold value (0.0–1.0).
        :returns:          ``True`` on success.
        """
        if not self._vector_url:
            return False
        ns = namespace or self._NAMESPACE
        try:
            data = await _http_request("POST", f"{self._vector_url}/threshold", {
                "namespace": ns,
                "threshold": threshold,
            })
            return bool(data.get("ok", False))
        except Exception:
            return False

    # ── B: stats ───────────────────────────────────────────────────────────────

    async def stats(self, namespace: Optional[str] = None) -> "CacheStats":
        """
        Return semantic cache statistics (hits, misses, hit rate, namespace breakdown).

        When ``vector_url`` is set the server returns aggregated stats.
        Otherwise the local Valkey counters are read.

        :param namespace: Key namespace (default: ``cachly:sem``).
        :returns:         :class:`CacheStats`.
        """
        ns = namespace or self._NAMESPACE
        if self._vector_url:
            qs = urllib.parse.urlencode({"namespace": ns})
            data = await _http_request("GET", f"{self._vector_url}/stats?{qs}")
        else:
            raw_hits = await self._redis.get(f"{ns}:stats:hits")
            raw_misses = await self._redis.get(f"{ns}:stats:misses")
            hits = int(raw_hits or 0)
            misses = int(raw_misses or 0)
            total = hits + misses
            data = {
                "hits": hits,
                "misses": misses,
                "total": total,
                "hit_rate": hits / total if total > 0 else 0.0,
            }
        return CacheStats(data)

    # ── C: stream_search (SSE) ─────────────────────────────────────────────────

    async def stream_search(
        self,
        prompt: str,
        *,
        threshold: Optional[float] = None,
        namespace: Optional[str] = None,
    ):
        """
        Semantically search and stream results via SSE (§C).

        Yields event dicts from ``POST /v1/sem/:token/search/stream``.
        Requires ``vector_url``.

        Event shapes:

        * ``{"found": True, "id": "uuid", "similarity": 0.94}`` – hit metadata
        * ``{"text": "chunk"}`` – streamed value chunk
        * (generator ends when backend closes the stream)

        :param prompt:    User query.
        :param threshold: Similarity threshold (default: 0.85).
        :param namespace: Key namespace.

        Example::

            async for event in cache.semantic.stream_search("What is caching?"):
                if event.get("found"):
                    print("HIT", event["id"])
                elif "text" in event:
                    print(event["text"], end="", flush=True)
        """
        if not self._vector_url:
            raise RuntimeError("stream_search requires vector_url")
        ns = namespace or self._NAMESPACE
        embedding = await self._embed_fn(prompt)
        body: dict[str, Any] = {
            "embedding": embedding,
            "namespace": ns,
            "threshold": threshold if threshold is not None else 0.85,
            "prompt": prompt,
        }
        async for event in _http_sse_stream("POST", f"{self._vector_url}/search/stream", body):
            yield event

    # ── D: batch_index ─────────────────────────────────────────────────────────

    async def batch_index(self, entries: list[dict]) -> "BatchIndexResult":
        """
        Bulk-index up to 500 entries in a single request.

        Each entry dict must contain:
          * ``id`` (str) – UUID
          * ``prompt`` (str)
          * ``embedding`` (list[float])

        Optional per-entry fields: ``namespace`` (str), ``expires_at`` (ISO-8601 str).

        :param entries: List of entry dicts (max 500).
        :returns:       :class:`BatchIndexResult`.
        """
        if not self._vector_url:
            raise RuntimeError("batch_index requires vector_url")
        data = await _http_request("POST", f"{self._vector_url}/entries/batch", {"entries": entries})
        return BatchIndexResult(data)

    # ── E: create_index ────────────────────────────────────────────────────────

    async def create_index(
        self,
        namespace: str,
        *,
        dimensions: int = 1536,
        model: str = "text-embedding-3-small",
        metric: str = "cosine",
        hybrid_enabled: bool = False,
    ) -> dict:
        """
        Create a new vector index for a namespace.

        :param namespace:      Namespace identifier (e.g. ``"my:ns"``).
        :param dimensions:     Embedding dimensions. Default: 1536.
        :param model:          Embedding model name. Default: ``"text-embedding-3-small"``.
        :param metric:         Distance metric (``"cosine"`` or ``"euclidean"``). Default: ``"cosine"``.
        :param hybrid_enabled: Enable BM25+Vector hybrid search. Default: ``False``.
        :returns:              Server response dict.
        """
        if not self._vector_url:
            raise RuntimeError("create_index requires vector_url")
        return await _http_request("POST", f"{self._vector_url}/indexes", {
            "namespace": namespace,
            "dimensions": dimensions,
            "model": model,
            "metric": metric,
            "hybrid_enabled": hybrid_enabled,
        })

    # ── F: delete_index ────────────────────────────────────────────────────────

    async def delete_index(self, namespace: str) -> bool:
        """
        Delete the vector index for a namespace.

        :param namespace: Namespace identifier.
        :returns:         ``True`` on success.
        """
        if not self._vector_url:
            raise RuntimeError("delete_index requires vector_url")
        encoded = urllib.parse.quote(namespace, safe="")
        data = await _http_request("DELETE", f"{self._vector_url}/indexes/{encoded}")
        return bool(data.get("ok", False))

    # ── G: set_metadata ────────────────────────────────────────────────────────

    async def set_metadata(self, entry_id: str, metadata: dict) -> bool:
        """
        Attach JSONB metadata to a semantic cache entry.

        :param entry_id: UUID of the entry.
        :param metadata: Arbitrary JSON-serializable metadata dict.
        :returns:        ``True`` on success.
        """
        if not self._vector_url:
            raise RuntimeError("set_metadata requires vector_url")
        data = await _http_request("POST", f"{self._vector_url}/metadata", {
            "entry_id": entry_id,
            "metadata": metadata,
        })
        return bool(data.get("ok", False))

    # ── H: filtered_search ─────────────────────────────────────────────────────

    async def filtered_search(
        self,
        prompt: str,
        *,
        namespace: Optional[str] = None,
        threshold: float = 0.85,
        filter: Optional[dict] = None,
        limit: int = 5,
    ) -> list[dict]:
        """
        Semantic search with server-side metadata filter.

        :param prompt:    User query (embedding generated automatically).
        :param namespace: Key namespace (default: ``cachly:sem``).
        :param threshold: Similarity threshold. Default: 0.85.
        :param filter:    Metadata filter dict (e.g. ``{"lang": "de"}``).
        :param limit:     Maximum results. Default: 5.
        :returns:         List of matching entry dicts.
        """
        if not self._vector_url:
            raise RuntimeError("filtered_search requires vector_url")
        ns = namespace or self._NAMESPACE
        embedding = await self._embed_fn(prompt)
        body: dict[str, Any] = {
            "prompt": prompt,
            "embedding": embedding,
            "namespace": ns,
            "threshold": threshold,
            "limit": limit,
        }
        if filter:
            body["filter"] = filter
        data = await _http_request("POST", f"{self._vector_url}/search/filtered", body)
        return data.get("results", [])

    # ── I: set_guardrail ───────────────────────────────────────────────────────

    async def set_guardrail(
        self,
        namespace: Optional[str] = None,
        *,
        pii_action: str = "flag",
        toxic_action: str = "flag",
        toxic_threshold: float = 0.8,
    ) -> bool:
        """
        Configure content-safety guardrails for a namespace.

        :param namespace:       Key namespace (default: ``cachly:sem``).
        :param pii_action:      Action on PII detection: ``"block"`` or ``"flag"``.
        :param toxic_action:    Action on toxicity detection: ``"block"`` or ``"flag"``.
        :param toxic_threshold: Toxicity score threshold (0.0–1.0). Default: 0.8.
        :returns:               ``True`` on success.
        """
        if not self._vector_url:
            raise RuntimeError("set_guardrail requires vector_url")
        ns = namespace or self._NAMESPACE
        data = await _http_request("POST", f"{self._vector_url}/guardrails", {
            "namespace": ns,
            "pii_action": pii_action,
            "toxic_action": toxic_action,
            "toxic_threshold": toxic_threshold,
        })
        return bool(data.get("ok", False))

    # ── J: delete_guardrail ────────────────────────────────────────────────────

    async def delete_guardrail(self, namespace: Optional[str] = None) -> bool:
        """
        Remove the guardrail configuration for a namespace.

        :param namespace: Key namespace (default: ``cachly:sem``).
        :returns:         ``True`` on success.
        """
        if not self._vector_url:
            raise RuntimeError("delete_guardrail requires vector_url")
        ns = namespace or self._NAMESPACE
        encoded = urllib.parse.quote(ns, safe="")
        data = await _http_request("DELETE", f"{self._vector_url}/guardrails/{encoded}")
        return bool(data.get("ok", False))

    # ── K: check_guardrail ─────────────────────────────────────────────────────

    async def check_guardrail(self, text: str, namespace: Optional[str] = None) -> "GuardrailCheckResult":
        """
        Check text against the configured guardrails (PII, toxicity).

        :param text:      Text to check.
        :param namespace: Key namespace (default: ``cachly:sem``).
        :returns:         :class:`GuardrailCheckResult`.
        """
        if not self._vector_url:
            raise RuntimeError("check_guardrail requires vector_url")
        ns = namespace or self._NAMESPACE
        data = await _http_request("POST", f"{self._vector_url}/guardrails/check", {
            "text": text,
            "namespace": ns,
        })
        return GuardrailCheckResult(data)

    # ── T: snapshot_warmup ─────────────────────────────────────────────────────

    async def snapshot_warmup(
        self,
        namespace: Optional[str] = None,
        *,
        limit: int = 100,
    ) -> "SnapshotWarmupResult":
        """
        Re-warm the semantic cache from existing pgvector index entries.

        Useful after a cache flush or a new deployment to pre-populate Valkey
        from the existing pgvector index without re-calling the embedding function.

        :param namespace: Key namespace (default: ``cachly:sem``).
        :param limit:     Maximum entries to re-warm. Default: 100.
        :returns:         :class:`SnapshotWarmupResult`.
        """
        if not self._vector_url:
            raise RuntimeError("snapshot_warmup requires vector_url")
        ns = namespace or self._NAMESPACE
        data = await _http_request("POST", f"{self._vector_url}/warmup/snapshot", {
            "namespace": ns,
            "limit": limit,
        })
        return SnapshotWarmupResult(data)

    # ── §7 int8 Quantization ───────────────────────────────────────────────────

    @staticmethod
    def quantize_embedding(vec: list[float]) -> dict:
        """
        Scalar-quantize a float embedding to int8 (§7).

        Reduces API JSON payload ~8x with <1% cosine-similarity quality loss.
        Pass ``quantize='int8'`` in :meth:`get_or_set` to use automatically.

        :returns: ``{"values": [...], "min": float, "max": float}``
        """
        if not vec:
            return {"values": [], "min": 0.0, "max": 0.0}
        min_val = min(vec)
        max_val = max(vec)
        rng = max_val - min_val
        if rng == 0:
            return {"values": [0] * len(vec), "min": min_val, "max": max_val}
        scale = 255.0 / rng
        values = []
        for v in vec:
            q = int(round(scale * (v - min_val))) - 128
            values.append(max(-128, min(127, q)))
        return {"values": values, "min": min_val, "max": max_val}

    # ── Internal API path ──────────────────────────────────────────────────────

    async def _get_or_set_via_api(
        self,
        normalized_prompt: str,
        query_embed: list[float],
        fn: Callable[[], Awaitable[T]],
        *,
        similarity_threshold: float,
        ttl: Optional[int],
        ns: str,
        high_confidence_threshold: float,
        quantize: Optional[str] = None,
        use_hybrid: bool = False,  # §3 BM25+Vector RRF
    ) -> SemanticResult:
        assert self._vector_url  # guaranteed by caller

        # 1. §7 – build search body with optional int8 quantization
        if quantize == "int8":
            search_body: dict[str, Any] = {
                "embedding_q8": self.quantize_embedding(query_embed),
                "namespace": ns,
                "threshold": similarity_threshold,
            }
        else:
            search_body = {
                "embedding": query_embed,
                "namespace": ns,
                "threshold": similarity_threshold,
            }

        # §3 – hybrid BM25+Vector RRF: include prompt flag so backend runs FTS too.
        if use_hybrid and normalized_prompt:
            search_body["hybrid"] = True
            search_body["prompt"] = normalized_prompt
        search_data = await _http_request("POST", f"{self._vector_url}/search", search_body)

        if search_data.get("found") and (entry_id := search_data.get("id")):
            val_key = f"{ns}:val:{entry_id}"
            val_raw = await self._redis.get(val_key)
            if val_raw is not None:
                try:
                    sim = search_data.get("similarity") or similarity_threshold
                    confidence = _confidence_band(sim, similarity_threshold, high_confidence_threshold)
                    # Stats – fire-and-forget
                    asyncio.create_task(self._redis.incr(f"{ns}:stats:hits"))
                    return SemanticResult(
                        value=json.loads(val_raw),
                        hit=True,
                        similarity=sim,
                        confidence=confidence,
                    )
                except (json.JSONDecodeError, TypeError):
                    pass
            # Orphaned index entry → fall through to miss.

        # 2. Cache miss
        asyncio.create_task(self._redis.incr(f"{ns}:stats:misses"))
        value = await fn()
        entry_id = str(uuid.uuid4())
        val_key = f"{ns}:val:{entry_id}"
        val_payload = json.dumps(value)

        if ttl:
            await self._redis.setex(val_key, ttl, val_payload)
        else:
            await self._redis.set(val_key, val_payload)

        # Index embedding (fire-and-forget)
        index_body: dict[str, Any] = {
            "id": entry_id,
            "prompt": normalized_prompt,
            "namespace": ns,
        }
        if quantize == "int8":
            index_body["embedding_q8"] = self.quantize_embedding(query_embed)
        else:
            index_body["embedding"] = query_embed
        if ttl:
            from datetime import datetime, timezone, timedelta
            expires_at = (datetime.now(timezone.utc) + timedelta(seconds=ttl)).isoformat()
            index_body["expires_at"] = expires_at

        asyncio.create_task(
            _http_request("POST", f"{self._vector_url}/entries", index_body)
        )

        return SemanticResult(value=value, hit=False, similarity=None)

    # ── Private – legacy SCAN path ─────────────────────────────────────────────

    async def _get_or_set_via_scan(
        self,
        normalized_prompt: str,
        query_embed: list[float],
        fn: Callable[[], Awaitable[T]],
        *,
        similarity_threshold: float,
        ttl: Optional[int],
        ns: str,
        high_confidence_threshold: float = 0.97,
        original_prompt: Optional[str] = None,
    ) -> SemanticResult:
        best_sim = -1.0
        best_val_key: Optional[str] = None

        async for raw_key in self._redis.scan_iter(f"{ns}:emb:*", count=100):
            emb_key = raw_key.decode() if isinstance(raw_key, bytes) else raw_key
            entry_raw = await self._redis.get(emb_key)
            if not entry_raw:
                continue
            try:
                entry = json.loads(entry_raw)
                sim = self._cosine_similarity(query_embed, entry["embedding"])
                if sim > best_sim:
                    best_sim = sim
                    best_val_key = self._val_key(emb_key)
            except (json.JSONDecodeError, KeyError):
                continue

        if best_sim >= similarity_threshold and best_val_key is not None:
            val_raw = await self._redis.get(best_val_key)
            if val_raw is not None:
                try:
                    confidence = _confidence_band(best_sim, similarity_threshold, high_confidence_threshold)
                    asyncio.create_task(self._redis.incr(f"{ns}:stats:hits"))
                    return SemanticResult(
                        value=json.loads(val_raw), hit=True,
                        similarity=best_sim, confidence=confidence,
                    )
                except (json.JSONDecodeError, TypeError):
                    pass

        # Cache miss
        asyncio.create_task(self._redis.incr(f"{ns}:stats:misses"))
        value = await fn()
        entry_id = str(uuid.uuid4())
        emb_key = f"{ns}:emb:{entry_id}"
        val_key = f"{ns}:val:{entry_id}"
        # Store both normalized (for similarity matching) and original (for display in entries()).
        emb_payload = json.dumps({
            "embedding": query_embed,
            "prompt": normalized_prompt,
            "original_prompt": original_prompt or normalized_prompt,
        })
        val_payload = json.dumps(value)

        if ttl:
            await self._redis.setex(val_key, ttl, val_payload)
            await self._redis.setex(emb_key, ttl, emb_payload)
        else:
            await self._redis.set(val_key, val_payload)
            await self._redis.set(emb_key, emb_payload)

        return SemanticResult(value=value, hit=False, similarity=None)


# ── PubSubClient ──────────────────────────────────────────────────────────────

class PubSubClient:
    """
    Pub/Sub client for real-time messaging via cachly.dev.

    :param pubsub_url: Full URL ``https://api.cachly.dev/v1/pubsub/{token}``.

    Accessed via :attr:`CachlyClient.pubsub` when ``pubsub_url`` is configured.
    """

    def __init__(self, pubsub_url: str) -> None:
        self._url = pubsub_url.rstrip("/")

    async def publish(self, channel: str, message: str) -> dict:
        """
        Publish a message to a channel.

        :param channel: Target channel name.
        :param message: Message payload string.
        :returns:       ``{"channel": str, "receivers": int, "published_at": str}``
        """
        return await _http_request("POST", f"{self._url}/publish", {
            "channel": channel,
            "message": message,
        })

    async def subscribe(self, *channels: str):
        """
        Subscribe to one or more channels and yield :class:`PubSubMessage` objects via SSE.

        :param channels: One or more channel names.

        Example::

            async for msg in cache.pubsub.subscribe("events", "updates"):
                print(msg.channel, msg.message)
        """
        async for event in _http_sse_stream("POST", f"{self._url}/subscribe", {"channels": list(channels)}):
            yield PubSubMessage(event)

    async def channels(self) -> list[dict]:
        """
        List all active channels and their subscriber counts.

        :returns: List of ``{"name": str, "subscribers": int}`` dicts.
        """
        data = await _http_request("GET", f"{self._url}/channels")
        return data.get("channels", [])

    async def stats(self) -> dict:
        """
        Return Pub/Sub statistics.

        :returns: ``{"active_channels": int, "total_subscribers": int, "pattern_count": int}``
        """
        return await _http_request("GET", f"{self._url}/stats")


# ── WorkflowClient ────────────────────────────────────────────────────────────

class WorkflowClient:
    """
    Agent-workflow checkpoint client for cachly.dev.

    Saves and retrieves workflow state across agent steps so that long-running
    multi-step agent pipelines can resume after failures.

    :param workflow_url: Full URL ``https://api.cachly.dev/v1/workflow/{token}``.

    Accessed via :attr:`CachlyClient.workflow` when ``workflow_url`` is configured.
    """

    def __init__(self, workflow_url: str) -> None:
        self._url = workflow_url.rstrip("/")

    async def save(
        self,
        run_id: str,
        step_index: int,
        step_name: str,
        agent_name: str,
        status: str,
        *,
        state: Optional[str] = None,
        output: Optional[str] = None,
        duration_ms: int = 0,
    ) -> "WorkflowCheckpoint":
        """
        Save a workflow checkpoint.

        :param run_id:      Unique run identifier (e.g. ``"run-42"``).
        :param step_index:  Zero-based step index.
        :param step_name:   Human-readable step name (e.g. ``"fetch_data"``).
        :param agent_name:  Name of the agent that executed this step.
        :param status:      ``"completed"``, ``"failed"``, ``"running"``, etc.
        :param state:       Serialized intermediate state JSON string (optional).
        :param output:      Serialized step output JSON string (optional).
        :param duration_ms: Execution time in milliseconds.
        :returns:           :class:`WorkflowCheckpoint` with server-assigned ``id``.
        """
        body: dict[str, Any] = {
            "run_id": run_id,
            "step_index": step_index,
            "step_name": step_name,
            "agent_name": agent_name,
            "status": status,
            "duration_ms": duration_ms,
        }
        if state is not None:
            body["state"] = state
        if output is not None:
            body["output"] = output
        data = await _http_request("POST", f"{self._url}/checkpoints", body)
        return WorkflowCheckpoint(data)

    async def list_runs(self) -> list["WorkflowRun"]:
        """
        List all workflow runs.

        :returns: List of :class:`WorkflowRun` summaries.
        """
        data = await _http_request("GET", f"{self._url}/runs")
        return [WorkflowRun(r) for r in data.get("runs", [])]

    async def get_run(self, run_id: str) -> list["WorkflowCheckpoint"]:
        """
        Get all checkpoints for a run in chronological order.

        :param run_id: The run identifier.
        :returns:      List of :class:`WorkflowCheckpoint` objects.
        """
        data = await _http_request("GET", f"{self._url}/runs/{run_id}")
        return [WorkflowCheckpoint(c) for c in data.get("checkpoints", [])]

    async def latest(self, run_id: str) -> Optional["WorkflowCheckpoint"]:
        """
        Get the latest checkpoint for a run.

        :param run_id: The run identifier.
        :returns:      :class:`WorkflowCheckpoint` or ``None`` if the run doesn't exist.
        """
        try:
            data = await _http_request("GET", f"{self._url}/runs/{run_id}/latest")
            return WorkflowCheckpoint(data) if data else None
        except Exception:
            return None

    async def delete_run(self, run_id: str) -> bool:
        """
        Delete all checkpoints for a run.

        :param run_id: The run identifier.
        :returns:      ``True`` on success.
        """
        data = await _http_request("DELETE", f"{self._url}/runs/{run_id}")
        return bool(data.get("ok", False))


# ── Edge Cache (Feature #5) ───────────────────────────────────────────────────

class EdgeCacheConfig:
    """Edge cache configuration returned by :meth:`EdgeCacheClient.get_config`."""

    def __init__(self, data: dict) -> None:
        self.id: str = str(data.get("id", ""))
        self.instance_id: str = str(data.get("instance_id", ""))
        self.enabled: bool = bool(data.get("enabled", False))
        self.edge_ttl: int = int(data.get("edge_ttl", 60))
        self.worker_url: str = str(data.get("worker_url", "https://edge.cachly.dev"))
        self.cloudflare_zone_id: str = str(data.get("cloudflare_zone_id", ""))
        self.purge_on_write: bool = data.get("purge_on_write") is not False
        self.cache_search_results: bool = data.get("cache_search_results") is not False
        self.total_hits: int = int(data.get("total_hits", 0))
        self.total_misses: int = int(data.get("total_misses", 0))
        self.hit_rate: float = float(data.get("hit_rate", 0.0))
        self._raw = data

    def __repr__(self) -> str:
        return f"EdgeCacheConfig(enabled={self.enabled}, edge_ttl={self.edge_ttl}, hit_rate={self.hit_rate:.1f}%)"


class EdgeCacheConfigUpdate:
    """Options for updating edge cache configuration."""

    def __init__(
        self,
        *,
        enabled: Optional[bool] = None,
        edge_ttl: Optional[int] = None,
        worker_url: Optional[str] = None,
        cloudflare_zone_id: Optional[str] = None,
        purge_on_write: Optional[bool] = None,
        cache_search_results: Optional[bool] = None,
    ) -> None:
        self.enabled = enabled
        self.edge_ttl = edge_ttl
        self.worker_url = worker_url
        self.cloudflare_zone_id = cloudflare_zone_id
        self.purge_on_write = purge_on_write
        self.cache_search_results = cache_search_results

    def to_dict(self) -> dict:
        body: dict = {}
        if self.enabled is not None:
            body["enabled"] = self.enabled
        if self.edge_ttl is not None:
            body["edge_ttl"] = self.edge_ttl
        if self.worker_url is not None:
            body["worker_url"] = self.worker_url
        if self.cloudflare_zone_id is not None:
            body["cloudflare_zone_id"] = self.cloudflare_zone_id
        if self.purge_on_write is not None:
            body["purge_on_write"] = self.purge_on_write
        if self.cache_search_results is not None:
            body["cache_search_results"] = self.cache_search_results
        return body


class EdgePurgeOptions:
    """Options for purging the edge cache."""

    def __init__(
        self,
        *,
        namespaces: Optional[list[str]] = None,
        urls: Optional[list[str]] = None,
    ) -> None:
        #: Namespace patterns to purge (e.g. ['cachly:sem', 'cachly:sem:qa']).
        self.namespaces = namespaces
        #: Exact Worker URLs to purge from Cloudflare CDN.
        self.urls = urls

    def to_dict(self) -> dict:
        body: dict = {}
        if self.namespaces:
            body["namespaces"] = self.namespaces
        if self.urls:
            body["urls"] = self.urls
        return body


class EdgeCacheStats:
    """Edge cache hit/miss statistics returned by :meth:`EdgeCacheClient.stats`."""

    def __init__(self, data: dict) -> None:
        self.enabled: bool = bool(data.get("enabled", False))
        self.worker_url: str = str(data.get("worker_url", "https://edge.cachly.dev"))
        self.edge_ttl: int = int(data.get("edge_ttl", 60))
        self.total_hits: int = int(data.get("total_hits", 0))
        self.total_misses: int = int(data.get("total_misses", 0))
        self.hit_rate: float = float(data.get("hit_rate", 0.0))

    def __repr__(self) -> str:
        return f"EdgeCacheStats(enabled={self.enabled}, hits={self.total_hits}, misses={self.total_misses}, hit_rate={self.hit_rate:.1f}%)"


class EdgeCacheClient:
    """
    Edge Cache Management client for cachly.dev (Feature #5).

    Manage the Cloudflare Edge Cache for a cachly instance.
    Routes semantic-search reads through Cloudflare PoPs for sub-1ms latency.

    :param edge_api_url: Full URL ``https://api.cachly.dev/v1/edge/{token}``.

    Accessed via :attr:`CachlyClient.edge` when ``edge_api_url`` is configured.

    Example::

        cache = CachlyClient(
            url=CACHLY_URL,
            vector_url=CACHLY_VECTOR_URL,
            edge_url=CACHLY_EDGE_URL,       # https://edge.cachly.dev/v1/sem/{token}
            edge_api_url=CACHLY_EDGE_API_URL,  # https://api.cachly.dev/v1/edge/{token}
        )

        # Enable edge caching with 120s TTL
        await cache.edge.set_config(EdgeCacheConfigUpdate(enabled=True, edge_ttl=120))

        # Purge edge cache for a namespace after bulk write
        await cache.edge.purge(EdgePurgeOptions(namespaces=['cachly:sem:qa']))

        # Check edge cache hit/miss stats
        stats = await cache.edge.stats()
        print(f"Edge hit rate: {stats.hit_rate:.1f}%")
    """

    def __init__(self, edge_api_url: str) -> None:
        self._url = edge_api_url.rstrip("/")

    async def get_config(self) -> EdgeCacheConfig:
        """
        Get the current edge cache configuration.

        Returns defaults with ``enabled=False`` when not yet configured.

        :returns: :class:`EdgeCacheConfig`.
        """
        data = await _http_request("GET", f"{self._url}/config")
        return EdgeCacheConfig(data)

    async def set_config(self, update: EdgeCacheConfigUpdate) -> EdgeCacheConfig:
        """
        Update the edge cache configuration.

        Pass ``EdgeCacheConfigUpdate(enabled=True)`` to enable edge caching.

        :param update: :class:`EdgeCacheConfigUpdate` with fields to change.
        :returns:      Updated :class:`EdgeCacheConfig`.
        """
        data = await _http_request("PUT", f"{self._url}/config", update.to_dict())
        return EdgeCacheConfig(data)

    async def delete_config(self) -> dict:
        """
        Disable and remove the edge cache configuration.

        :returns: ``{"message": str}``
        """
        return await _http_request("DELETE", f"{self._url}/config")

    async def purge(self, options: Optional[EdgePurgeOptions] = None) -> dict:
        """
        Purge cached entries from the Cloudflare CDN.

        - No options → purges **all** cached entries for this instance.
        - ``namespaces`` → purges search results for the given namespaces.
        - ``urls`` → purges specific cache key URLs.

        :param options: :class:`EdgePurgeOptions` or ``None`` for full purge.
        :returns:       ``{"purged": int, "urls": list[str]}``

        Example::

            # Purge everything
            await cache.edge.purge()

            # Purge only the QA namespace
            await cache.edge.purge(EdgePurgeOptions(namespaces=['cachly:sem:qa']))
        """
        body = options.to_dict() if options else {}
        return await _http_request("POST", f"{self._url}/purge", body)

    async def stats(self) -> EdgeCacheStats:
        """
        Return edge cache hit/miss statistics for this instance.

        :returns: :class:`EdgeCacheStats`.
        """
        data = await _http_request("GET", f"{self._url}/stats")
        return EdgeCacheStats(data)


# ── Batch API ─────────────────────────────────────────────────────────────────

class BatchOp:
    """A single operation to be included in a :meth:`CachlyClient.batch` call."""

    __slots__ = ("op", "key", "value", "ttl")

    def __init__(self, op: str, key: str, value: Optional[str] = None, ttl: Optional[int] = None) -> None:
        self.op = op
        self.key = key
        self.value = value
        self.ttl = ttl

    def to_dict(self) -> dict:
        d: dict = {"op": self.op, "key": self.key}
        if self.value is not None:
            d["value"] = self.value
        if self.ttl is not None:
            d["ttl"] = self.ttl
        return d


class BatchResult:
    """
    Result of a :meth:`CachlyClient.batch` call.

    Values are accessed by the same name used in the ops list (index-based).
    Prefer using :meth:`CachlyClient.batch` with a builder callback for a
    friendlier ergonomic – see the method docstring for examples.
    """

    def __init__(self, values: list) -> None:
        self._values = values

    def __getitem__(self, index: int) -> Any:
        return self._values[index]

    def __len__(self) -> int:
        return len(self._values)

    def __iter__(self):
        return iter(self._values)

    def __repr__(self) -> str:
        return f"BatchResult({self._values!r})"


class LockHandle:
    """
    Handle returned by :meth:`CachlyClient.lock`.

    Call :meth:`release` in a ``finally`` block to free the lock early.
    The lock auto-expires after the configured *ttl_ms* even if
    :meth:`release` is never called.
    """

    _RELEASE_SCRIPT = """
        if redis.call("get", KEYS[1]) == ARGV[1] then
            return redis.call("del", KEYS[1])
        else
            return 0
        end
    """

    def __init__(self, redis: "aioredis.Redis", lock_key: str, token: str) -> None:
        self._redis = redis
        self._lock_key = lock_key
        self._token = token

    async def release(self) -> None:
        """Release the lock atomically. No-op if the lock has already expired."""
        await self._redis.eval(self._RELEASE_SCRIPT, 1, self._lock_key, self._token)

    async def __aenter__(self) -> "LockHandle":
        return self

    async def __aexit__(self, *_: Any) -> None:
        await self.release()


class CachlyClient:
    """
    Async client for cachly.dev managed Valkey/Redis instances.

    :param url:        Redis connection URL ``redis://:password@host:port``.
    :param embed_fn:   Embedding function to enable semantic caching.
    :param vector_url: pgvector semantic index URL from the Cachly dashboard
                       (``CACHLY_VECTOR_URL``).  When set, semantic search uses
                       pgvector HNSW instead of a linear Valkey SCAN.
                       Required for > 1 000 cached entries.
    :param edge_url:   Edge Cache Worker URL (``CACHLY_EDGE_URL`` from dashboard).
                       When set with ``edge_api_url``, semantic-search reads are
                       routed through Cloudflare Edge for sub-1ms latency.
    :param edge_api_url: Edge Cache Management API URL (``CACHLY_EDGE_API_URL``).
                         When set, :attr:`edge` property is available.
    :param config:     Optional :class:`CachlyConfig` for advanced settings.
    """

    def __init__(
        self,
        url: Optional[str] = None,
        *,
        config: Optional[CachlyConfig] = None,
        embed_fn: Optional[EmbedFn] = None,
        vector_url: Optional[str] = None,
        batch_url: Optional[str] = None,
        pubsub_url: Optional[str] = None,
        workflow_url: Optional[str] = None,
        llm_proxy_url: Optional[str] = None,
        edge_url: Optional[str] = None,
        edge_api_url: Optional[str] = None,
        pool: Optional[PoolConfig] = None,
        retry: Optional[RetryConfig] = None,
        otel_tracer: Any = None,
    ) -> None:
        if config is None and url is None:
            raise ValueError("Provide either url= or config=")
        cfg = config or CachlyConfig(
            url=url,  # type: ignore[arg-type]
            embed_fn=embed_fn,
            vector_url=vector_url,
            batch_url=batch_url,
            pubsub_url=pubsub_url,
            workflow_url=workflow_url,
            llm_proxy_url=llm_proxy_url,
            edge_url=edge_url,
            edge_api_url=edge_api_url,
            pool=pool,
            retry=retry,
            otel_tracer=otel_tracer,
        )
        self._pool_cfg = cfg.pool or PoolConfig()
        self._retry_cfg = cfg.retry or RetryConfig()
        self._tracer = cfg.otel_tracer or _NoopTracer()
        self._redis: aioredis.Redis = aioredis.from_url(
            cfg.url,
            socket_connect_timeout=cfg.connect_timeout,
            decode_responses=False,
            retry_on_timeout=True,
            health_check_interval=int(self._pool_cfg.keep_alive_s) if self._pool_cfg.keep_alive_s > 0 else 0,
        )
        self._semantic: Optional[SemanticCache] = None
        if cfg.embed_fn:
            self._semantic = SemanticCache(self._redis, cfg.embed_fn, cfg.vector_url)
            # Enable edge caching for semantic reads when edge_url is configured
            if cfg.edge_url and self._semantic:
                self._semantic._set_edge_url(cfg.edge_url)
        self._batch_url: Optional[str] = cfg.batch_url
        self._pubsub: Optional[PubSubClient] = PubSubClient(cfg.pubsub_url) if cfg.pubsub_url else None
        self._workflow: Optional[WorkflowClient] = WorkflowClient(cfg.workflow_url) if cfg.workflow_url else None
        self._llm_proxy_url: Optional[str] = cfg.llm_proxy_url
        self._edge: Optional[EdgeCacheClient] = EdgeCacheClient(cfg.edge_api_url) if cfg.edge_api_url else None

        # §4 – keep-alive PING loop (async background task)
        self._keep_alive_task: Optional[asyncio.Task[None]] = None
        self._idle_handle: Optional[asyncio.TimerHandle] = None
        self._closed = False

    # ── §2+§3 Internal exec helper ─────────────────────────────────────────

    async def _exec(self, span_name: str, attrs: dict, fn: Callable[[], Awaitable[T]]) -> T:
        """Execute *fn* with §2 retry + §3 OTEL span."""
        span = self._tracer.start_span(span_name)
        for k, v in attrs.items():
            span.set_attribute(k, v)
        try:
            result = await _with_retry(fn, self._retry_cfg)
            span.set_status(type("S", (), {"status_code": 1})())  # OK
            return result
        except Exception as exc:
            span.set_attribute("error.type", type(exc).__name__)
            span.set_attribute("error.message", str(exc))
            span.set_status(type("S", (), {"status_code": 2})())  # ERROR
            raise
        finally:
            span.end()

    # ── Key/Value ──────────────────────────────────────────────────────────

    async def get(self, key: str) -> Optional[Any]:
        """Get a value by key. Returns ``None`` if not found or expired."""
        async def _fn() -> Optional[Any]:
            raw = await self._redis.get(key)
            if raw is None:
                return None
            try:
                return json.loads(raw)
            except (json.JSONDecodeError, TypeError):
                return raw.decode() if isinstance(raw, bytes) else raw
        return await self._exec("cache.get", {"cache.key": key}, _fn)

    async def set(self, key: str, value: Any, *, ttl: Optional[int] = None) -> None:
        """Set a value. Pass *ttl* in seconds to auto-expire."""
        async def _fn() -> None:
            payload = json.dumps(value) if not isinstance(value, (str, bytes)) else value
            if ttl:
                await self._redis.setex(key, ttl, payload)
            else:
                await self._redis.set(key, payload)
        attrs: dict = {"cache.key": key}
        if ttl:
            attrs["cache.ttl"] = ttl
        await self._exec("cache.set", attrs, _fn)

    async def delete(self, *keys: str) -> int:
        """Delete one or more keys. Returns count of deleted keys."""
        return await self._exec("cache.del", {"cache.key": ",".join(keys)}, lambda: self._redis.delete(*keys))

    async def exists(self, *keys: str) -> bool:
        """Return ``True`` if all given keys exist."""
        async def _fn() -> bool:
            return await self._redis.exists(*keys) == len(keys)
        return await self._exec("cache.exists", {"cache.key": ",".join(keys)}, _fn)

    async def expire(self, key: str, ttl: int) -> bool:
        """Set a TTL in seconds on an existing key. Returns ``True`` if the key was updated."""
        async def _fn() -> bool:
            return bool(await self._redis.expire(key, ttl))
        return await self._exec("cache.expire", {"cache.key": key, "cache.ttl": ttl}, _fn)

    async def ttl(self, key: str) -> int:
        """Return remaining TTL in seconds, -1 if no TTL, -2 if key missing."""
        return await self._exec("cache.ttl", {"cache.key": key}, lambda: self._redis.ttl(key))

    async def incr(self, key: str, amount: int = 1) -> int:
        """Atomically increment an integer counter. Returns the new value."""
        async def _fn() -> int:
            if amount == 1:
                return await self._redis.incr(key)
            return await self._redis.incrby(key, amount)
        return await self._exec("cache.incr", {"cache.key": key}, _fn)

    async def get_or_set(
        self,
        key: str,
        fn: Callable[[], Awaitable[T]],
        *,
        ttl: Optional[int] = None,
    ) -> T:
        """
        Return cached value if present, otherwise call *fn*, store, and return result.

        :param key: Cache key.
        :param fn:  Async factory called on cache miss.
        :param ttl: Optional TTL in seconds.
        """
        cached = await self.get(key)
        if cached is not None:
            return cached  # type: ignore[return-value]
        value = await fn()
        await self.set(key, value, ttl=ttl)
        return value

    # ── Bulk operations ──────────────────────────────────────────────────────

    async def mset(self, items: list[dict]) -> None:
        """
        Set multiple key-value pairs in a single pipeline round-trip.
        Supports per-key TTL – unlike native MSET which has no expiry option.

        Each item is a dict with keys: ``key`` (str), ``value`` (Any), ``ttl`` (int, optional).

        :example:
        ::

            await cache.mset([
                {"key": "user:1", "value": {"name": "Alice"}, "ttl": 300},
                {"key": "user:2", "value": {"name": "Bob"}},
            ])
        """
        if not items:
            return
        pipe = self._redis.pipeline()
        for item in items:
            serialized = (
                item["value"]
                if isinstance(item["value"], (str, bytes))
                else json.dumps(item["value"])
            )
            ttl = item.get("ttl")
            if ttl:
                pipe.setex(item["key"], ttl, serialized)
            else:
                pipe.set(item["key"], serialized)
        await pipe.execute()

    async def mget(self, keys: list[str]) -> list[Any]:
        """
        Retrieve multiple keys in one round-trip (native MGET).
        Returns a list in the same order as *keys*; missing keys return ``None``.

        :example:
        ::

            alice, bob = await cache.mget(["user:1", "user:2"])
        """
        if not keys:
            return []
        raws = await self._redis.mget(*keys)
        result = []
        for raw in raws:
            if raw is None:
                result.append(None)
                continue
            decoded = raw.decode() if isinstance(raw, bytes) else raw
            try:
                result.append(json.loads(decoded))
            except (json.JSONDecodeError, TypeError):
                result.append(decoded)
        return result

    # ── Distributed lock ──────────────────────────────────────────────────────

    async def lock(
        self,
        key: str,
        *,
        ttl_ms: int,
        retries: int = 3,
        retry_delay_ms: int = 50,
    ) -> Optional["LockHandle"]:
        """
        Acquire a distributed lock using Redis SET NX PX (Redlock-lite pattern).

        Returns a :class:`LockHandle` with a :meth:`~LockHandle.release` coroutine on
        success, or ``None`` when all retry attempts are exhausted.

        The lock auto-expires after *ttl_ms* to prevent deadlocks on process crash.

        :param key:            Lock resource identifier.
        :param ttl_ms:         Safety TTL in milliseconds.
        :param retries:        Max acquire attempts before returning ``None``. Default: 3.
        :param retry_delay_ms: Milliseconds between retries. Default: 50.

        :example:
        ::

            lock = await cache.lock("job:invoice:42", ttl_ms=5000, retries=5)
            if lock is None:
                raise RuntimeError("Busy")
            try:
                await process_invoice()
            finally:
                await lock.release()
        """
        import uuid as _uuid
        lock_key = f"cachly:lock:{key}"
        token = str(_uuid.uuid4())

        for attempt in range(retries + 1):
            result = await self._redis.set(lock_key, token, px=ttl_ms, nx=True)
            if result:
                return LockHandle(self._redis, lock_key, token)
            if attempt < retries:
                await asyncio.sleep(retry_delay_ms / 1000)
        return None

    # ── Batch API ─────────────────────────────────────────────────────────────

    async def batch(self, ops: list["BatchOp"]) -> "BatchResult":
        """
        Execute multiple cache operations in a **single round-trip**.

        When ``batch_url`` is configured (set ``CACHLY_BATCH_URL`` from the
        dashboard), all ops are sent in one ``POST {batch_url}/batch`` HTTP
        request.  Otherwise they fall back to a Redis pipeline.

        Supported ops: ``"get"`` → ``str | None``, ``"set"`` → ``bool``,
        ``"del"`` → ``bool``, ``"exists"`` → ``bool``, ``"ttl"`` → ``int``
        (seconds; ``-1`` = no expiry, ``-2`` = not found).

        :param ops: List of :class:`BatchOp` instances.
        :returns:   :class:`BatchResult` – index-access by position.

        Example::

            ops = [
                BatchOp("get", "user:1"),
                BatchOp("get", "config:app"),
                BatchOp("set", "visits", str(time.time()), ttl=86400),
            ]
            result = await cache.batch(ops)
            user   = result[0]   # str | None
            config = result[1]   # str | None
            ok     = result[2]   # bool
        """
        if not ops:
            return BatchResult([])

        if self._batch_url:
            return await self._batch_via_http(ops)
        return await self._batch_via_pipeline(ops)

    async def _batch_via_http(self, ops: list["BatchOp"]) -> "BatchResult":
        data = await _http_request(
            "POST", f"{self._batch_url}/batch", {"ops": [op.to_dict() for op in ops]}
        )
        results_raw = data.get("results", [])
        values: list = []
        for i, r in enumerate(results_raw):
            op = ops[i] if i < len(ops) else None
            if op is None:
                values.append(None)
                continue
            if op.op == "get":
                values.append(r.get("value"))
            elif op.op == "exists":
                values.append(bool(r.get("exists", False)))
            elif op.op == "ttl":
                values.append(int(r.get("ttl_seconds", -2)))
            elif op.op == "del":
                values.append((r.get("deleted") or 0) > 0)
            else:  # set
                values.append(bool(r.get("ok", False)))
        return BatchResult(values)

    async def _batch_via_pipeline(self, ops: list["BatchOp"]) -> "BatchResult":
        pipe = self._redis.pipeline()
        for op in ops:
            if op.op == "get":
                pipe.get(op.key)
            elif op.op == "set":
                if op.ttl:
                    pipe.setex(op.key, op.ttl, op.value or "")
                else:
                    pipe.set(op.key, op.value or "")
            elif op.op == "del":
                pipe.delete(op.key)
            elif op.op == "exists":
                pipe.exists(op.key)
            elif op.op == "ttl":
                pipe.ttl(op.key)
        raw_results = await pipe.execute()
        values: list = []
        for i, val in enumerate(raw_results):
            op = ops[i]
            if op.op == "get":
                if val is None:
                    values.append(None)
                else:
                    decoded = val.decode() if isinstance(val, bytes) else val
                    try:
                        values.append(json.loads(decoded))
                    except (json.JSONDecodeError, TypeError):
                        values.append(decoded)
            elif op.op == "exists":
                values.append(int(val or 0) > 0)
            elif op.op == "del":
                values.append(int(val or 0) > 0)
            elif op.op == "set":
                values.append(val == b"OK" or val == "OK")
            elif op.op == "ttl":
                values.append(int(val or -2))
            else:
                values.append(val)
        return BatchResult(values)

    # ── Streaming cache ───────────────────────────────────────────────────────

    async def stream_set(
        self,
        key: str,
        chunks: "AsyncIterable[str]",
        *,
        ttl: Optional[int] = None,
        replay_delay_ms: int = 0,
    ) -> None:
        """
        Cache a streaming response (e.g. an LLM token stream).

        Consumes the ``AsyncIterable[str]`` chunk-by-chunk via RPUSH, then
        optionally sets an expiry on the list key.

        :param key:             Cache key.
        :param chunks:          Async-iterable of string chunks.
        :param ttl:             Expiry in seconds for the stored list.
        :param replay_delay_ms: Unused here (stored metadata); pass to
                                :meth:`stream_get` for paced replay.

        :example:
        ::

            await cache.stream_set("chat:42", token_chunks(stream), ttl=3600)
        """
        from typing import AsyncIterable as _AI
        list_key = f"cachly:stream:{key}"
        await self._redis.delete(list_key)
        async for chunk in chunks:  # type: ignore[union-attr]
            await self._redis.rpush(list_key, chunk)
        if ttl:
            await self._redis.expire(list_key, ttl)

    async def stream_get(
        self,
        key: str,
        replay_delay_ms: int = 0,
    ) -> "Optional[AsyncGenerator[str, None]]":
        """
        Retrieve a cached stream as an ``AsyncGenerator[str, None]``.

        Returns ``None`` on cache miss (key absent or empty list).

        :param key:             Cache key.
        :param replay_delay_ms: Artificial delay between chunks for SSE pacing.

        :example:
        ::

            cached = await cache.stream_get("chat:42")
            if cached:
                async for chunk in cached:
                    await response.write(chunk)
        """
        from typing import AsyncGenerator as _AG
        list_key = f"cachly:stream:{key}"
        length = await self._redis.llen(list_key)
        if not length:
            return None

        async def _replay() -> "AsyncGenerator[str, None]":
            for idx in range(length):
                raw = await self._redis.lindex(list_key, idx)
                if raw is None:
                    return
                yield raw.decode() if isinstance(raw, bytes) else raw
                if replay_delay_ms > 0:
                    await asyncio.sleep(replay_delay_ms / 1000)

        return _replay()

    # ── Semantic cache ──────────────────────────────────────────────────────

    @property
    def semantic(self) -> SemanticCache:
        """
        Access the semantic cache (Speed/Business tiers only).

        Requires *embed_fn* to be set at construction time.

        :raises RuntimeError: if no embedding function was provided.
        """
        if self._semantic is None:
            raise RuntimeError(
                "Semantic cache requires an embed_fn. "
                "Pass embed_fn= when constructing CachlyClient."
            )
        return self._semantic

    # ── Pub/Sub ─────────────────────────────────────────────────────────────

    @property
    def pubsub(self) -> "PubSubClient":
        """
        Access the Pub/Sub client.

        Requires ``pubsub_url`` to be set at construction time.

        :raises RuntimeError: if ``pubsub_url`` was not provided.
        """
        if self._pubsub is None:
            raise RuntimeError(
                "PubSub requires pubsub_url. "
                "Pass pubsub_url= when constructing CachlyClient."
            )
        return self._pubsub

    # ── Workflow ─────────────────────────────────────────────────────────────

    @property
    def workflow(self) -> "WorkflowClient":
        """
        Access the Workflow checkpoint client.

        Requires ``workflow_url`` to be set at construction time.

        :raises RuntimeError: if ``workflow_url`` was not provided.
        """
        if self._workflow is None:
            raise RuntimeError(
                "Workflow requires workflow_url. "
                "Pass workflow_url= when constructing CachlyClient."
            )
        return self._workflow

    # ── Edge Cache ────────────────────────────────────────────────────────────

    @property
    def edge(self) -> "EdgeCacheClient":
        """
        Access the Edge Cache management client (Feature #5).

        Requires ``edge_api_url`` to be set at construction time.

        Use to enable/disable edge caching, purge CDN entries, and view hit/miss stats.

        :raises RuntimeError: if ``edge_api_url`` was not provided.

        Example::

            # Enable edge caching with 120s TTL
            await cache.edge.set_config(EdgeCacheConfigUpdate(enabled=True, edge_ttl=120))

            # Purge edge cache for a namespace after bulk write
            await cache.edge.purge(EdgePurgeOptions(namespaces=['cachly:sem:qa']))

            # Check edge cache hit/miss stats
            stats = await cache.edge.stats()
            print(f"Edge hit rate: {stats.hit_rate:.1f}%")
        """
        if self._edge is None:
            raise RuntimeError(
                "Edge Cache requires edge_api_url. "
                "Pass edge_api_url= when constructing CachlyClient."
            )
        return self._edge

    # ── Tag management (L, M, N, O) ─────────────────────────────────────────

    async def set_tags(self, key: str, tags: list[str]) -> "TagsResult":
        """
        Associate a cache key with one or more tags (max 50 tags).

        Requires ``batch_url``.

        :param key:  Cache key.
        :param tags: List of tag strings.
        :returns:    :class:`TagsResult`.
        """
        if not self._batch_url:
            raise RuntimeError("set_tags requires batch_url (CACHLY_BATCH_URL from dashboard)")
        data = await _http_request("POST", f"{self._batch_url}/tags", {"key": key, "tags": tags})
        return TagsResult(data)

    async def invalidate_tag(self, tag: str) -> "InvalidateTagResult":
        """
        Delete all cache keys associated with a tag (Valkey + DB).

        Requires ``batch_url``.

        :param tag:  Tag to invalidate.
        :returns:    :class:`InvalidateTagResult` with ``keys_deleted`` count.
        """
        if not self._batch_url:
            raise RuntimeError("invalidate_tag requires batch_url")
        data = await _http_request("POST", f"{self._batch_url}/invalidate", {"tag": tag})
        return InvalidateTagResult(data)

    async def get_tags(self, key: str) -> list[str]:
        """
        Retrieve all tags for a cache key.

        Requires ``batch_url``.

        :param key:  Cache key.
        :returns:    List of tag strings.
        """
        if not self._batch_url:
            raise RuntimeError("get_tags requires batch_url")
        encoded = urllib.parse.quote(key, safe="")
        data = await _http_request("GET", f"{self._batch_url}/tags/{encoded}")
        return data.get("tags", [])

    async def delete_tags(self, key: str) -> bool:
        """
        Remove all tag associations for a cache key.

        Requires ``batch_url``.

        :param key:  Cache key.
        :returns:    ``True`` on success.
        """
        if not self._batch_url:
            raise RuntimeError("delete_tags requires batch_url")
        encoded = urllib.parse.quote(key, safe="")
        data = await _http_request("DELETE", f"{self._batch_url}/tags/{encoded}")
        return bool(data.get("ok", False))

    # ── Stale-While-Revalidate (P, Q, R) ────────────────────────────────────

    async def swr_register(
        self,
        key: str,
        ttl_seconds: int,
        stale_window_seconds: int,
        *,
        fetcher_hint: Optional[str] = None,
    ) -> bool:
        """
        Register a key for Stale-While-Revalidate.

        The key will appear in :meth:`swr_check` results once it enters its
        stale window, allowing background refresh without cache misses.

        Requires ``batch_url``.

        :param key:                   Cache key.
        :param ttl_seconds:           Total TTL in seconds.
        :param stale_window_seconds:  How many seconds before expiry the key is considered stale.
        :param fetcher_hint:          Hint string passed back in :meth:`swr_check` to identify the fetcher.
        :returns:                     ``True`` on success.
        """
        if not self._batch_url:
            raise RuntimeError("swr_register requires batch_url")
        body: dict[str, Any] = {
            "key": key,
            "ttl_seconds": ttl_seconds,
            "stale_window_seconds": stale_window_seconds,
        }
        if fetcher_hint:
            body["fetcher_hint"] = fetcher_hint
        data = await _http_request("POST", f"{self._batch_url}/swr/register", body)
        return bool(data.get("ok", False))

    async def swr_check(self) -> "SwrCheckResult":
        """
        Return all keys that are currently in their stale window.

        Requires ``batch_url``.

        :returns: :class:`SwrCheckResult` with ``stale_keys`` list.
        """
        if not self._batch_url:
            raise RuntimeError("swr_check requires batch_url")
        data = await _http_request("POST", f"{self._batch_url}/swr/check", {})
        return SwrCheckResult(data)

    async def swr_remove(self, key: str) -> bool:
        """
        Remove a key from the SWR registry.

        Requires ``batch_url``.

        :param key:  Cache key.
        :returns:    ``True`` on success.
        """
        if not self._batch_url:
            raise RuntimeError("swr_remove requires batch_url")
        encoded = urllib.parse.quote(key, safe="")
        data = await _http_request("DELETE", f"{self._batch_url}/swr/{encoded}")
        return bool(data.get("ok", False))

    # ── Bulk warmup (S) ──────────────────────────────────────────────────────

    async def bulk_warmup(self, entries: list[dict]) -> "BulkWarmupResult":
        """
        KV Bulk-Warmup via server-side pipeline.

        Each entry dict must contain:
          * ``key`` (str)
          * ``value`` (str)
          * ``ttl`` (int, optional) – TTL in seconds

        Requires ``batch_url``.

        :param entries: List of entry dicts.
        :returns:       :class:`BulkWarmupResult`.

        Example::

            await cache.bulk_warmup([
                {"key": "user:1", "value": '{"name":"Alice"}', "ttl": 3600},
                {"key": "config:app", "value": '{"theme":"dark"}'},
            ])
        """
        if not self._batch_url:
            raise RuntimeError("bulk_warmup requires batch_url")
        data = await _http_request("POST", f"{self._batch_url}/warm", {"entries": entries})
        return BulkWarmupResult(data)

    # ── LLM Proxy Stats (W) ──────────────────────────────────────────────────

    async def llm_proxy_stats(self) -> "LlmProxyStatsResult":
        """
        Return statistics of the transparent LLM cache proxy.

        Requires ``llm_proxy_url``.

        :returns: :class:`LlmProxyStatsResult` with hit/miss counts and cost savings.
        """
        if not self._llm_proxy_url:
            raise RuntimeError("llm_proxy_stats requires llm_proxy_url")
        data = await _http_request("GET", f"{self._llm_proxy_url}/stats")
        return LlmProxyStatsResult(data)

    # ── Lifecycle ───────────────────────────────────────────────────────────

    async def ping(self) -> bool:
        """Return ``True`` if the cache server is reachable."""
        try:
            return (await self._redis.ping()) is True
        except Exception:
            return False

    async def close(self) -> None:
        """Close the underlying Redis connection pool and cancel keep-alive."""
        self._closed = True
        if self._keep_alive_task and not self._keep_alive_task.done():
            self._keep_alive_task.cancel()
            self._keep_alive_task = None
        if self._idle_handle:
            self._idle_handle.cancel()
            self._idle_handle = None
        await self._redis.aclose()

    async def __aenter__(self) -> "CachlyClient":
        return self

    async def __aexit__(self, *_: Any) -> None:
        await self.close()

