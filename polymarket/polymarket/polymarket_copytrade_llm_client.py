"""
Shared LLM client for all copy-trade agents.

Priority:
  1. Chutes TEE  (CHUTES_API_KEY set + non-empty, balance > 0)
  2. Ollama local (fallback)

Each agent selects a model via role:
  role="fast"      → trade-time, latency-critical        (Qwen3-32B-TEE / qwen3:8b)
  role="batch"     → profiler, leaderboard-judge, scout  (Qwen3-235B-A22B-Instruct-2507-TEE / qwen3:8b)
  role="reasoning" → calibrator, reflection, regime      (DeepSeek-R1-0528-TEE / qwen3:8b)
  role="tiny"      → anomaly, reject-miner               (Qwen3.6-27B-TEE / qwen3:1.7b)

Usage:
    from polymarket_copytrade_llm_client import call_llm

    out = call_llm(
        role="fast",
        prompt="...",       # for Ollama /api/generate
        messages=None,      # optional: override with OpenAI-style messages list
        timeout=30,
        json_mode=True,
    )
    # Returns dict (parsed JSON) or None on failure
"""
from __future__ import annotations
import json, os, re, urllib.error, urllib.request, logging, time
from typing import Optional

import requests

log = logging.getLogger("llm_client")

# ── Chutes model map (role → model id) ──────────────────────────────────────
CHUTES_MODELS = {
    "fast":      "Qwen/Qwen3-32B-TEE",
    "batch":     "Qwen/Qwen3-235B-A22B-Instruct-2507-TEE",
    "reasoning": "deepseek-ai/DeepSeek-R1-0528-TEE",
    "tiny":      "Qwen/Qwen3.6-27B-TEE",
}

# ── Ollama model map (role → model id) ──────────────────────────────────────
OLLAMA_MODELS = {
    "fast":      os.environ.get("FAST_MODEL",      "qwen3:8b"),
    "batch":     os.environ.get("BATCH_MODEL",     "qwen3:8b"),
    "reasoning": os.environ.get("REASONING_MODEL", "qwen3:8b"),
    "tiny":      os.environ.get("TINY_MODEL",      "qwen3:1.7b"),
}

CHUTES_BASE  = os.environ.get("CHUTES_BASE_URL", "https://llm.chutes.ai/v1").rstrip("/")
CHUTES_KEY   = os.environ.get("CHUTES_API_KEY",  "").strip()
OLLAMA_HOST  = os.environ.get("OLLAMA_HOST",     "http://localhost:11434").rstrip("/")

# Anthropic Claude backend (highest priority when key set)
ANTHROPIC_KEY  = os.environ.get("ANTHROPIC_API_KEY", "").strip()
ANTHROPIC_BASE = os.environ.get("ANTHROPIC_BASE_URL", "https://api.anthropic.com/v1").rstrip("/")
ANTHROPIC_MODELS = {
    "fast":      os.environ.get("CLAUDE_FAST_MODEL",      "claude-haiku-4-5"),
    "batch":     os.environ.get("CLAUDE_BATCH_MODEL",     "claude-sonnet-4-5"),
    "reasoning": os.environ.get("CLAUDE_REASONING_MODEL", "claude-sonnet-4-5"),
    "tiny":      os.environ.get("CLAUDE_TINY_MODEL",      "claude-haiku-4-5"),
}

# Override: set USE_CHUTES=0 to force Ollama even if key is present
_FORCE_OLLAMA = os.environ.get("USE_CHUTES", "1") == "0"
_FORCE_CLAUDE = os.environ.get("USE_CLAUDE", "1") == "0"  # disable Claude backend


def _claude_call(role: str, prompt: str, timeout: int, json_mode: bool) -> Optional[dict]:
    """Anthropic Claude backend. Returns parsed dict (when json_mode) or {'text': ...}."""
    if not ANTHROPIC_KEY or _FORCE_CLAUDE:
        return None
    model = ANTHROPIC_MODELS.get(role, ANTHROPIC_MODELS["batch"])
    body = {
        "model": model,
        "max_tokens": 1024,
        "messages": [{"role": "user", "content": prompt}],
    }
    if json_mode:
        body["messages"][0]["content"] = prompt + "\n\nReturn ONLY valid JSON. No explanation."
    try:
        r = requests.post(
            f"{ANTHROPIC_BASE}/messages",
            timeout=timeout,
            headers={
                "x-api-key": ANTHROPIC_KEY,
                "anthropic-version": "2023-06-01",
                "Content-Type": "application/json",
            },
            json=body,
        )
        if not r.ok:
            return None
        data = r.json()
        text = ""
        for blk in data.get("content", []):
            if blk.get("type") == "text":
                text += blk.get("text", "")
        if json_mode:
            return _parse_json(text)
        return {"text": text}
    except Exception:
        return None


def _strip_think(text: str) -> str:
    """Remove <think>…</think> blocks emitted by R1 / GLM-5.1."""
    return re.sub(r"<think>.*?</think>", "", text, flags=re.DOTALL).strip()


def _parse_json(text: str) -> Optional[dict]:
    t = _strip_think(text)
    m = re.search(r"\{.*\}", t, re.DOTALL)
    if not m:
        return None
    try:
        return json.loads(m.group(0))
    except Exception:
        return None


# ── Chutes backend ───────────────────────────────────────────────────────────

def _call_chutes(role: str, messages: list[dict], timeout: int, json_mode: bool) -> Optional[dict]:
    model = CHUTES_MODELS.get(role, CHUTES_MODELS["batch"])
    body = json.dumps({
        "model": model,
        "messages": messages,
        "stream": False,
        "temperature": 0.2,
        "max_tokens": 2000,
        **({"response_format": {"type": "json_object"}} if json_mode else {}),
    }).encode()
    req = urllib.request.Request(
        f"{CHUTES_BASE}/chat/completions",
        data=body,
        headers={
            "Authorization": f"Bearer {CHUTES_KEY}",
            "Content-Type": "application/json",
        },
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            data = json.loads(r.read())
        content = data["choices"][0]["message"]["content"]
        log.debug(f"chutes/{model} ok in_tok={data.get('usage',{}).get('prompt_tokens')} out_tok={data.get('usage',{}).get('completion_tokens')}")
        return _parse_json(content)
    except urllib.error.HTTPError as e:
        body_err = e.read().decode()[:200]
        log.warning(f"chutes/{model} HTTP {e.code}: {body_err}")
        return None
    except Exception as e:
        log.warning(f"chutes/{model} error: {e}")
        return None


# ── Ollama backend ────────────────────────────────────────────────────────────

def _call_ollama(role: str, prompt: str, timeout: int) -> Optional[dict]:
    model = OLLAMA_MODELS.get(role, OLLAMA_MODELS["batch"])
    is_qwen3 = "qwen3" in model.lower()
    # batch role has large prompts (7K-13K chars) → needs bigger context window.
    # fast/tiny roles have small prompts → 8192 is fine.
    num_ctx = 16384 if role in ("batch", "reasoning") else 8192
    req_body: dict = {
        "model": model,
        "prompt": prompt,
        "stream": False,
        "format": "json",
        "options": {"temperature": 0.2, "num_ctx": num_ctx},
    }
    # qwen3 thinking mode consumes most of num_ctx leaving no room for output.
    # Disable via Ollama's "think" parameter (supported since Ollama 0.6+).
    if is_qwen3:
        req_body["think"] = False
    body = json.dumps(req_body).encode()
    req = urllib.request.Request(
        f"{OLLAMA_HOST}/api/generate",
        data=body,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            data = json.loads(r.read())
        raw = data.get("response", "{}").strip()
        if not raw or raw == "{}":
            # Fallback: some Ollama versions put content in .message.content
            raw = (data.get("message") or {}).get("content", "{}").strip()
        result = _parse_json(raw)
        if result is None:
            # Log first 200 chars to diagnose schema mismatches without flooding logs
            log.warning(f"ollama/{model} parse failed — raw[:200]: {raw[:200]!r}")
        return result
    except Exception as e:
        log.warning(f"ollama/{model} error: {e}")
        return None


# ── Public API ────────────────────────────────────────────────────────────────

def call_llm(
    role: str,
    prompt: str,
    messages: Optional[list[dict]] = None,
    timeout: int = 60,
    json_mode: bool = True,
) -> Optional[dict]:
    """
    Call LLM with automatic backend selection.

    Args:
        role:      "fast" | "batch" | "reasoning" | "tiny"
        prompt:    raw prompt string (used for Ollama; wrapped in messages for chutes)
        messages:  override OpenAI messages list (chutes only; falls back to prompt for ollama)
        timeout:   seconds
        json_mode: request JSON output (both backends)

    Returns parsed dict or None.
    """
    use_chutes = bool(CHUTES_KEY) and not _FORCE_OLLAMA
    msgs = messages or [{"role": "user", "content": prompt}]

    # ── Priority 1: Anthropic Claude (when ANTHROPIC_API_KEY set) ──────────
    if ANTHROPIC_KEY and not _FORCE_CLAUDE:
        t0 = time.time()
        res = _claude_call(role, prompt, timeout, json_mode)
        if res is not None:
            log.info(f"claude/{role} ok {time.time()-t0:.1f}s")
            return res
        log.warning(f"claude/{role} fail — fallback")

    if use_chutes:
        t0 = time.time()
        result = _call_chutes(role, msgs, timeout, json_mode)
        log.info(f"chutes/{role} {'ok' if result else 'fail'} {time.time()-t0:.1f}s")
        if result is not None:
            return result
        log.warning(f"chutes fail, falling back to ollama")

    # Ollama fallback (or forced)
    t0 = time.time()
    result = _call_ollama(role, prompt, timeout)
    log.info(f"ollama/{role} {'ok' if result else 'fail'} {time.time()-t0:.1f}s")
    return result


def backend_info() -> str:
    """Human-readable string showing which backend will be used."""
    if CHUTES_KEY and not _FORCE_OLLAMA:
        return f"chutes ({CHUTES_BASE}) → ollama fallback"
    return f"ollama ({OLLAMA_HOST})"
