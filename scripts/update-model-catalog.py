#!/usr/bin/env python3
"""Generate model/catalog/models.json from the public models.dev dataset.

The dataset is a snapshot of vendor-published model metadata and prices. It
is committed to the repository so runtime use and tests stay offline.
"""

import json
import sys
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

URL = "https://models.dev/api.json"
OUT = Path(__file__).parent.parent / "model" / "catalog" / "models.json"

# models.dev provider key → threads3 provider name.
PROVIDERS = {
    "anthropic": "anthropic",
    "openai": "openai",
    "google": "gemini",
    "deepseek": "deepseek",
    "alibaba-cn": "qwen",
    "moonshotai": "kimi",
    "zai": "glm",
}

INPUT_MODALITIES = {"text", "image", "pdf", "audio", "video"}


def price(cost):
    if not isinstance(cost, dict):
        return {}
    out = {
        "input_per_mtok": cost.get("input", 0) or 0,
        "output_per_mtok": cost.get("output", 0) or 0,
    }
    if cost.get("cache_read"):
        out["cache_read_per_mtok"] = cost["cache_read"]
    if cost.get("cache_write"):
        out["cache_write_per_mtok"] = cost["cache_write"]
    tiers = []
    for tier in cost.get("tiers") or []:
        spec = tier.get("tier") or {}
        if spec.get("type") != "context" or not spec.get("size"):
            continue
        row = {"above_input_tokens": int(spec["size"])}
        if tier.get("input"):
            row["input_per_mtok"] = tier["input"]
        if tier.get("output"):
            row["output_per_mtok"] = tier["output"]
        if tier.get("cache_read"):
            row["cache_read_per_mtok"] = tier["cache_read"]
        if tier.get("cache_write"):
            row["cache_write_per_mtok"] = tier["cache_write"]
        tiers.append(row)
    if tiers:
        out["tiers"] = sorted(tiers, key=lambda x: x["above_input_tokens"])
    return out


def main():
    req = urllib.request.Request(URL, headers={"User-Agent": "threads3-catalog-updater"})
    with urllib.request.urlopen(req, timeout=30) as r:
        data = json.load(r)
    entries = []
    for source_provider, provider in PROVIDERS.items():
        models = (data.get(source_provider) or {}).get("models") or {}
        for model_id, item in sorted(models.items()):
            modalities = item.get("modalities") or {}
            inputs = [x for x in modalities.get("input") or [] if x in INPUT_MODALITIES]
            outputs = modalities.get("output") or []
            if "text" not in inputs or "text" not in outputs or not item.get("tool_call"):
                continue
            raw_cost = item.get("cost")
            cost = raw_cost or {}
            features = {
                "tools": True,
                "parallel_tools": provider in {"anthropic", "openai", "gemini"},
                "thinking": bool(item.get("reasoning")),
                "structured_output": bool(item.get("structured_output")),
                "prompt_cache": "cache_read" in cost or "cache_write" in cost,
                "vision": "image" in inputs,
            }
            entry = {
                "provider": provider,
                "id": model_id,
                "display": item.get("name") or model_id,
                "context": int((item.get("limit") or {}).get("context") or 0),
                "max_output": int((item.get("limit") or {}).get("output") or 0),
                "inputs": inputs,
                "features": features,
                "price": price(cost),
            }
            if isinstance(raw_cost, dict) and "input" in raw_cost and "output" in raw_cost:
                entry["price_known"] = True
            entries.append(entry)
    entries.sort(key=lambda x: (x["provider"], x["id"]))
    generated = datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")
    if OUT.exists():
        try:
            old = json.loads(OUT.read_text())
            if old.get("version") == 1 and old.get("source") == URL and old.get("models") == entries:
                generated = old.get("generated") or generated
        except Exception:
            pass
    doc = {
        "version": 1,
        "generated": generated,
        "source": URL,
        "models": entries,
    }
    OUT.write_text(json.dumps(doc, indent=2, ensure_ascii=False) + "\n")
    print(f"wrote {len(entries)} entries to {OUT}")


if __name__ == "__main__":
    sys.exit(main())
