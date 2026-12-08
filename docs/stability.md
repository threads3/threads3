# 1.0 API freeze preparation

The 1.0 freeze scope follows the phase-5 design decision: `log`, `durable`, `agent`, `deep`, `ext`, `tool` and `model` are the stable core. These packages are pinned by `api/*.txt`; every additive or breaking change must be visible in review, `CHANGELOG.md` and, when breaking, `docs/migration.md`.

The following areas remain independently evolving or prototype-quality after 1.0 unless a later stability decision promotes them:

- `x/*` protocol and product surfaces (`x/serve`, `x/code`, `x/rag`, `x/tracing`);
- composition packages `team`, `evals`, `improve`, `memory` and `assets`;
- storage/model/sandbox integrations and optional sub-modules;
- Python/TypeScript SDK convenience APIs. SDK protocol version 1 is stable within that line, while helper ergonomics may evolve in minor releases.

## 1.0 readiness checklist

Before tagging `v1.0.0`:

1. Keep `internal/apicheck` golden files current and review every diff as an API decision.
2. Complete migration notes for every breaking change since the last pre-1.0 release.
3. Run the full root and sub-module verification matrix, release-check, generated SDK type check and cross-language contract tests.
4. Build the SDK artifacts with `scripts/package-sdks.sh` and smoke-test local stdio mode plus remote WebSocket mode.
5. Tag the main module and every released Go sub-module with aligned versions using `scripts/bump-version.sh`.

No public API is frozen merely by appearing in this document; the freeze takes effect at the `v1.0.0` tag.
