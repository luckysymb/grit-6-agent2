<h1 align="center">Numinous — Neurons</h1>

<p align="center">
  <strong>Miner agents, gateway scripts, and local evaluation for the Numinous prediction subnet.</strong>
</p>

<p align="center">
  <a href="../README.md">Numinous repo</a> ·
  <a href="../docs/miner-setup.md">Miner setup</a> ·
  <a href="../docs/gateway-guide.md">Gateway guide</a> ·
  <a href="../docs/subnet-rules.md">Subnet rules</a>
</p>

This package contains **forecasting agents** (`miner/agents`), the **signing gateway** client stack (`miner/gateway`, `miner/scripts`), and the **`numi test-agent`** harness that runs your code inside the same Docker sandbox the validator uses.

## What it does

A **miner agent** is a single Python file that exposes `agent_main(event_data) -> dict`. For each market event, the validator loads your agent, injects `SANDBOX_PROXY_URL` and `RUN_ID`, and expects a **YES probability** in `[0.01, 0.99]` plus short reasoning.

The **gateway** (started via `numi gateway start`) signs outbound calls so agents can use OpenAI, OpenRouter, Chutes, Desearch, Polymarket crawl, Indicia, etc., without embedding API secrets in agent code.

## Key features

| Area | Description |
|------|-------------|
| **Single entrypoint** | One top-level `agent_main(event_data: dict) -> dict` per file |
| **Sandbox parity** | `numi test-agent` uses `SandboxManager` + signing proxy like production |
| **Gateway routes** | OpenAI, Chutes, Desearch (web / search / x), Gamma crawl, Numinous Indicia |
| **Reference agents** | `hello_world.py`, `example.py`, `*_example.py`, `grit_agent2.py`, `best_agent*.py` |
| **Upload & inspect** | `numi upload-agent`, `numi list-agents`, `numi inspect-agent` (CLI from repo root) |

## Architecture overview

```mermaid
sequenceDiagram
    participant U as Miner (numi CLI)
    participant G as Gateway (local :8000)
    participant S as Sandbox (Docker)
    participant A as agent_main()
    participant P as Providers (OpenAI, Chutes, ...)

    U->>G: gateway start / signed requests
    U->>S: test-agent loads agent file
    S->>A: event_data + env (RUN_ID, SANDBOX_PROXY_URL)
    A->>P: POST /api/gateway/... via proxy URL
    P-->>A: model / search / crawl responses
    A-->>S: prediction + reasoning
    S-->>U: report.txt / results.json
```

### Agent decision flow (example: `grit_agent2.py`)

```mermaid
flowchart TD
    START([agent_main]) --> BUCKET{bucket_event}
    BUCKET -->|iran_diplomatic| I[IRAN_DIPLO_PRIOR]
    BUCKET --> GAMMA[resolve_gamma Polymarket]
    GAMMA --> WEATHER{Temperature in title?}
    WEATHER -->|yes| W[Weather squash / general]
    WEATHER -->|no| EX{Gamma EXACT?}
    EX -->|yes| E[Enrich or fast PM anchor]
    EX -->|no| GEO{geo_strikes?}
    GEO -->|yes| GEOPIPE[OSINT + geo LLM or fast anchor]
    GEO -->|no| APP{App RELATED?}
    APP -->|yes| APPPIPE[App context LLM or fast blend]
    APP -->|no| GEN[General OpenAI web or fast heuristic]
    I --> OUT[polarize + return]
    W --> OUT
    E --> OUT
    GEOPIPE --> OUT
    APPPIPE --> OUT
    GEN --> OUT
```

## Repository layout (neurons)

```
neurons/
├── README.md                 ← this file
├── miner/
│   ├── agents/               ← your forecasting agents (*.py)
│   │   ├── hello_world.py
│   │   ├── example.py
│   │   ├── grit_agent2.py
│   │   └── ...
│   ├── gateway/              ← FastAPI signing proxy (local dev)
│   ├── scripts/              ← numi CLI modules (test_agent, upload_agent, gateway, ...)
│   └── test-results/         ← optional local outputs from test-agent runs
└── validator/                ← scheduler, sandbox, tasks (used by test harness)
```

## Install & prerequisites

From the **Numinous repo root** (parent of `neurons/`):

1. Install the stack per [miner-setup.md](../docs/miner-setup.md) (Python env, `numi` CLI, Docker).
2. Link provider keys: `numi services link openai`, `numi services link chutes`, etc.
3. `numi gateway configure` then `numi gateway start`.

Agents need **`httpx`** (and any other deps you import) available **inside** the sandbox image, or your run will fail at import time.

## Quick start

```bash
# From numinous repo root, gateway running
numi test-agent
# or
numi test-agent --agent-file neurons/miner/agents/grit_agent2.py
```

Interactive flow: pick an agent file, select sample events, wait for Docker sandbox + reports.

Outputs often land under `neurons/miner/test-results/<timestamp>_<agent_stem>/` (e.g. `report.txt`, `results.json`).

## Agent contract

| Field | Type | Rule |
|-------|------|------|
| `event_id` | `str` | Must match `event_data["event_id"]` |
| `prediction` | `float` | YES probability in **`[0.01, 0.99]`** (not 0 or 1) |
| `reasoning` | `str` | Short text; truncated server-side if too long |

Input `event_data` typically includes: `title`, `description`, `cutoff`, `metadata` (e.g. topics), `event_id`.

> **Note:** Demo files such as `hello_world.py` may still say `probability`; production scoring expects **`prediction`**. Align with [subnet-rules.md](../docs/subnet-rules.md).

## Environment variables (sandbox)

| Variable | Meaning |
|----------|---------|
| `SANDBOX_PROXY_URL` | Base URL for gateway (e.g. `http://sandbox_proxy` in container) |
| `RUN_ID` | Correlation id for signed gateway calls |
| `NUMINOUS_AGENT_SPEED` | `fast` (default) = sub-second heuristics + short Gamma crawl; `full` = LLM + search stack (`grit_agent2.py`) |

## Gateway paths agents commonly call

All requests go to `{SANDBOX_PROXY_URL}` with `run_id` in the JSON body where required.

| Route | Role |
|-------|------|
| `/api/gateway/openai/responses` | OpenAI Responses API (optional `web_search` tool) |
| `/api/gateway/chutes/chat/completions` | Chutes chat |
| `/api/gateway/openrouter/chat/completions` | OpenRouter (e.g. Grok + plugins) |
| `/api/gateway/desearch/search` | Unified search (NOVA) |
| `/api/gateway/desearch/web/search` | Web snippets |
| `/api/gateway/desearch/web/crawl` | Crawl URL (used for Gamma API JSON) |
| `/api/gateway/desearch/x/search` | X/Twitter search |
| `/api/gateway/numinous-indicia/liveuamap` | Indicia / OSINT signals |

Full request shapes and examples: [gateway-guide.md](../docs/gateway-guide.md).

## Example agents

| File | Purpose |
|------|---------|
| `hello_world.py` | Minimal stub (fix key name to `prediction` for real use) |
| `example.py` | Chutes + Desearch patterns, cost tracking |
| `openai_example.py` / `openai_websearch_example.py` | OpenAI gateway usage |
| `grit_agent2.py` | Full pipeline: Gamma, geo, app, weather, fast/full speed tier |
| `best_agent1.py` / `best_agent2.py` / `best_agent3.py` | Alternate reference implementations |

## Local test harness behavior

| Stage | What happens |
|-------|----------------|
| Pre-flight | Wallet / Docker / gateway checks (`test_agent_lib/preflight.py`) |
| Sandbox | Image build, agent copied into container, `SandboxManager` |
| Runner | Loads module, calls `agent_main`, validates prediction range |
| Output | Per-event logs + aggregated report |

Default sandbox timeout is on the order of **minutes** per batch (see `SANDBOX_TIMEOUT_SECONDS` in execution); wall time is dominated by **your** LLM/search calls unless `NUMINOUS_AGENT_SPEED=fast`.

## Uploading to the network

```bash
numi upload-agent --agent-file neurons/miner/agents/your_agent.py
numi list-agents
numi inspect-agent
```

See [miner-setup.md](../docs/miner-setup.md) for coldkey/hotkey and subnet registration.

## Related docs

| Doc | Topic |
|-----|--------|
| [miner-setup.md](../docs/miner-setup.md) | End-to-end miner install, CLI |
| [gateway-guide.md](../docs/gateway-guide.md) | Every gateway endpoint |
| [subnet-rules.md](../docs/subnet-rules.md) | Scoring, constraints, checklists |
| [architecture.md](../docs/architecture.md) | High-level system diagram |

## License

Follow the **Numinous** repository license in the repo root.
