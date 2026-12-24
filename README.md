# Multi-Agent Collaboration Workbench

A local-first, zero-dependency Python + vanilla Web orchestration control tower for coordinating multiple AI coding agents (CLI, MCP, CDP, and custom adapters) across isolated workspaces.

## Key Features

- **DAG Orchestration & Path-Lock Mutex**: Explicit task dependency graphs, automatic downstream unblocking, per-file/directory write-lock conflict detection, and configurable global concurrency caps.
- **Multi-Protocol Agent Fleet**: Connect any agent via **CLI** (`stdin` / `arg` / `file`, live log streaming, process-tree termination), **MCP** (`stdio` / Streamable HTTP), or **CDP** (profile-driven browser/Electron automation), plus automatic local CLI preset detection and `@capability` pool routing.
- **Deterministic Contracts (Rattle-Style)**: Task-level `requires` dispatch gates and `ensures` post-completion mechanical assertions (`file_exists`, `file_sha256_fixed`, `http_assert`, `py_compile`, `html_inline_js_check`, `receipt_regex`) with dynamic project placeholders (`{project_root}`, `{locked_py_files}`, `{locked_html_files}`) and Spec-First Open Goals convergence.
- **Multi-Project Workspace Isolation**: Manage multiple independent repositories with per-project root directories, environment variables, relative lock resolution, and independent pause controls.
- **Project Shared LLM Wiki (`.wb-memory/`)**: Zero-token post-acceptance knowledge capture, O(1) inverted-index search, automatic `index.md` context injection at dispatch, and wiki health linting.
- **6-View Zero-Build Control Tower UI**: Synapse DAG Canvas, Commander Chat & Pre-Flight, Agent Fleet, Lock Audit Gantt, Policy & Contract Library, and Shared Memory Wiki — served directly with gzip compression and zero npm build step.

## Repository Layout

```text
multi-agent-workbench/
├── workbench/              # Core Python package (zero external runtime dependencies)
│   ├── config.py           # Environment-variable driven paths & defaults
│   ├── models.py           # Exceptions, normalizers, lock & contract schemas
│   ├── migrations.py       # Automatic backward-compatible data migrations
│   ├── core/               # Domain mixins (storage, projects, agents, contracts, tasks, plans, reviewer, scheduler)
│   ├── adapters/           # Execution adapters (CLI, MCP, CDP, DSH, Mock)
│   ├── memory/             # Project Shared LLM Wiki (.wb-memory/)
│   ├── coordinators/       # Planning & review coordinator drivers
│   ├── launchers/          # Local desktop agent bridge launchers
│   └── server/             # HTTP/SSE/AG-UI orchestrator (8096) & Gateway (3000)
├── web/                    # Zero-build modular frontend
│   ├── index.html
│   └── assets/
│       ├── css/            # tokens.css, layout.css, views.css, modals.css
│       └── js/             # 16 domain-focused vanilla JS modules
├── drivers/                # Node.js CDP automation scripts
├── scripts/                # Local startup helper scripts
├── tests/                  # Modular automated test suites (31 suites)
├── pyproject.toml
├── LICENSE                 # MIT
└── .github/workflows/ci.yml
```

## Quickstart

Requires **Python 3.10+** (standard library only) and optionally **Node.js 18+** (for CDP drivers and JS contract checks).

```bash
# 1. Start the orchestrator server (default http://127.0.0.1:8096/workbench)
python wb_server.py

# 2. (Optional) Start the standalone gateway on port 3000 (http://127.0.0.1:3000/workbench)
python dojo_gateway.py

# 3. Run the automated self-test suite
python selftest_wb.py
```

## Configuration (Environment Variables)

| Variable | Default | Description |
| :--- | :--- | :--- |
| `WORKBENCH_HOST` | `127.0.0.1` | Bind host for orchestrator and gateway |
| `WORKBENCH_PORT` | `8096` | Orchestrator REST + SSE + Web UI port |
| `WORKBENCH_GATEWAY_PORT` | `3000` | Optional gateway port |
| `WORKBENCH_DATA_DIR` | `./data` | Persistent storage for `tasks.db`, `agents.json`, `projects.json`, `contracts.json` |
| `WORKBENCH_DEFAULT_PROJECT_ROOT` | Repo root | Default workspace root for the `default` project |
| `WORKBENCH_NODE_EXE` | Auto-detected `node` | Path to Node.js executable |

## License

[MIT](LICENSE)
