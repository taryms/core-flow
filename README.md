# Core-Flow

[![License: MIT](https://img.shields.io/badge/License-MIT-black.svg)](LICENSE)
[![Runtime](https://img.shields.io/badge/Runtime-Local--First-0f172a.svg)](#architecture)
[![TypeScript](https://img.shields.io/badge/TypeScript-ESM-3178c6.svg)](package.json)

**Deterministic, zero-boilerplate local-first AI agent orchestration.**

Core-Flow treats multi-step agent execution as composable, inspectable pipelines rather than opaque prompt chains—giving developers predictable control before scaling to distributed infrastructure.

---

## Why Core-Flow

Most orchestration stacks force an uncomfortable trade-off: heavyweight enterprise runtimes with steep operational overhead, or ad-hoc scripts that collapse under real state transitions.

* **Zero-boilerplate composition:** Chain typed steps (`TaskStep`) without rigid graph DSLs or mandatory broker daemons.
* **Local-first determinism:** Execute, replay, and debug workflows offline with explicit input/output boundaries.
* **Benchmark-ready primitives:** Isolate latency, token budgets, and failure modes per stage for reproducible PR reviews.
* **Incremental adoption:** Start with a single in-process pipeline and introduce persistence or remote workers only when warranted.

---

## Architecture

```text
Input ──▶ [ Step 1: Normalize ] ──▶ [ Step 2: Reason / Tool ] ──▶ [ Step 3: Verify ] ──▶ Output
                  │                          │                           │
                  └────────────── Deterministic Pipeline State ──────────┘
