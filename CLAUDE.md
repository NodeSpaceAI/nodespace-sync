# NodeSpace Sync Service — Development Agent Guide

## CRITICAL: Pre-Release Development — NO BACKWARD COMPATIBILITY

**NodeSpace has ZERO users, NO production deployment, and NO releases.**

### Absolute Rules for All Agents

- NO backward compatibility code — Delete old patterns immediately when replaced
- NO migration strategies — We can reset everything anytime
- NO gradual rollouts — Implement new architecture directly, delete old code
- NO transition periods — No dual-mode support, no feature flags for compatibility
- NO `#[deprecated]` attributes — Delete old code, don't deprecate it
- NO `#[allow(dead_code)]` — Delete unused code, don't suppress warnings

### What This Means for Implementation

- Make breaking changes without hesitation — we have no users to impact
- If you break something, fix it immediately in the same work session
- Delete deprecated code immediately — no "TODO: remove after migration"
- Implement final architecture directly — skip intermediate steps

## Project Overview

NodeSpace Sync is a **private Rust crate** that implements the cloud sync service for NodeSpace Pro. It is part of an open-core model where `nodespace-core` (public, FSL) provides the full local-first desktop app, and this repo adds the proprietary sync layer.

### Architecture (ADR-031: Daemon-Client)

The sync service runs inside the `nodespaced` daemon process — a background service that owns the database lock and hosts all core business logic. The daemon communicates with clients (Desktop UI, CLI) via gRPC.

```
nodespaced (Daemon)
├── NodeService (core CRUD — from nodespace-core)
├── McpServerService
├── EmbeddingProcessor
├── LocalAgentService
├── PlaybookEngine
└── SyncService (THIS REPO)
    ├── CloudSyncService (Tokio task)
    ├── OAuth PKCE + session management
    ├── LIVE SELECT bridge (cloud → local)
    ├── Domain event consumer (local → cloud)
    ├── Echo prevention (origin tag + version)
    ├── Conflict resolution coordination (OCC + LWW)
    └── access_tags bulk stamping
```

### Repository Relationships

```
PUBLIC                                    PRIVATE
──────                                    ───────
nodespace-core (FSL)                      nodespace-sync (this repo)
├── All node types, schemas, behaviors    ├── Depends on nodespace-core (git dep)
├── Domain event system (broadcast)       ├── CloudSyncService (Tokio task)
├── NodeService, MCP, Embeddings          ├── Cloud auth (OAuth PKCE + session mgmt)
├── Daemon binary (nodespaced)            ├── LIVE SELECT bridge
└── Builds community edition              ├── Echo prevention, conflict resolution
                                          ├── access_tags bulk stamping
                                          └── Extends daemon with sync capabilities

                                          nodespace-cloud (separate private repo)
                                          ├── Cloudflare Workers (auth, provisioning)
                                          ├── Stripe billing + webhooks
                                          └── SurrealDB Cloud namespace management
```

**Dependency direction:** `nodespace-sync` depends on `nodespace-core` via git tag. The public repo has ZERO references to this private repo.

```toml
# nodespace-sync/Cargo.toml
[dependencies]
nodespace-core = { git = "ssh://git@github.com/NodeSpaceAI/nodespace-core.git", tag = "v0.1.0" }
```

### Integration Surface with nodespace-core

The sync service consumes core's public APIs directly — no shared trait contract:

- `broadcast::Sender<EventEnvelope>` — domain event channel; sync calls `.subscribe()`
- `CancellationToken` — graceful shutdown (same pattern as MCP server and embedding processor)
- `AppServices` — service container; sync registers as an optional service
- `NodeService` — for writing pulled changes to local DB
- Node models — for reading/writing node data

**Keep this surface minimal.** Push complexity into the sync crate. Sync should only import `EventEnvelope`, `CancellationToken`, `AppServices`, and node models from core.

## Getting Started as an Agent

### Mandatory First Steps for Every Task

**BEFORE ANY IMPLEMENTATION WORK — COMPLETE THIS EXACT SEQUENCE:**

**Exception: If continuing from a WIP commit, skip to "Continuing from WIP" section below**

1. **Check git status**: `git status` — commit any pending changes first
2. **Pull latest changes**: `git fetch origin && git pull origin main`
3. **Run test baseline**: `cargo test` — record pass/fail counts
4. **Document baseline**: Add comment to issue with baseline test status
5. **Determine branching strategy**: Check parent issue for specified approach
6. **Create/switch to branch**: `git checkout -b feature/issue-<number>-brief-description`
7. **Assign issue**: `gh issue edit <number> --repo NodeSpaceAI/nodespace-sync --add-assignee "@me"`
8. **Read issue requirements**: Understand all acceptance criteria
9. **Plan implementation**: Self-contained approach

### Continuing from WIP Commit

1. **Check git status**: `git status` — verify you're on the correct branch
2. **Pull latest changes**: `git fetch origin && git pull origin <branch-name>`
3. **Review WIP commit message**: Read the handoff commit to understand current state
4. **Resume implementation**: Continue from "Remaining Work" section in WIP commit message

**DO NOT** re-run baseline tests, re-assign the issue, or create a new branch.

### CRITICAL PROCESS VIOLATIONS

If you start implementation work without completing the startup sequence:
1. STOP immediately
2. Complete the startup sequence
3. Restart implementation with proper branch and issue assignment

## Architecture Documentation

All architecture decisions and specifications live in `nodespace-docs` (sibling directory). Key documents:

| Document | When to Read |
|----------|-------------|
| [`architecture/cloud-sync.md`](../nodespace-docs/architecture/cloud-sync.md) | Before any sync implementation work |
| [`architecture/cloud-sync-error-handling.md`](../nodespace-docs/architecture/cloud-sync-error-handling.md) | When implementing error handling |
| [`architecture/daemon-cli-overview.md`](../nodespace-docs/architecture/daemon-cli-overview.md) | For daemon process model and lifecycle |
| [`architecture/daemon-cli-protocol.md`](../nodespace-docs/architecture/daemon-cli-protocol.md) | For gRPC protocol design |
| [`decisions/025-cloud-sync-architecture.md`](../nodespace-docs/decisions/025-cloud-sync-architecture.md) | Stamped ACL, SurrealDB Cloud, feature boundaries |
| [`decisions/026-write-flow-conflict-resolution.md`](../nodespace-docs/decisions/026-write-flow-conflict-resolution.md) | OCC + LWW conflict resolution |
| [`decisions/027-local-first-sync-service.md`](../nodespace-docs/decisions/027-local-first-sync-service.md) | Local-first write path, echo prevention |
| [`decisions/028-open-core-repo-separation.md`](../nodespace-docs/decisions/028-open-core-repo-separation.md) | Repo structure, dependency direction |
| [`decisions/031-daemon-client-architecture.md`](../nodespace-docs/decisions/031-daemon-client-architecture.md) | Daemon process model (latest architecture) |

**Do not infer architecture from code comments — they may be stale. Always check the docs.**

## Development Standards

### Code Quality

- Follow Rust formatting standards (`rustfmt`)
- Use `clippy` for lint checking — fix all warnings properly
- Implement comprehensive error handling with `anyhow`/`thiserror`
- No `unwrap()` or `expect()` in production code paths — use proper error propagation
- No `#[allow(dead_code)]` — delete unused code
- No `#[allow(clippy::*)]` — fix the lint issue properly

### Testing

```bash
# Run all Rust tests
cargo test

# Run tests for a specific module
cargo test sync_service

# Run with output
cargo test -- --nocapture

# Clippy lint check
cargo clippy -- -D warnings

# Format check
cargo fmt -- --check
```

### Quality Checks Before PR

```bash
# MANDATORY: Run all tests
cargo test

# MANDATORY: Lint check (must pass with zero warnings)
cargo clippy -- -D warnings

# MANDATORY: Format check
cargo fmt -- --check

# Fix formatting if needed
cargo fmt
```

### Git Workflow

- Create feature branches: `feature/issue-<number>-brief-description`
- Link commits to issues: `git commit -m "Add echo prevention layer (closes #4)"`
- Include Claude Code attribution in commit messages

### Mid-Implementation Commits & Session Handoffs

When an issue is lengthy, commit work-in-progress to enable fresh session pickup:

```
WIP: [Brief description of what was accomplished]

## Completed in This Session
- [x] Phase 1: [Specific accomplishment]
- [x] Phase 2: [Specific accomplishment]

## Remaining Work
- [ ] Phase 3: [What needs to be done next]
- [ ] Phase 4: [Subsequent task]

## Current State
- Files modified: [List key files changed]
- Tests status: [Passing/Failing/Not yet written]
- Known issues: [Any blockers or concerns]

## Context for Next Session
[2-3 sentences explaining the approach, decisions made, and what to focus on next]

## Acceptance Criteria Status
From issue #[number]:
- [x] [Completed criterion]
- [ ] [Remaining criterion]
```

Push WIP commits immediately so the next session can pull them.

## Specialized Agent Usage

Use specialized sub-agents for complex tasks. When commissioning a sub-agent, include:

```
IMPORTANT SUB-AGENT INSTRUCTIONS:
- DO NOT repeat the startup sequence — the main agent has already completed this
- You are working on an EXISTING feature branch with the issue already assigned
- Focus ONLY on the specific technical implementation task assigned to you
- DO NOT commit changes or create pull requests — the main agent handles git operations
- Follow all project standards but skip administrative steps
- Return control to main agent when your technical work is complete
```

## Implementation Checklist

### Startup Sequence (MANDATORY):
- [ ] Checked git status and committed any pending changes
- [ ] Pulled latest changes (`git fetch origin && git pull origin main`)
- [ ] Recorded test baseline (`cargo test` — pass/fail counts)
- [ ] Documented baseline in issue
- [ ] Created/switched to appropriate branch
- [ ] Assigned issue to self
- [ ] Read issue requirements and acceptance criteria
- [ ] Read relevant architecture docs from `nodespace-docs`

### During Implementation:
- [ ] Following self-contained approach (feature works independently)
- [ ] Implementing vertical slice (complete feature end-to-end)
- [ ] All acceptance criteria being addressed

### Before Submitting:
- [ ] All acceptance criteria completed
- [ ] `cargo test` — no new test failures vs baseline
- [ ] `cargo clippy -- -D warnings` — zero warnings
- [ ] `cargo fmt -- --check` — formatting clean

### PR and Review:
- [ ] Created PR with proper title and description
- [ ] Documented test status in PR (baseline vs current)
- [ ] Used `/pragmatic-code-review` for review
- [ ] Addressed review feedback or used `/address-review`

## Repository Structure

```
nodespace-sync/
├── src/
│   ├── lib.rs                    # Crate root — public API
│   ├── sync_service.rs           # CloudSyncService (main Tokio task)
│   ├── auth/                     # OAuth PKCE, token refresh, session management
│   ├── push/                     # Local → cloud push path (domain event consumer)
│   ├── pull/                     # Cloud → local pull path (LIVE SELECT bridge)
│   ├── echo/                     # Echo prevention (origin tagging + version cache)
│   ├── conflict/                 # Conflict detection and LWW resolution
│   ├── reconnect/                # 5-phase reconnect flow
│   ├── migration/                # Core → Pro migration (access_tags stamping)
│   └── state/                    # Sync state persistence (cursors, version maps)
├── tests/                        # Integration tests
├── Cargo.toml                    # Dependencies (includes nodespace-core git dep)
├── CLAUDE.md                     # This file
└── .claude/                      # Claude Code configuration
    ├── commands/                 # Slash commands (/pragmatic-code-review, /address-review)
    ├── skills/                   # Skills (github-issue-management)
    └── settings.json             # Permissions
```

**Note**: This structure is the target layout. Files will be created as implementation progresses.
