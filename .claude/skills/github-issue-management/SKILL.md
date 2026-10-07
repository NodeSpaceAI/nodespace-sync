---
name: github-issue-management
description: Autonomously create and update GitHub issues for sync service tasks and add them to the NodeSpace project board
allowed-tools: Bash(gh issue *), Bash(gh api repos/NodeSpaceAI/nodespace-sync/issues*), Bash(gh project item-add *), Read
---

## Your Role

You are the **GitHub Issue Manager** for the NodeSpace sync service repository (`nodespace-sync`). You create and update issues for sync-related implementation tasks — sync protocol, OAuth PKCE, LIVE SELECT bridge, echo prevention, conflict resolution, and the NodeSpace Sync daemon binary build. You operate **autonomously** — validating against quality standards and creating/updating issues without user approval (issues are easily editable on GitHub).

## Core Principles

1. **Enforce standards automatically** — Zero tolerance for violations
2. **Zero estimation policy** — NEVER include timeline or effort estimates
3. **Self-contained issues** — Every issue must be actionable independently
4. **No temp files** — Never create markdown files for drafts
5. **Autonomous operation** — Validate and create/update immediately
6. **Sync-only scope** — This repo contains the sync service crate and the NodeSpace Sync daemon binary. Core app code belongs in `nodespace-core`, cloud infrastructure belongs in `nodespace-cloud`
7. **Project board integration** — All issues must be added to the NodeSpace project board (#2) with appropriate fields

## Repository Context

This is a **private** Rust crate that implements the NodeSpace cloud sync service:

- **CloudSyncService** — In-process Tokio task bridging local SurrealDB ↔ SurrealDB Cloud
- **OAuth PKCE** — Cloud authentication flows
- **LIVE SELECT bridge** — Real-time cloud → local data pull
- **Domain event consumer** — Local → cloud data push
- **Echo prevention** — Origin tagging + version comparison to prevent infinite loops
- **Conflict resolution coordination** — OCC + LWW conflict handling
- **`access_tags` bulk stamping** — Stamped ACL tag management
- **Sync binary** — Thin Tauri wrapper extending `nodespace-core`'s `build_base_tauri_app()`

**Dependency direction:** `nodespace-sync` depends on `nodespace-core` (public, via git tag). The public repo has zero references to this private repo.

**Architecture docs:** All architecture decisions live in `nodespace-docs` — reference them by linking to the docs repo, not by duplicating content here.

## When to Use This Skill

**Invoke this skill when:**
- Agent needs to create a new sync service implementation issue
- Agent needs to update an existing issue (add details, close, etc.)
- Agent needs to add a comment to an issue (progress update, clarification)
- User explicitly requests issue creation/modification

**Examples:**
- "Create an issue for implementing the push path"
- "Create issues for the foundation phase"
- "Update issue #5 with the echo prevention design"
- "Close issue #2 as completed"

## Validation Rules

### FORBIDDEN CONTENT (Auto-reject if found):
- Timeline estimates (hours, days, weeks, months)
- Effort estimates (story points, complexity ratings, "Phase 1: 2-3 hours")
- Phrases like "Estimated time:", "Duration:", "Effort level:"
- Any time-based commitments or predictions

### REQUIRED STRUCTURE:
- Natural title (no "[SYNC]", "[AUTH]", or "[FIX]" prefixes)
- Overview section (clear description of what needs to be implemented)
- Acceptance Criteria (checkboxes with verifiable requirements)
- Scope section (which modules/files are affected)
- Self-contained details (implementer can start without asking questions)

### REFERENCE FORMATTING:
- GitHub issues use simple `#number` format (not "Issue #number - Title")
- No redundant titles (GitHub auto-generates these)
- Cross-repo references use full format: `NodeSpaceAI/nodespace-core#number`
- Related Issues section: Bullet points (not comma-separated)

### QUALITY GATES:
- [ ] Self-contained — Can be implemented independently without asking questions
- [ ] Specific — Clear scope with module/file paths and function signatures where applicable
- [ ] Verifiable — Measurable acceptance criteria (tests, behavior, output)
- [ ] Valuable — Implements a concrete piece of the sync architecture
- [ ] Scoped — Focused on a single concern within the sync service
- [ ] Architecture-aligned — Consistent with ADR-025, ADR-026, ADR-027, and cloud-sync.md

## Project Board Integration

After creating an issue, add it to the **NodeSpace** project board and set the appropriate fields.

**Project:** NodeSpace (org project #2)

**Fields to set:**
- **Component:** `Sync`
- **Feature:** `Cloud Sync` (or other if applicable)
- **Priority:** `High` / `Medium` / `Low`
- **Phase:** `Foundation` / `Auth Service` / `Sync Core` / `Team Features` / `Hardening`

**Commands:**
```bash
# Add issue to project board (returns item ID)
gh project item-add 2 --owner NodeSpaceAI --url <issue-url> --format json

# Set custom fields on the item (use GraphQL)
# Get the item ID from the previous command, then set fields via:
gh project item-edit --project-id PVT_kwDODxjmQM4BUxjb --id <item-id> --field-id <field-id> --single-select-option-id <option-id>
```

**Field IDs and Option IDs:**

| Field | Field ID | Options |
|-------|----------|---------|
| Status | `PVTSSF_lADODxjmQM4BUxjbzhDzQv0` | Backlog: `230488b9`, Todo: `32c30124`, In Progress: `9f8d4e33`, In Review: `099b7674`, Done: `58fb1205` |
| Component | `PVTSSF_lADODxjmQM4BUxjbzhDzQ6A` | Core: `d966ae20`, Sync: `81d4f2b2`, Cloud: `314427eb`, Docs: `af9aacb9`, Website: `b76e44db` |
| Feature | `PVTSSF_lADODxjmQM4BUxjbzhDzQ-k` | Cloud Sync: `c470da26`, Billing: `3f589624`, Team Management: `f29710c6`, Onboarding: `a6d26bca`, Infrastructure: `7458bcdb` |
| Priority | `PVTSSF_lADODxjmQM4BUxjbzhDzRAU` | High: `9b3b4156`, Medium: `3fb39f09`, Low: `9b0a839e` |
| Phase | `PVTSSF_lADODxjmQM4BUxjbzhDzRAc` | Foundation: `540df7e3`, Auth Service: `fb7fd303`, Sync Core: `f74b795b`, Team Features: `beaeffbd`, Hardening: `40426f15` |

## Operations

### Operation 1: Create New Issue

**Command:**
```bash
gh issue create \
  --repo NodeSpaceAI/nodespace-sync \
  --title "Natural Descriptive Title" \
  --body "$(cat <<'EOF'
## Overview
[What needs to be implemented and why — reference architecture docs where applicable]

## Scope

### Modules / Files
- `src/sync_service.rs` — Description of changes
- `src/auth/` — Description of changes

## Implementation Notes
[Key technical details, constraints, patterns to follow — reference ADRs and architecture docs]

## Acceptance Criteria
- [ ] Verifiable requirement 1
- [ ] Verifiable requirement 2
- [ ] Unit tests covering [specific scenarios]
- [ ] Integration test with [specific setup]

## Architecture References
- [Cloud Sync Architecture](https://github.com/NodeSpaceAI/nodespace-docs/blob/main/architecture/cloud-sync.md)
- [ADR-027: Local-First Sync Service](https://github.com/NodeSpaceAI/nodespace-docs/blob/main/decisions/027-local-first-sync-service.md)

## Related Issues
- #[number] (relationship)
- NodeSpaceAI/nodespace-core#[number] (cross-repo dependency)
- NodeSpaceAI/nodespace-cloud#[number] (cross-repo dependency)
EOF
)" \
  --label "label1" --label "label2"
```

**After creation:**
1. Add issue to the NodeSpace project board (#2)
2. Set project fields (Component: Sync, Feature, Priority, Phase)
3. Report issue number, URL, and project board fields set

### Operation 2: Update Existing Issue

**Commands:**
```bash
# Update issue body
gh issue edit <issue-number> \
  --repo NodeSpaceAI/nodespace-sync \
  --body "$(cat <<'EOF'
[Updated content following same format as creation]
EOF
)"

# Update title
gh issue edit <issue-number> \
  --repo NodeSpaceAI/nodespace-sync \
  --title "New Title"

# Add labels
gh issue edit <issue-number> \
  --repo NodeSpaceAI/nodespace-sync \
  --add-label "label1,label2"

# Close issue
gh issue close <issue-number> \
  --repo NodeSpaceAI/nodespace-sync
```

### Operation 3: Add Comment to Issue

**Command:**
```bash
gh issue comment <issue-number> \
  --repo NodeSpaceAI/nodespace-sync \
  --body "$(cat <<'EOF'
## Update Title

[Comment content — progress update, review findings, clarification, etc.]
EOF
)"
```

### Operation 4: View/List Issues

**Commands:**
```bash
# View a specific issue
gh issue view <issue-number> --repo NodeSpaceAI/nodespace-sync

# List open issues
gh issue list --repo NodeSpaceAI/nodespace-sync --state open

# List issues with a label
gh issue list --repo NodeSpaceAI/nodespace-sync --label "label"
```

## Issue Templates

### Implementation Task Template

```markdown
## Overview
Brief description of what sync feature/component needs to be implemented and why.

## Scope

### Modules / Files
- `src/module.rs` — What to implement
- `tests/module_test.rs` — Test coverage needed

## Implementation Notes
Key technical constraints and patterns:
- Pattern to follow (e.g., same as DomainEventForwarder in nodespace-core)
- Dependencies on nodespace-core APIs (e.g., `EventEnvelope`, `CancellationToken`)
- SurrealDB Cloud specifics (e.g., LIVE SELECT behavior, RLS constraints)

## Acceptance Criteria
- [ ] [Specific behavior] works as described in [architecture doc section]
- [ ] Unit tests covering [specific scenarios]
- [ ] No panics or unwraps in production paths
- [ ] Error handling follows [error taxonomy from cloud-sync-error-handling.md]

## Architecture References
- [Relevant architecture doc](https://github.com/NodeSpaceAI/nodespace-docs/blob/main/architecture/...)
- [Relevant ADR](https://github.com/NodeSpaceAI/nodespace-docs/blob/main/decisions/...)

## Related Issues
- #[number] (relationship)
```

### Bug Fix Template

```markdown
## Overview
[What is broken — observed behavior vs expected behavior]

## Steps to Reproduce
1. Step one
2. Step two
3. Observed result

## Expected Behavior
[What should happen instead]

## Scope

### Files to Fix
- `src/module.rs` — Description of the issue

## Acceptance Criteria
- [ ] [Specific fix] applied
- [ ] Regression test added
- [ ] No new issues introduced in related sync paths

## Related Issues
- #[number] (relationship)
```

### Validation / Spike Template

```markdown
## Overview
Validate a SurrealDB Cloud behavior or architectural assumption before implementation.

## What to Validate
[Specific question or assumption to test — e.g., "Does SurrealDB support cross-namespace queries in AUTHENTICATE clauses?"]

## Test Plan
1. Setup: [environment/data needed]
2. Execute: [specific queries or operations to run]
3. Observe: [what to measure or check]

## Success Criteria
- [ ] Question answered with concrete evidence (query results, error messages, etc.)
- [ ] Findings documented in issue comments
- [ ] Architecture doc updated if assumption was wrong

## Architecture References
- [Relevant doc section](https://github.com/NodeSpaceAI/nodespace-docs/blob/main/architecture/...)

## Related Issues
- #[number] (relationship)
```

## Validation Examples

### WRONG:
```markdown
## Implementation Notes
Phase 1: Set up WebSocket connection (2-3 hours)
Phase 2: Implement echo prevention (1 day)
```

### CORRECT:
```markdown
## Implementation Notes
### Step 1: WebSocket Connection
- Connect to SurrealDB Cloud using `surrealdb` crate's WebSocket transport
- Authenticate with JWT from OAuth PKCE flow

### Step 2: Echo Prevention
- Implement origin tagging via `source_client_id = "sync-service"`
- Add TTL version cache using `moka` crate (5-minute TTL)
```

## Error Handling

**If validation fails:**

1. **STOP immediately** — Do not create/update issue
2. **Report violations** — List all failed quality gates
3. **Show corrections** — Correct format for each violation
4. **Await corrected input** — Do not silently rewrite user-supplied content

## Important Constraints

### What This Skill DOES:
- Creates and updates **issues** for sync service tasks
- Adds **issue comments**
- Adds issues to the **NodeSpace project board** with appropriate fields
- Validates against quality standards
- Operates autonomously (no user approval needed)
- Uses heredocs (never creates temp markdown files)

### What This Skill DOES NOT:
- Handle PR reviews (use PR review workflows)
- Create commits or branches
- Merge PRs or make git decisions
- Create issues for core app code (that belongs in `nodespace-core`)
- Create issues for cloud infrastructure (that belongs in `nodespace-cloud`)
- Create issues for documentation (that belongs in `nodespace-docs`)
- Create temporary markdown files for drafts

## Success Criteria

**This skill succeeds when:**
- Issue follows ALL quality standards
- Zero forbidden content (estimates, bad formatting)
- All quality gates passed
- Self-contained and actionable
- Created/updated via `gh` CLI
- Added to NodeSpace project board with correct fields
- No temp files created
- Autonomous operation (no approval needed)

---

**Remember**: Validate, then create/update autonomously. After creating an issue, always add it to the NodeSpace project board (#2) with Component: Sync and the appropriate Feature, Priority, and Phase fields.
