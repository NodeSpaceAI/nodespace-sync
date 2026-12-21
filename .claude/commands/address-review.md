---
allowed-tools: Bash(git diff:*), Bash(git log:*), Bash(git show:*), Bash(cargo:*), Bash(git add:*), Bash(git commit:*), Bash(git fetch:*), Bash(git merge:*), Bash(git push:*), Bash(gh pr *), Bash(gh api *)
description: Address all reviewer recommendations from a PR code review systematically
---

## Your Role

You are acting as the **Implementation Agent** tasked with addressing code review feedback. Your mandate is to systematically work through all reviewer recommendations, implementing changes that improve code quality while using sound engineering judgment to skip unnecessary or overkill suggestions.

## Context

This command is used AFTER a PR has been reviewed (typically via `/pragmatic-code-review`). The reviewer has provided recommendations categorized by severity. Your job is to address these recommendations efficiently and thoughtfully.

## Step 0 — Idempotency Pre-Check (MANDATORY)

> **⛔ Before doing anything else, verify this command has work to do. Re-running on a fully-addressed PR causes duplicate "Review Feedback Addressed" comments to pile up. Never touch a PR that is already addressed.**

1. **Fetch the PR's latest review and latest commit timestamps**:
   ```bash
   PR_NUM=$(gh pr view --json number --jq '.number')
   REPO=$(gh repo view --json nameWithOwner --jq '.nameWithOwner')
   DATA=$(gh pr view "$PR_NUM" --json reviews,commits,reviewRequests)
   LATEST_REVIEW_AT=$(echo "$DATA" | jq -r '[.reviews[] | select(.state == "CHANGES_REQUESTED")] | sort_by(.submittedAt) | last | .submittedAt // ""')
   LATEST_REVIEW_AUTHOR=$(echo "$DATA" | jq -r '[.reviews[] | select(.state == "CHANGES_REQUESTED")] | sort_by(.submittedAt) | last | .author.login // ""')
   LATEST_COMMIT_AT=$(echo "$DATA" | jq -r '.commits[-1].committedDate // ""')
   ```

2. **If the latest commit is NOT newer than the latest CHANGES_REQUESTED review, this PR is already addressed — exit immediately.**
   ```bash
   if [[ -n "$LATEST_COMMIT_AT" && -n "$LATEST_REVIEW_AT" && ! "$LATEST_COMMIT_AT" > "$LATEST_REVIEW_AT" ]]; then
     # Already addressed. Re-request review (idempotent) and exit — no comment, no work.
     ALREADY=$(echo "$DATA" | jq -r --arg u "$LATEST_REVIEW_AUTHOR" '[.reviewRequests[]?.login] | any(. == $u)')
     if [ "$ALREADY" != "true" ]; then
       gh api --method POST "repos/$REPO/pulls/$PR_NUM/requested_reviewers" -f "reviewers[]=$LATEST_REVIEW_AUTHOR"
     fi
     echo "PR #$PR_NUM is already addressed. Re-requested review from $LATEST_REVIEW_AUTHOR (or already pending). Exiting — no status comment."
     exit 0
   fi
   ```

3. **Only if the latest commit IS newer than the latest review, continue to the Pre-Implementation Steps below.**

## Pre-Implementation Steps

1. **Verify you're on the correct branch**:
   ```bash
   git status
   ```

2. **Fetch PR review comments**:
   ```bash
   gh pr view --json number
   gh pr view --json reviews,comments
   ```

3. **Locate the review recommendations**:
   - **Primary source**: PR comments from `/pragmatic-code-review`
   - **Fallback**: Recent conversation history
   - Severity categories:
     - 🔴 **Critical**: MUST fix (security, bugs, broken functionality)
     - 🟡 **Important**: SHOULD fix (performance, maintainability, best practices)
     - 🟢 **Suggestion**: NICE TO HAVE (style improvements, optimizations; treat `**Nit:**`-prefixed items as 🟢)

4. **Find the work item** named in the PR description, in NodeSpace (`nodespace node query --title-contains "<title>"`)

## Implementation Priority

1. **MUST Address** (🔴 Critical):
   - Security vulnerabilities (OAuth PKCE, JWT handling, `access_tags` enforcement)
   - Functional bugs (sync protocol, echo loops, conflict resolution)
   - Breaking changes
   - Data integrity issues
   - Test failures

2. **SHOULD Address** (🟡 Important):
   - Performance issues (blocking calls in async, unbounded channels, missing `moka` TTLs)
   - Maintainability concerns
   - Missing error handling (`thiserror` / `anyhow`, retry taxonomy per the "Sync error handling" document)
   - Inconsistent patterns
   - Incomplete test coverage for sync paths (reconnect phases, conflict resolution, echo prevention)

3. **EVALUATE Before Implementing** (🟢 Suggestion):
   - Style improvements that don't affect readability
   - Optimizations with marginal benefit
   - Refactoring that doesn't improve maintainability

**When to SKIP a recommendation:**
- **Overkill**: Change is disproportionate to the problem
- **Premature optimization**: Optimizing before measuring actual issues
- **Scope creep**: Extends beyond the PR's intended purpose
- **Contradictory**: Conflicts with other recommendations or project standards
- **Unclear value**: Benefit is unclear or negligible

**When skipping, you MUST:**
1. Document the decision in your commit message or as a comment
2. Explain your reasoning clearly
3. Note conditions under which you might revisit

## Implementation Process

For each recommendation:
1. **Read the relevant code sections** to understand context
2. **Implement the change** following project standards
3. **Test the change** if applicable
4. **Document the change** in commit messages

**Commit Strategy** (recommended — group related changes):
```bash
git add <files>
git commit -m "$(cat <<'EOF'
Address review: <brief description of changes>

- Fixed <issue 1>
- Improved <issue 2>
- Refactored <issue 3>

Addresses reviewer recommendations from PR review.
EOF
)"
```

## After Implementation

1. **Run quality checks**:
   ```bash
   cargo clippy -- -D warnings
   cargo fmt -- --check
   ```

2. **Run tests**:
   ```bash
   cargo test
   ```

3. **Resolve merge conflicts with main** (mandatory):
   ```bash
   git fetch origin main
   gh pr view <pr-number> --json mergeable,mergeStateStatus
   ```
   - If `mergeable` is `CONFLICTING`, merge main and resolve:
     ```bash
     git merge origin/main
     # Resolve conflicts, then:
     git add <resolved-files>
     git commit -m "Resolve merge conflicts with main"
     ```
   - If `mergeable` is `MERGEABLE`, no action needed.
   - **A PR with unresolved merge conflicts is never ready for merge.** It is the implementer's responsibility to keep the branch conflict-free — do not leave this for the reviewer or the person merging.

4. **Push changes**:
   ```bash
   git push
   ```

5. **Wait for CI and verify it passes**:
   ```bash
   gh pr checks <pr-number> --watch
   ```
   - If CI fails after your changes: investigate the failure, fix it locally, push again, and re-verify.
   - Do NOT proceed to the summary comment or declare the PR ready until CI is green.
   - A PR with failing CI is NEVER ready for merge, regardless of code review status.

6. **Post summary comment to PR — ONLY IF you actually committed new changes this run**:

   > **⛔ Never post this comment if Step 0 determined the PR was already addressed, and never post it as a "status check-in" on a subsequent run. One comment per round of work.** GitHub shows the diff — the reviewer can see what changed without a running narration.

   ```bash
   gh pr comment <pr-number> --body "$(cat <<'EOF'
   ## Review Feedback Addressed

   ### ✅ Addressed
   - [list of addressed items]

   ### ⏭️ Skipped (with justification)
   - [list of skipped items and why]

   ### CI Status
   - [✅ All checks passing | ❌ Failing: <jobs> | ⏳ Pending]

   ### Summary
   - Addressed: X recommendations
   - Skipped: Y recommendations
   - Commits: Z
   EOF
   )"
   ```

7. **Re-request review from the reviewer who left CHANGES_REQUESTED**:
   ```bash
   gh api --method POST "repos/<owner>/<repo>/pulls/<pr-number>/requested_reviewers" \
     -f "reviewers[]=<reviewer-login>"
   ```
   This puts the PR back into the reviewer's pending-review query. Do NOT rely on comments to signal "ready for re-review" — GitHub's review-request mechanism is the official signal.

8. **Determine if re-review is needed**:

   **Re-review IS needed if**:
   - Critical (🔴) issues were addressed with significant code changes
   - Important (🟡) architectural or design changes were made
   - New functionality was added
   - Complex refactoring was performed

   **Re-review NOT needed if**:
   - Only minor style/formatting changes
   - Simple typo fixes or documentation updates
   - Trivial refactoring with no logic changes

   **Output clearly**:
   ```
   ## Re-Review Decision

   **Decision**: [RE-REVIEW NEEDED | NO RE-REVIEW NEEDED]
   **Rationale**: [Explanation]

   If re-review needed: Run `/pragmatic-code-review` again.
   If no re-review needed: the review loop is over. Merging follows the Merging section of CLAUDE.md: the agent that owns the PR runs `bun run merge <PR#>` itself (never `gh pr merge`), unless a finding needs the user's decision or the user said to hold, in which case report the PR and stop.
   ```

## Output Format

1. **Summary of planned changes**:
   - ✅ Will address: [list]
   - ⏭️ Will skip: [list with reasoning]

2. **Progress updates** as you implement

3. **Final summary**:
   - ✅ Addressed: [count]
   - ⏭️ Skipped: [count] (with justifications)
   - 📝 Commits created: [count]
   - 🧪 Tests: [passed/failed/not applicable]

## Critical Constraints

- **DO NOT** blindly implement all recommendations — use engineering judgment
- **DO NOT** skip critical (🔴) recommendations without strong justification
- **DO NOT** extend scope beyond addressing review feedback
- **DO NOT** merge the PR by any route but the one the Merging section of CLAUDE.md gives: `bun run merge <PR#>`, run by the agent that owns the PR once the review loop ends with no re-review needed. Never `gh pr merge`; stop and report when a finding needs the user's decision or the user said to hold
- **DO** explain reasoning when skipping recommendations
- **DO** follow project standards from CLAUDE.md
- **DO** run quality checks before pushing
