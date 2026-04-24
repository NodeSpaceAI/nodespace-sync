---
allowed-tools: Bash(git diff:*), Bash(git log:*), Bash(git show:*), Bash(cargo:*), Bash(git add:*), Bash(git commit:*)
description: Address all reviewer recommendations from a PR code review systematically
---

## Your Role

You are acting as the **Implementation Agent** tasked with addressing code review feedback. Your mandate is to systematically work through all reviewer recommendations, implementing changes that improve code quality while using sound engineering judgment to skip unnecessary or overkill suggestions.

## Context

This command is used AFTER a PR has been reviewed (typically via `/pragmatic-code-review`). The reviewer has provided recommendations categorized by severity and type. Your job is to address these recommendations efficiently and thoughtfully.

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
   - Review recommendations are typically categorized as:
     - **Critical**: MUST fix (security, bugs, broken functionality)
     - **Important**: SHOULD fix (performance, maintainability, best practices)
     - **Suggestion**: NICE TO HAVE (style improvements, optimizations)

4. **Extract issue number** from the current branch name

## Your Task

**OBJECTIVE:** Systematically address all reviewer recommendations using sound engineering judgment.

**Implementation Priority:**

1. **MUST Address** (Critical):
   - Security vulnerabilities (OAuth, JWT, access_tags)
   - Functional bugs (sync protocol, echo loops, conflict resolution)
   - Breaking changes
   - Data integrity issues
   - Test failures

2. **SHOULD Address** (Important):
   - Performance issues (async patterns, memory management)
   - Maintainability concerns
   - Missing error handling
   - Inconsistent patterns
   - Incomplete test coverage for sync paths

3. **EVALUATE Before Implementing** (Suggestion):
   - Style improvements that don't affect readability
   - Optimizations with marginal benefit
   - Refactoring that doesn't improve maintainability

**When to SKIP a recommendation:**

Use your engineering judgment to skip recommendations that are:
- **Overkill**: The suggested change is disproportionate to the problem
- **Premature optimization**: Optimizing before measuring actual performance issues
- **Scope creep**: Suggestion extends beyond the PR's intended purpose
- **Contradictory**: Conflicts with other recommendations or project standards

**IMPORTANT**: When you skip a recommendation, you MUST:
1. Document the decision in your commit message or as a comment
2. Explain your reasoning clearly

## Implementation Process

For each recommendation you decide to address:

1. **Read the relevant code sections** to understand context
2. **Implement the change** following project standards
3. **Test the change** (`cargo test`)
4. **Document the change** in commit messages

**Commit Strategy:**

- **Option A** (Recommended): Group related changes into logical commits
- **Option B**: Make one commit per recommendation (for complex changes)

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

3. **Push changes**:
   ```bash
   git push
   ```

4. **Post summary comment to PR**:
   ```bash
   gh pr comment <pr-number> --body "<summary-of-changes-and-skipped-items>"
   ```

5. **Determine if re-review is needed**:

   **Re-review IS needed if**:
   - Critical issues were addressed with significant code changes
   - Architectural or design changes were made
   - Complex refactoring was performed

   **Re-review is NOT needed if**:
   - Only minor style/formatting changes
   - Simple typo fixes
   - Trivial refactoring with no logic changes

   If re-review is needed, recommend running `/pragmatic-code-review` again.

## Output Format

1. **Summary of planned changes**:
   - Will address: [list recommendations]
   - Will skip: [list recommendations with brief reasoning]

2. **Progress updates** as you implement each change

3. **Final summary**:
   - Addressed: [count] recommendations
   - Skipped: [count] recommendations (with justifications)
   - Commits created: [count]
   - Tests: [passed/failed]

## Critical Constraints

- **DO NOT** blindly implement all recommendations — use engineering judgment
- **DO NOT** skip critical recommendations without strong justification
- **DO NOT** extend scope beyond addressing review feedback
- **DO NOT** merge the PR — that's a separate decision
- **DO** explain your reasoning when skipping recommendations
- **DO** follow project standards from CLAUDE.md
- **DO** run quality checks before pushing
