# Decisions (ADRs) – f1-mini-pipeline

Format for each decision: **Context → Decision → Alternatives → Consequences**. Short: 4–6 lines each.

## ADR-001: Auto Loader for Bronze
- **Context:** files arrive one per round; a file must never be processed twice.
- **Decision:** ...
- **Alternatives:** batch read + list of processed files; COPY INTO; Declarative Pipelines streaming table
- **Consequences:** ...

## ADR-002: Quarantine instead of deleting bad rows
- ...

## ADR-003: De-duplication by record_version
- ...

## Data issues found while profiling
| # | File / round | Issue | How it is handled |
|---|---|---|---|
| | | | |

## Problem log (what broke and why)
| Date | What I saw | Root cause | Fix |
|---|---|---|---|
| | | | |
