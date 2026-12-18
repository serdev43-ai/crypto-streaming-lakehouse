# 0001 — Record architecture decisions

- Status: accepted
- Date: 2026-12-18

## Context and problem statement
This project is a portfolio piece: a reviewer (and the author in an interview) must be able to see *why* each component and trade-off was chosen, not only *what* was built. Decisions also change as reality disagrees with the original brief (APIs, image availability, laptop RAM).

## Decision drivers
- Explainability in interviews.
- The brief is a hypothesis; when facts differ, the change and its evidence must be written down.

## Considered options
1. Decisions only in commit messages.
2. A single `DECISIONS.md`.
3. One Markdown ADR per decision in [MADR](https://adr.github.io/madr/) format under `docs/adr/`.

## Decision outcome
Option 3. Files are `docs/adr/NNNN-kebab-title.md`, numbered in order, never renumbered. A superseded ADR stays, with `Status: superseded by NNNN`. Each ADR links the evidence (`docs/evidence/…`, URLs with the date read) that justified it.

### Consequences
- Good: every trade-off has one place to point to; reviewers can read the history.
- Bad: small overhead per decision. Accepted.
