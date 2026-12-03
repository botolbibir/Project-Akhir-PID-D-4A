# Issue tracker: Local Markdown

Issues and specs for this project live as Markdown files in `.scratch/`.

## Conventions

- One feature per directory: `.scratch/<feature-slug>/`
- The spec is `.scratch/<feature-slug>/spec.md`
- Implementation issues are one file per ticket at `.scratch/<feature-slug>/issues/<NN>-<slug>.md`, numbered from `01` in dependency order; never use one combined tickets file.
- Triage state is recorded as a `Status:` line near the top of each issue file.
- Comments append under a `## Comments` heading.

When a skill says to publish to the tracker, create files in the feature directory. When fetching a ticket, read the referenced file.

## Wayfinding operations

Used by `/wayfinder`. The map is `.scratch/<effort>/map.md`; child tickets are one file per ticket under `.scratch/<effort>/issues/`.

- A child ticket records its `Type:` (`research`, `prototype`, `grilling`, or `task`) and `Status:` (`claimed` or `resolved`).
- Blocking is recorded with a `Blocked by: NN, NN` line. A ticket is unblocked when every listed ticket is resolved.
- To claim work, set `Status: claimed` before starting. To resolve it, append the result under `## Answer`, set `Status: resolved`, and add a context pointer to the map's Decisions-so-far.
