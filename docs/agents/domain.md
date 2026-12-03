# Domain Docs

How engineering skills should consume this project's domain documentation.

## Before exploring, read these

- **`GLOSSARY.md`** at the project root.
- Relevant decisions in **`docs/adr/`** for the area being changed.

If these files do not exist, proceed silently. Do not flag their absence or suggest creating them upfront; domain-modeling skills create them lazily when terms or decisions are resolved.

## Use the glossary's vocabulary

When output names a domain concept (in an issue title, proposal, hypothesis, or test name), use the term defined in `GLOSSARY.md`. Do not drift to synonyms listed as avoided terms.

If a needed concept is not in the glossary, reconsider whether the project uses that language or note a genuine vocabulary gap for domain modeling.

## Flag ADR conflicts

If a proposed change contradicts an existing ADR, surface the conflict explicitly rather than silently overriding it.

## Layout

This is a single-context project:

```text
/
├── GLOSSARY.md
├── docs/
│   ├── agents/
│   └── adr/
└── ...
```
