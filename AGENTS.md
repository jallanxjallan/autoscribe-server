# Source authority and implementation policy

GitHub is authoritative. Component ownership, source locations, deployments and
shared dependencies are maintained in the single [repository register](https://github.com/jallanxjallan/autoscribe-client/blob/main/REPOSITORIES.md).
Before declaring source missing, enumerate relevant GitHub repositories, inspect
current main and installed provenance, and obtain a fresh checkout through the
existing Python `git.py` adapter. Do not require old local checkout paths or
recreate a legacy hierarchy. Historical report paths and old implementation
instructions are provenance, not current guidance.

All client applications use the existing `~/Python3.13Env/bin/python` (3.13),
verified before implementation. Reuse shared Python components; no client Rust,
Cargo or Python-to-Rust bridge. Authoring vaults remain separate from application
source. NUC and Biznet are deployment hosts, not source authorities. Keep existing
server boundaries and NDJSON contracts. Preserve raw source frontmatter and stable
identities; slug mismatch is a hard failure. All Git operations use `git.py`.
Run only essential checks and name what was verified.
