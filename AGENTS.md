# Project instructions

- Read `README.md` and `docs/architecture.md` before changing execution behavior.
- This is a Rust workspace with a Python experiment and notebook layer. Preserve the boundary between the pure cost model, DataFusion integration, and experiment orchestration.
- Use the pinned DataFusion version in Cargo.toml. Never silently upgrade engines during an experiment.
- Correctness comes first: never discard a required SQL predicate. Every strategy must return equivalent results, including NULL semantics.
- Never encode query IDs, expected answers, or measured test-set winners in the selection policy.
- Include selection, metadata access, and sampling in end-to-end measurements. Report planning and execution separately too.
- Do not fabricate measurements. Keep failures, timeouts, regressions, and unsupported queries in experiment records.
- Generated data, build artifacts, local credentials, and raw results are ignored. Publish only explicitly selected anonymized experiment artifacts.
- Document non-obvious cost assumptions and public APIs with readable comments. Keep the notebook thin: reusable code belongs in the Python package.
- Checks: `cargo fmt --all --check`, `cargo clippy --workspace --all-targets -- -D warnings`, `cargo test --workspace`; Python checks are documented in README.
- Do not push or open upstream issues/PRs without explicit user instructions.
