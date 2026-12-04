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

## Current study and deliverables

- Keep one current optimizer, `configs/model.json`, and
  `notebooks/Parquet_Filter_Optimizer.ipynb`. Do not add numbered legacy notebooks,
  obsolete model files, or a previous-binary strategy. Engine controls are not
  alternate optimizer implementations.
- The official study uses `configs/experiment.json`: seven measured repetitions,
  one warmup, four threads, 4096 MiB, and 180 seconds per run for BOTH datasets.
  Run both through `pfbench run-standard`. Never pick seven runs from a completed
  longer experiment or increase repetitions selectively after seeing a winner.
- Keep TPC-H at SF30 and retain the original Parquet and SQL. Changes to scale,
  layout, resources, model, engine version, or protocol require explicit scope
  and a new immutable experiment directory.
- Include prediction overhead in elapsed time. Keep all failures and compare
  against both default DataFusion and the batch-only control. Bootstrap intervals
  are descriptive, not proof of independent samples or universal optimality.
- Give meaningful comments for public APIs, formulas, units, assumptions, safe
  fallbacks, and non-obvious performance choices. Remove unused code/imports.
- README must contain a complete English section first, followed by a complete
  Vietnamese section. Each section needs a contents list, exact commands, file
  responsibilities, upstream credit, the original paper, and limitations.
- Credit Apache DataFusion and its community, the seven authors of the SIGMOD
  Companion 2024 paper, and the original benchmark repository where relevant.
  Distinguish inspiration from reused source. SQL provenance remains authoritative.
- Write the research report in formal Vietnamese with conventional numbered IEEE
  citations and a bibliography ordered by first citation. Do not use the custom
  citation syntax from the separate database course. Cite only sources actually
  used. Separate measured findings, estimates, and planned work.
- Follow the supplied school format or the verified official UIT formatting
  guidance. Use Times New Roman consistently, including headings and captions.
  Inspect the rendered final document and all figures before delivery.
- Do not commit personal absolute paths, credentials, raw datasets, or abandoned
  experiment outputs. Keep one published current result set. Preserve historical
  measurement evidence separately rather than relabeling it as current.
