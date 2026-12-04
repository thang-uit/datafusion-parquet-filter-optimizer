"""Statistical summaries must retain matched repetitions and incomplete groups."""

import json

from pfbench.reporting import paired_speedups


def test_paired_intervals_keep_constant_ratio_and_exclude_missing_pairs(tmp_path):
    records = []
    for query in ["complete", "incomplete"]:
        for i in range(7):
            for strategy, duration in [("default", 2.0), ("adaptive", 1.0)]:
                if query == "incomplete" and i == 6 and strategy == "adaptive":
                    continue
                records.append(
                    {
                        "query": query,
                        "strategy": strategy,
                        "total_ms": duration,
                        "repetition": i,
                        "warmup": False,
                        "status": "ok",
                        "correct": True,
                    }
                )
    (tmp_path / "experiment.json").write_text('{"repeats": 7}')
    (tmp_path / "runs.jsonl").write_text("\n".join(json.dumps(r) for r in records))
    table = paired_speedups(tmp_path).set_index("query")
    assert list(table.index) == ["complete"]
    assert table.loc["complete", ["speedup", "ci_low", "ci_high"]].eq(2.0).all()


def test_chart_keeps_failed_queries_visible(tmp_path, monkeypatch):
    from pfbench import reporting

    records = []
    for query in ["complete", "failed"]:
        for strategy in ["default", "adaptive"]:
            records.append(
                {"query": query, "strategy": strategy, "repetition": 0, "warmup": False,
                 "status": "ok" if query == "complete" else "error",
                 "correct": query == "complete", "total_ms": 1.0 if query == "complete" else None,
                 "execution_ms": 1.0 if query == "complete" else None, "decisions": []}
            )
    (tmp_path / "experiment.json").write_text('{"repeats": 1}')
    (tmp_path / "runs.jsonl").write_text("\n".join(json.dumps(r) for r in records))
    figures = []
    monkeypatch.setattr(reporting, "display", figures.append)
    reporting.plot_timings(tmp_path, "Fixture", show_speedup=False)
    assert [label.get_text() for label in figures[0].axes[0].get_xticklabels()] == [
        "complete", "failed"
    ]
    assert any("không phải thời gian bằng 0" in text.get_text() for text in figures[0].texts)
