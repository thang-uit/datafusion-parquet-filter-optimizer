from pfbench.validation import equivalent


def result(rows):
    return {"columns": ["x", "y"], "rows": rows}


def test_decimal_float_and_order():
    assert equivalent(
        result([["A", "12.000000001"], ["B", "5"]]), result([["B", "5.0"], ["A", "12"]])
    )


def test_null_is_not_zero():
    assert not equivalent(result([["A", None]]), result([["A", "0"]]))


def test_duplicates_are_not_dropped():
    assert not equivalent(result([["A", "1"], ["A", "1"]]), result([["A", "1"]]))


def test_real_numeric_difference_is_rejected():
    assert not equivalent(result([["A", "100"]]), result([["A", "101"]]))


def test_timestamps_accept_iso_separator():
    assert equivalent(
        result([["2025-01-01T12:00:00", "1"]]), result([["2025-01-01 12:00:00", "1"]])
    )


def test_declared_decimal_avg_scale_is_respected_cross_engine():
    a = {"columns": ["avg"], "column_types": ["Decimal128(38, 6)"], "rows": [["0.050144"]]}
    b = {"columns": ["avg"], "column_types": ["DOUBLE"], "rows": [["0.0501445970634"]]}
    assert equivalent(a, b)
    b["rows"] = [["0.050146"]]
    assert not equivalent(a, b)


def test_same_decimal_type_is_exact():
    a = {"columns": ["avg"], "column_types": ["Decimal128(38, 6)"], "rows": [["0.050144"]]}
    b = a | {"rows": [["0.050145"]]}
    assert not equivalent(a, b)


def test_numeric_looking_text_stays_text():
    a = {"columns": ["code"], "column_types": ["Utf8"], "rows": [["001"]]}
    b = {"columns": ["code"], "column_types": ["VARCHAR"], "rows": [["1"]]}
    assert not equivalent(a, b)


def test_large_counts_must_match_exactly_across_type_names():
    a = {"columns": ["n"], "column_types": ["Int64"], "rows": [["100000000"]]}
    b = {"columns": ["n"], "column_types": ["20"], "rows": [["100000001"]]}
    assert not equivalent(a, b)


def test_equivalent_decimal_scale_is_exact_across_engines():
    a = {"columns": ["n"], "column_types": ["Decimal128(38, 4)"], "rows": [["100000000.0000"]]}
    b = {"columns": ["n"], "column_types": ["DECIMAL(38,4)"], "rows": [["100000000.0001"]]}
    assert not equivalent(a, b)
