# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Native address preparation preserves bounded input and SQL fallback."""

from types import SimpleNamespace

import pytest

from process.ext import address_batch

ROW = ("10 Main St", None, "Boston", "MA", "02101", "US")


def _result(**values):
    return {**dict.fromkeys(address_batch.RESULT_FIELDS), **values}


def _native(monkeypatch, function):
    monkeypatch.setattr(
        address_batch.address_fast, "_fast_module", lambda: SimpleNamespace(prepare_address_batch=function)
    )


@pytest.mark.parametrize("module", [None, SimpleNamespace()])
def test_missing_native_retains_sql(monkeypatch, module):
    monkeypatch.setattr(address_batch.address_fast, "_fast_module", lambda: module)
    assert address_batch.prepare_address_batch([ROW]) is None


def test_empty_batch_needs_no_native(monkeypatch):
    monkeypatch.setattr(address_batch.address_fast, "_fast_module", lambda: pytest.fail("unexpected module lookup"))
    assert address_batch.prepare_address_batch([]) == []


def test_distinct_inputs_keep_order_and_independent_results(monkeypatch):
    other = (None, None, "Boston", "MA", "02101", "US")

    def prepare(rows):
        assert rows == [ROW, other]
        return [_result(formatted_address="10 Main St, Boston, MA 02101"), None]

    _native(monkeypatch, prepare)
    result = address_batch.prepare_address_batch(iter([ROW, other, ROW]))
    assert result[0] == result[2]
    assert result[0]["formatted_address"] == "10 Main St, Boston, MA 02101"
    assert result[1] is None
    result[0]["formatted_address"] = "changed"
    assert result[2]["formatted_address"] == "10 Main St, Boston, MA 02101"


def test_input_values_follow_existing_text_contract(monkeypatch):
    def prepare(rows):
        assert rows == [("10", None, None, None, "2101", None)]
        return [None]

    _native(monkeypatch, prepare)
    assert address_batch.prepare_address_batch([(10, None, None, None, 2101, None)]) == [None]


@pytest.mark.parametrize(
    "output",
    [[], [None, None], (None,), [False], [{}], [_result(unexpected="extra")], [_result(state_code=1)]],
)
def test_malformed_native_retains_sql(monkeypatch, output):
    _native(monkeypatch, lambda rows: output)
    assert address_batch.prepare_address_batch([ROW]) is None


def test_native_exception_retains_sql(monkeypatch):
    def prepare(rows):
        raise RuntimeError("unavailable")

    _native(monkeypatch, prepare)
    assert address_batch.prepare_address_batch([ROW]) is None


def test_invalid_width_is_an_input_error():
    with pytest.raises(ValueError, match="6 fields"):
        address_batch.prepare_address_batch([ROW[:-1]])


def test_row_limit_stops_an_unbounded_iterator(monkeypatch):
    monkeypatch.setattr(address_batch, "MAX_ROWS", 2)

    def rows():
        yield ROW
        yield ROW
        yield ROW
        pytest.fail("iterator consumed beyond batch bound")

    with pytest.raises(ValueError, match="row limit"):
        address_batch.prepare_address_batch(rows())


def test_field_and_batch_bytes_are_bounded(monkeypatch):
    monkeypatch.setattr(address_batch, "MAX_FIELD_BYTES", 4)
    with pytest.raises(ValueError, match="field exceeds"):
        address_batch.prepare_address_batch([("ééé", None, None, None, None, None)])
    monkeypatch.setattr(address_batch, "MAX_INPUT_BYTES", 7)
    with pytest.raises(ValueError, match="batch exceeds"):
        address_batch.prepare_address_batch([("éé", "abcd", None, None, None, None)])


def test_json_batch_empty_and_overridden_prepare_delegate(monkeypatch):
    monkeypatch.setattr(address_batch.address_fast, "_fast_module", lambda: pytest.fail("unexpected module lookup"))
    assert address_batch.prepare_address_batch_json([]) == []

    monkeypatch.setattr(address_batch, "prepare_address_batch", lambda rows: None)
    assert address_batch.prepare_address_batch_json([ROW]) is None

    monkeypatch.setattr(
        address_batch,
        "prepare_address_batch",
        lambda rows: [_result(formatted_address="10 Main St, Boston, MA 02101"), None],
    )
    encoded = address_batch.prepare_address_batch_json([ROW, (None,) * 6])
    assert encoded is not None and encoded[1] is None
    assert '"formatted_address":"10 Main St, Boston, MA 02101"' in encoded[0]


def test_json_batch_falls_back_when_fast_json_symbol_missing(monkeypatch):
    _native(monkeypatch, lambda rows: [_result(city_norm="BOSTON")])
    encoded = address_batch.prepare_address_batch_json([ROW])
    assert encoded is not None and '"city_norm":"BOSTON"' in encoded[0]

    monkeypatch.setattr(address_batch.address_fast, "_fast_module", lambda: None)
    assert address_batch.prepare_address_batch_json([ROW]) is None


def test_json_batch_deduplicates_or_passes_through_and_guards_errors(monkeypatch):
    other = (None, None, "Boston", "MA", "02101", "US")
    calls = []

    def prepare_json(rows):
        calls.append(list(rows))
        return ['{"formatted_address":"10 Main St"}', None]

    monkeypatch.setattr(
        address_batch.address_fast,
        "_fast_module",
        lambda: SimpleNamespace(prepare_address_batch_json=prepare_json),
    )
    deduped_out = address_batch.prepare_address_batch_json([ROW, other], is_deduplicated=True)
    assert deduped_out == ['{"formatted_address":"10 Main St"}', None]
    expanded_out = address_batch.prepare_address_batch_json([ROW, other, ROW], is_deduplicated=False)
    assert expanded_out == ['{"formatted_address":"10 Main St"}', None, '{"formatted_address":"10 Main St"}']
    assert calls == [[ROW, other], [ROW, other]]

    for invalid_output in ([], ["[]"], [123], (None,)):
        monkeypatch.setattr(
            address_batch.address_fast,
            "_fast_module",
            lambda out=invalid_output: SimpleNamespace(prepare_address_batch_json=lambda rows: out),
        )
        assert address_batch.prepare_address_batch_json([ROW]) is None

    def fail_json(rows):
        raise RuntimeError("json failure")

    monkeypatch.setattr(
        address_batch.address_fast,
        "_fast_module",
        lambda: SimpleNamespace(prepare_address_batch_json=fail_json),
    )
    assert address_batch.prepare_address_batch_json([ROW]) is None


def test_format_address_batch_empty_deduplicates_and_matches_python(monkeypatch):
    from process.ext.address_format import render_formatted_address_v2

    monkeypatch.setattr(address_batch.address_fast, "_fast_module", lambda: pytest.fail("unexpected module lookup"))
    assert address_batch.format_address_batch([]) == []

    other = (None, None, "Boston", "MA", "02101", "US")
    calls = []

    def format_native(address_tuples):
        calls.append(list(address_tuples))
        return [(True, "10 Main Street, Boston, MA 02101"), (False, None)]

    monkeypatch.setattr(
        address_batch.address_fast,
        "_fast_module",
        lambda: SimpleNamespace(format_address_batch=format_native),
    )
    deduped = address_batch.format_address_batch([ROW, other], is_deduplicated=True)
    assert deduped == [(True, "10 Main Street, Boston, MA 02101"), (False, None)]
    expanded = address_batch.format_address_batch([ROW, other, ROW], is_deduplicated=False)
    assert expanded == [
        (True, "10 Main Street, Boston, MA 02101"),
        (False, None),
        (True, "10 Main Street, Boston, MA 02101"),
    ]
    assert calls == [[ROW, other], [ROW, other]]

    monkeypatch.undo()
    if address_batch.is_native_available():
        sample_tuples = [
            ("123 main st", "ste 200", "austin", "tx", "78701", "US"),
            ("10 café rd", None, "austin", "tx", "78701", "US"),
            (None, None, None, None, None, None),
        ]
        native_outcomes = address_batch.format_address_batch(sample_tuples)
        assert native_outcomes is not None
        assert native_outcomes[0] == (True, render_formatted_address_v2(*sample_tuples[0]))
        assert native_outcomes[1] == (False, None)
        assert native_outcomes[2] == (True, render_formatted_address_v2(*sample_tuples[2]))


def test_format_address_batch_fallback_and_malformed_guards(monkeypatch):
    _native(monkeypatch, lambda rows: [_result(formatted_address="10 Main Street, Boston, MA 02101"), None])
    fallback_outcomes = address_batch.format_address_batch([ROW, (None,) * 6])
    assert fallback_outcomes == [(True, "10 Main Street, Boston, MA 02101"), (False, None)]

    monkeypatch.setattr(address_batch.address_fast, "_fast_module", lambda: None)
    assert address_batch.format_address_batch([ROW]) is None

    monkeypatch.setattr(address_batch, "prepare_address_batch", lambda rows: None)
    assert address_batch.format_address_batch([ROW]) is None
    monkeypatch.undo()

    for bad_output in ([], [("yes", None)], [(True, 123)], [(True,)], (True,), [(True, "a", "b")]):
        monkeypatch.setattr(
            address_batch.address_fast,
            "_fast_module",
            lambda out=bad_output: SimpleNamespace(format_address_batch=lambda rows: out),
        )
        assert address_batch.format_address_batch([ROW]) is None

    def fail_format(rows):
        raise RuntimeError("format failure")

    monkeypatch.setattr(
        address_batch.address_fast,
        "_fast_module",
        lambda: SimpleNamespace(format_address_batch=fail_format),
    )
    assert address_batch.format_address_batch([ROW]) is None
