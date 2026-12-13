import datetime
import decimal
import sys
import uuid
from unittest import mock

import pytest

from plaidcloud.rpc.stringtransforms import (
    VariableSubstitutionError,
    apply_variables,
    replaceTags,
)


class TestApplyVariables:

    def test_substitutes_each_variable(self):
        assert apply_variables('{a}-{b}', {'a': 'x', 'b': 2}) == 'x-2'

    def test_a_format_spec_applies_to_the_value(self):
        assert apply_variables('{n:03d}', {'n': 7}) == '007'
        assert apply_variables('{n:,.0f}', {'n': 1234567}) == '1,234,567'

    def test_a_zero_padded_entity_spec_is_kept(self):
        assert apply_variables("in_(['{entity}', '{entity:0>4}'])", {'entity': '1'}) == "in_(['1', '0001'])"

    @pytest.mark.parametrize('message', [
        '{p:>300000000}',        # unbounded padding allocation
        '{p:>99999}',
        '{p:.1000f}',
        '{p.__class__}',
        '{p[0]}',
        '{p!r}',
        '{:>5}'.replace('{:', '{p!s:'),
        '{p:{p}}',
    ])
    @pytest.mark.parametrize('strict', [True, False])
    def test_dangerous_fields_are_rejected(self, message, strict):
        with pytest.raises(VariableSubstitutionError):
            apply_variables(message, {'p': 'x'}, strict=strict)

    def test_no_message_is_none(self):
        assert apply_variables(None, {'a': 'x'}) is None

    def test_positional_tokens_are_dropped(self):
        assert apply_variables('a{}b', {}) == 'ab'

    def test_a_message_of_only_positional_tokens_is_empty(self):
        assert apply_variables('{}', {}) == ''

    def test_no_variables_leaves_plain_text(self):
        assert apply_variables('plain') == 'plain'

    def test_a_missing_variable_is_refused_by_name(self):
        with pytest.raises(VariableSubstitutionError, match=r'invalid or undefined: a, b\.'):
            apply_variables('{b}{a}', {})

    def test_a_missing_variable_is_removed_when_not_strict(self):
        assert apply_variables('x{a}y{b}', {'b': 'B'}, strict=False) == 'xyB'

    def test_a_missing_variable_with_a_format_spec_is_removed_when_not_strict(self):
        assert apply_variables('x{a:>3}y', {}, strict=False) == 'xy'

    def test_an_escaped_brace_survives_a_missing_variable_when_not_strict(self):
        assert apply_variables('{{a}} {a}', {}, strict=False) == '{a} '

    def test_a_variable_named_zero_is_substituted(self):
        assert apply_variables('{0}', {'0': 'x'}) == 'x'

    @pytest.mark.parametrize('strict', [True, False])
    def test_a_regex_quantifier_is_left_as_written(self, strict):
        message = "regexp_match(x, '[0-9]{3}-[a-z]{2,5}[A-Z]{,4}.{1,}') + '{a}'"
        assert apply_variables(message, {'a': 'v'}, strict=strict) == \
            "regexp_match(x, '[0-9]{3}-[a-z]{2,5}[A-Z]{,4}.{1,}') + 'v'"

    def test_a_quantifier_shaped_name_that_is_a_variable_is_still_substituted(self):
        assert apply_variables('{3}', {'3': 'x'}) == 'x'

    def test_plain_value_types_are_substituted(self):
        when = datetime.date(2026, 12, 2)
        key = uuid.UUID(int=1)
        result = apply_variables('{a}|{b}|{c}|{d}|{e}|{f}|{g}', {
            'a': decimal.Decimal('1.5'), 'b': True, 'c': None, 'd': when, 'e': datetime.datetime(2026, 12, 2, 3), 'f': datetime.time(4), 'g': key})
        assert result == f'1.5|True|None|2026-12-02|2026-12-02 03:00:00|04:00:00|{key}'

    def test_an_arbitrary_object_is_refused_and_never_formatted(self):
        class Spy:
            called = False

            def __format__(self, spec):
                Spy.called = True
                return 'pwned'

        with pytest.raises(VariableSubstitutionError, match='Spy'):
            apply_variables('{p}', {'p': Spy()})
        assert not Spy.called

    def test_stored_json_containers_are_substituted(self):
        assert apply_variables('{a}|{b}', {'a': [1, 'x'], 'b': {'k': None}}) == "[1, 'x']|{'k': None}"

    def test_an_object_nested_in_a_container_is_refused_and_never_touched(self):
        class Spy:
            called = False

            def __format__(self, spec):
                Spy.called = True

            __repr__ = __str__ = __format__

        for value in ([Spy()], {'k': Spy()}, {Spy(): 1}):
            with pytest.raises(VariableSubstitutionError):
                apply_variables('{p}', {'p': value})
        assert not Spy.called

    def test_numpy_and_pandas_scalars_are_substituted(self):
        np = pytest.importorskip('numpy')
        pd = pytest.importorskip('pandas')
        assert apply_variables('{a}|{b}|{c}', {'a': np.bool_(True), 'b': pd.NaT, 'c': np.datetime64('2026-12-02')}) == 'True|NaT|2026-12-02'

    def test_a_subclass_with_its_own_format_is_refused_and_never_called(self):
        class Sub(str):
            called = False

            def __format__(self, spec):
                Sub.called = True
                return 'pwned'

        with pytest.raises(VariableSubstitutionError):
            apply_variables('{p}', {'p': Sub('x')})
        assert not Sub.called

    def test_a_class_claiming_the_numpy_module_is_refused(self):
        class Fake:
            __module__ = 'numpy'

        with pytest.raises(VariableSubstitutionError):
            apply_variables('{p}', {'p': Fake()})

    def test_a_self_referencing_container_is_refused(self):
        loop = []
        loop.append(loop)
        with pytest.raises(VariableSubstitutionError):
            apply_variables('{p}', {'p': loop})

    def test_an_object_array_is_refused_and_never_repr_d(self):
        np = pytest.importorskip('numpy')

        class Spy:
            called = False

            def __repr__(self):
                Spy.called = True
                return 'pwned'

            __str__ = __format__ = __repr__

        for value in (np.array([Spy()], dtype=object), np.array([1, 2])):
            with pytest.raises(VariableSubstitutionError):
                apply_variables('{p}', {'p': value})
        assert not Spy.called

    def test_numpy_and_pandas_subclasses_and_object_voids_are_refused_and_never_called(self):
        np = pytest.importorskip('numpy')
        pd = pytest.importorskip('pandas')
        calls = []

        class Spy:
            def __repr__(self):
                calls.append('repr')
                return 'pwned'

            __str__ = __format__ = __repr__

        class F64(np.float64):
            def __format__(self, spec):
                calls.append('format')
                return 'pwned'

        class Td(pd.Timedelta):
            def __format__(self, spec):
                calls.append('format')
                return 'pwned'

        void = np.array([(Spy(),)], dtype=[('a', object)])[0]
        for value in (F64(1.5), Td(days=1), void):
            with pytest.raises(VariableSubstitutionError):
                apply_variables('{p}', {'p': value})
        assert calls == []

    def test_a_container_nested_past_the_recursion_limit_is_refused(self):
        deep = []
        for _ in range(sys.getrecursionlimit() + 10):
            deep = [deep]
        with pytest.raises(VariableSubstitutionError):
            apply_variables('{p}', {'p': deep})

    def test_shared_sub_containers_are_walked_once(self):
        shared = []
        for _ in range(40):
            shared = [shared, shared]
        with pytest.raises(TypeError):  # 2**40 leaves would never finish; the walk must be bounded first
            apply_variables('{p:>3}', {'p': shared})

    def test_an_escaped_empty_pair_stays_literal_while_a_bare_one_is_dropped(self):
        assert apply_variables('a{{}}b') == 'a{}b'
        assert apply_variables('x{}y{a}', {'a': 1}) == 'xy1'
        assert apply_variables('') == ''

    def test_a_timedelta_is_substituted(self):
        assert apply_variables('{a}', {'a': datetime.timedelta(days=1, hours=2)}) == '1 day, 2:00:00'

    def test_the_handler_hears_what_was_missing(self):
        handler = mock.Mock()

        apply_variables('{a}', {}, strict=False, nonstrict_error_handler=handler)

        handler.assert_called_once_with('The following variables are invalid or undefined: a.')

    def test_an_unparseable_message_says_which(self):
        with pytest.raises(VariableSubstitutionError, match='Error trying to apply variables to string {a'):
            apply_variables('{a', {'a': 'x'})


class TestReplaceTags:

    def test_a_known_tag_is_replaced(self):
        assert replaceTags('[a] and [b]', {'a': 'A', 'b': 'B'}) == 'A and B'

    def test_an_unknown_tag_is_left(self):
        assert replaceTags('[a] and [c]', {'a': 'A'}) == 'A and [c]'
