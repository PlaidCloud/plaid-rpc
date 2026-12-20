"""The `{variable}` substitution PlaidCloud applies to a workflow's text.

Here rather than in plaidcloud-utilities so that a service which only
substitutes variables need not install pandas to do it; plaidcloud-utilities
re-exports both functions from its own `stringtransforms`.
"""

import datetime
import decimal
import fractions
import re
import string
import sys
import uuid
from collections.abc import Callable
from typing import Any

__author__ = "Paul Morel"
__copyright__ = "© Copyright 2009-2020, Tartan Solutions, Inc"
__credits__ = ["Paul Morel"]
__license__ = "Apache 2.0"
__maintainer__ = "Paul Morel"
__email__ = "paul.morel@tartansolutions.com"


_QUANTIFIER = re.compile(r'\d+(,\d*)?|,\d+')


class VariableSubstitutionError(Exception):
    """A template that names an undefined variable, or cannot be parsed.

    An `Exception` subclass, so code that caught the bare `Exception` this used
    to be still catches it.
    """


def replaceTags(value: str, data_record: dict[str, str]) -> str:
    """
    As efficiently as possible, replace tags in input string with corresponding values in
    data_record dictionary.

    The idea is to iterate through all of the elements of the data_record, and replace each
    instance of a bracketed key in the input string with the associated value indicated by
    the data record.

    This function will be used a lot, so it's important to make it as efficient as possible.

    Args:
        value (str): The string with tags to replace
        data_record (dict): A dict containing the tags to replace, and what to replace them with

    Returns:
        str: `value` with the tags replaced

    Examples:
        >>> data_record = {"a": "AAA", "b": "BBB"}
        >>> input_value = "aye [a] and bee [b]"
        >>> replaceTags(input_value, data_record)
        'aye AAA and bee BBB'
    """

    prog = re.compile(r"\[([a-zA-Z_][a-zA-Z0-9_\(\)]*)\]")
    matches = prog.finditer(value)

    for match in matches:
        if match.group(1) in data_record:
            value = value.replace(match.group(0), data_record[match.group(1)])

    return value


# Exact types only: a subclass can override __format__/__repr__.
_PLAIN_VALUE_TYPES = frozenset((
    str, int, float, bool, complex, decimal.Decimal, fractions.Fraction, datetime.date, datetime.datetime,
    datetime.time, datetime.timedelta, uuid.UUID, type(None),
))


def _is_plain(value: Any) -> bool:
    """Stored variables may be JSON lists/dicts, so containers are plain when everything inside is.

    Driver-table rows carry numpy/pandas scalars (np.bool_, np.datetime64, pd.NaT, pd.NA ...). Only the library's own
    scalar types are accepted, matched exactly like the builtins: a subclass, an np.void (which can hold objects)
    and an object scalar are refused. Looking the packages up in sys.modules imports nothing; a value of their
    types can only exist once they are imported.
    """
    try:
        return _plain(value, set(), set())
    except RecursionError:  # absurdly deep container
        return False


def _plain(value: Any, checked: set[int], open_: set[int]) -> bool:
    kind = type(value)
    if kind in _PLAIN_VALUE_TYPES:
        return True
    if kind in (list, tuple, dict):
        # checked bounds a walk over shared sub-containers; open_ refuses a container that contains itself.
        if id(value) in checked:
            return True
        if id(value) in open_:
            return False
        open_.add(id(value))
        items = [x for pair in value.items() for x in pair] if kind is dict else value
        plain = all(_plain(v, checked, open_) for v in items)
        open_.discard(id(value))
        checked.add(id(value))
        return plain
    np = sys.modules.get('numpy')
    if np is not None and issubclass(kind, np.generic):
        return getattr(np, kind.__name__, None) is kind and kind not in (np.object_, np.void)
    pd = sys.modules.get('pandas')
    return pd is not None and kind in (pd.Timestamp, pd.Timedelta, type(pd.NaT), type(pd.NA))


def apply_variables(message: str | None, variables: dict[str, Any] | None = None, strict: bool = True,
                    nonstrict_error_handler: Callable[[str], Any] | None = None) -> str | None:
    """
    Apply our variable substitution logic, used everywhere throughout analyze.
    It basically works like str.format(), but it raises specific errors. It formats each field itself rather than
    calling str.format: that would call an arbitrary object's __format__, and it reads a variable named '0' as
    positional. Only plain values (see _is_plain) can be substituted.

    Args:
        message (str): message with variables to be inserted.
        variables (dict): variables to use for replacement
        strict (bool): If true, error on missing keys. If false, replace missing keys with empty string.
            Either way, a field named like a regex quantifier ({3}, {2,5}, {,4}) is left as written rather than reported
            as an undefined variable, but only when variables has no such name and the field has no format spec and no
            conversion ({3:>5} and {3!r} are still fields). If variables has that name, it is substituted.
        nonstrict_error_handler (function(str)): function to handle a warning in the case of missing keys. Should take an error_message as an argument.

    Returns:
        (str): the message with the values of variables inserted.
    """
    variables = variables or {}
    if message is None:
        return None

    if not message:
        return message

    try:
        parsed = list(string.Formatter().parse(message))
    except ValueError as e:
        raise VariableSubstitutionError(f'Error trying to apply variables to string {message}: {e!s}') from e
    # A bare {} (no name, spec or conversion) is a position token: it is dropped, never substituted. Matching the
    # parsed field rather than the text keeps an escaped {{}} (a literal "{}") intact.
    parsed = [(literal, None if (name, spec, conversion) == ('', '', None) else name, spec, conversion)
              for literal, name, spec, conversion in parsed]
    # A regex quantifier ({3}, {2,5}, {,4}) that names no variable is text: written back as it stands.
    parsed = [(literal + f'{{{name}}}', None, '', None)
              if name is not None and not spec and conversion is None and name not in variables
              and _QUANTIFIER.fullmatch(name) else (literal, name, spec, conversion)
              for literal, name, spec, conversion in parsed]
    fields = [col for col in parsed if col[1] is not None]

    # A width or precision of 4+ digits ({p:>300000000}) can allocate unbounded memory, and a conversion or
    # attribute/index lookup ({p.__class__}, {p[0]}) can reach into the substituted objects. Ordinary specs
    # such as {entity:0>4} or {n:,.0f} stay allowed.
    for _, name, spec, conversion in fields:
        if conversion or '.' in name or '[' in name or (spec and ('{' in spec or re.search(r'\d{4}', spec))):
            raise VariableSubstitutionError(
                f'Variable not allowed: conversions, attribute or index lookups, nested fields and widths '
                f'over 999 are rejected: {{{name}{"!" + conversion if conversion else ""}{":" + spec if spec else ""}}}'
            )
    text_keys = {name for _, name, _, _ in fields}

    bad_keys = [k for k in text_keys if k not in variables]
    if bad_keys:
        bad_string = ", ".join(sorted(bad_keys))
        error_message = f'The following variables are invalid or undefined: {bad_string}.'
        if strict:
            raise VariableSubstitutionError(error_message)
        if nonstrict_error_handler:
            nonstrict_error_handler(error_message)

    for name in text_keys:
        value = variables.get(name)
        if not _is_plain(value):
            raise VariableSubstitutionError(f'Variable {name} has a {type(value).__name__} value; only plain values can be substituted.')

    return ''.join(
        literal + ('' if name is None or name not in variables else format(variables[name], spec or ''))
        for literal, name, spec, _ in parsed
    )
