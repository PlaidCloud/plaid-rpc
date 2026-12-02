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

    Driver-table rows carry numpy/pandas scalars (np.bool_, np.datetime64, pd.NaT, pd.NA ...). They are library
    types with a fixed __format__; a value of those types can only exist if the package is already imported, so
    checking sys.modules imports nothing and cannot be spoofed by a class that merely claims a module name.
    Arrays, Series and object-dtype scalars are not scalars and stay refused.
    """
    kind = type(value)
    if kind in _PLAIN_VALUE_TYPES:
        return True
    if kind in (list, tuple):
        return all(_is_plain(v) for v in value)
    if kind is dict:
        return all(_is_plain(k) and _is_plain(v) for k, v in value.items())
    np = sys.modules.get('numpy')
    if np is not None and isinstance(value, np.generic):
        return not isinstance(value, np.object_)
    pd = sys.modules.get('pandas')
    return pd is not None and (isinstance(value, (pd.Timestamp, pd.Timedelta)) or value is pd.NaT or value is pd.NA)


def apply_variables(message: str | None, variables: dict[str, Any] | None = None, strict: bool = True,
                    nonstrict_error_handler: Callable[[str], Any] | None = None) -> str | None:
    """
    Apply our variable substitution logic, used everywhere throughout analyze.
    It basically works like str.format(), but it raises specific errors

    Args:
        message (str): message with variables to be inserted.
        variables (dict): variables to use for replacement
        strict (bool): If true, error on missing keys. If false, replace missing keys with empty string.
        nonstrict_error_handler (function(str)): function to handle a warning in the case of missing keys. Should take an error_message as an argument.

    Returns:
        (str): the message with the values of variables inserted.
    """
    variables = variables or {}
    if message is None:
        return None

    # No position tokens allowed
    message = message.replace('{}', '')

    if not message:
        return message

    try:
        fields = [col for col in string.Formatter().parse(message) if col[1] is not None]
    except ValueError as e:
        raise VariableSubstitutionError(f'Error trying to apply variables to string {message}: {e!s}') from e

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

    # str.format would call an arbitrary object's __format__ and treats a variable named '0' as positional.
    # Number covers int, float, Decimal, bool; UUID is what DB rows carry.
    for name in text_keys:
        value = variables.get(name)
        try:
            plain = _is_plain(value)
        except RecursionError:  # self-referencing or absurdly deep container
            plain = False
        if not plain:
            raise VariableSubstitutionError(f'Variable {name} has a {type(value).__name__} value; only plain values can be substituted.')

    # A missing variable (non-strict) is replaced with an empty string.
    return ''.join(
        literal + ('' if name is None or name not in variables else format(variables[name], spec or ''))
        for literal, name, spec, _ in string.Formatter().parse(message)
    )
