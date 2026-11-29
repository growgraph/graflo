"""Data transformation utilities for graph operations.

This module provides utility functions for transforming and standardizing data
in various formats, particularly for graph database operations. It includes
functions for date parsing, string standardization, and data cleaning.

Key Functions:
    - standardize: Standardize string keys and names
    - parse_date_*: Various date parsing functions for different formats
    - cast_ibes_analyst: Parse and standardize analyst names
    - clear_first_level_nones: Clean dictionaries by removing None values
    - parse_multi_item: Parse complex multi-item strings
    - pick_unique_dict: Remove duplicate structures by content hash
    - affix_gated_key: Admit a value only when it carries its marker affixes

Example:
    >>> name = standardize("John. Doe, Smith")
    >>> date = parse_date_standard("2023-01-01")
    >>> analyst = cast_ibes_analyst("ADKINS/NARRA")
"""

import logging
import math
import re
import time
import unicodedata
from collections import defaultdict
from collections.abc import Callable
from datetime import datetime
from functools import lru_cache
from typing import Any, TypeVar

ORDINAL_SUFFIX = ["st", "nd", "rd", "th"]
_CAMEL_TO_SNAKE_STEP1_RE = re.compile(r"(.)([A-Z][a-z]+)")
_CAMEL_TO_SNAKE_STEP2_RE = re.compile(r"([a-z0-9])([A-Z])")
_LEADING_UNDERSCORES_RE = re.compile(r"^_+")
_TRAILING_UNDERSCORES_RE = re.compile(r"_+$")
_LEADING_UPPER_RE = re.compile(r"[A-Z]+")
_PLURAL_S_RE = re.compile(r"s(?![a-z])")

logger = logging.getLogger(__name__)

T = TypeVar("T")


def standardize(k: str) -> str:
    """Standardizes a string key by removing periods and splitting.

    Handles comma and space-separated strings, normalizing their format.

    Args:
        k (str): Input string to be standardized.

    Returns:
        str: Cleaned and standardized string.

    Example:
        >>> standardize("John. Doe, Smith")
        'John,Doe,Smith'
        >>> standardize("John Doe Smith")
        'John,Doe,Smith'
    """
    cleaned = k.translate(str.maketrans({".": ""}))
    # try to split by ", "
    parts = cleaned.split(", ")
    if len(parts) < 2:
        parts = parts[0].split(" ")
    else:
        parts[1] = parts[1].translate(str.maketrans({" ": ""}))
    return ",".join(parts)


def parse_date_standard(input_str: str) -> tuple[int, int, int]:
    """Parse a date string in YYYY-MM-DD format.

    Args:
        input_str (str): Date string in YYYY-MM-DD format.

    Returns:
        tuple: (year, month, day) as integers.

    Example:
        >>> parse_date_standard("2023-01-01")
        (2023, 1, 1)
    """
    dt = datetime.strptime(input_str, "%Y-%m-%d")
    return dt.year, dt.month, dt.day


def parse_date_conf(input_str: str) -> tuple[int, int, int]:
    """Parse a date string in YYYYMMDD format.

    Args:
        input_str (str): Date string in YYYYMMDD format.

    Returns:
        tuple: (year, month, day) as integers.

    Example:
        >>> parse_date_conf("20230101")
        (2023, 1, 1)
    """
    dt = datetime.strptime(input_str, "%Y%m%d")
    return dt.year, dt.month, dt.day


def parse_date_ibes(date0: str | int, time0: str) -> str:
    """Converts IBES date and time to ISO 8601 format datetime.

    Args:
        date0 (str/int): Date in YYYYMMDD format.
        time0 (str): Time in HH:MM:SS format.

    Returns:
        str: Datetime in ISO 8601 format (YYYY-MM-DDTHH:MM:SSZ).

    Example:
        >>> parse_date_ibes(20160126, "9:35:52")
        '2016-01-26T09:35:52Z'
    """
    date0 = str(date0)
    year, month, day = date0[:4], date0[4:6], date0[6:]
    full_datetime = f"{year}-{month}-{day}T{time0}Z"

    return full_datetime


def parse_date_yahoo(date0: str) -> str:
    """Convert Yahoo Finance date to ISO 8601 format.

    Args:
        date0 (str): Date in YYYY-MM-DD format.

    Returns:
        str: Datetime in ISO 8601 format with noon time.

    Example:
        >>> parse_date_yahoo("2023-01-01")
        '2023-01-01T12:00:00Z'
    """
    full_datetime = f"{date0}T12:00:00Z"
    return full_datetime


def round_str(x: str, **kwargs: Any) -> float:
    """Round a string number to specified precision.

    Args:
        x (str): String representation of a number.
        **kwargs: Additional arguments for round() function.

    Returns:
        float: Rounded number.

    Example:
        >>> round_str("3.14159", ndigits=2)
        3.14
    """
    return round(float(x), **kwargs)


def parse_date_standard_to_epoch(input_str: str) -> float:
    """Convert standard date string to Unix epoch timestamp.

    Args:
        input_str (str): Date string in YYYY-MM-DD format.

    Returns:
        float: Unix epoch timestamp.

    Example:
        >>> parse_date_standard_to_epoch("2023-01-01")
        1672531200.0
    """
    dt = datetime.strptime(input_str, "%Y-%m-%d").timetuple()
    timestamp = time.mktime(dt)
    return timestamp


def cast_ibes_analyst(s: str) -> tuple[str, str]:
    """Splits and normalizes analyst name strings.

    Handles various name formats like 'ADKINS/NARRA' or 'ARFSTROM      J'.

    Args:
        s (str): Analyst name string.

    Returns:
        tuple: (last_name, first_initial)

    Examples:
        >>> cast_ibes_analyst('ADKINS/NARRA')
        ('ADKINS', 'N')
        >>> cast_ibes_analyst('ARFSTROM      J')
        ('ARFSTROM', 'J')
    """
    if " " in s or "\t" in s:
        r = s.split()[:2]
        if len(r) < 2:
            return r[0], ""
        else:
            return r[0], r[1][:1]
    else:
        r = s.split("/")
        if s.startswith("/"):
            r = r[1:3]
        else:
            r = r[:2]
        if len(r) < 2:
            return r[0], ""
        else:
            return r[0], r[1][:1]


def parse_date_reference(input_str: str) -> int | str:
    """Extract year from a date reference string.

    Args:
        input_str (str): Date reference string.

    Returns:
        int: Year from the date reference.

    Example:
        >>> parse_date_reference("1923, May 10")
        1923
    """
    return _parse_date_reference(input_str)["year"]


def _parse_date_reference(input_str: str) -> dict[str, int | str]:
    """Parse complex, human-written date references.

    Handles various date formats like:
    - "1923, May 10"
    - "1923, July"
    - "1921, Sept"
    - "1935-36"
    - "1926, December 24th"

    Args:
        input_str (str): Date string in various formats.

    Returns:
        dict: Parsed date information with keys 'year', optional 'month', 'day'.

    Example:
        >>> _parse_date_reference("1923, May 10")
        {'year': 1923, 'month': 5, 'day': 10}
    """
    if "," in input_str:
        if len(input_str.split(" ")) == 3:
            if input_str[-2:] in ORDINAL_SUFFIX:
                input_str = input_str[:-2]
            try:
                dt = datetime.strptime(input_str, "%Y, %B %d")
                return {"year": dt.year, "month": dt.month, "day": dt.day}
            except:
                try:
                    aux = input_str.split(" ")
                    input_str = " ".join([aux[0]] + [aux[1][:3]] + [aux[2]])
                    dt = datetime.strptime(input_str, "%Y, %b %d")
                    return {"year": dt.year, "month": dt.month, "day": dt.day}
                except:
                    return {"year": input_str}
        else:
            try:
                dt = datetime.strptime(input_str, "%Y, %B")
                return {"year": dt.year, "month": dt.month}
            except:
                try:
                    aux = input_str.split(" ")
                    input_str = " ".join([aux[0]] + [aux[1][:3]])
                    dt = datetime.strptime(input_str, "%Y, %b")
                    return {"year": dt.year, "month": dt.month}
                except:
                    return {"year": input_str}
    else:
        try:
            dt = datetime.strptime(input_str[:4], "%Y")
            return {"year": dt.year}
        except:
            return {"year": input_str}


def try_int(x: Any) -> Any:
    """Attempt to convert a value to integer.

    Args:
        x: Value to convert.

    Returns:
        int or original value: Integer if conversion successful, original value otherwise.

    Example:
        >>> try_int("123")
        123
        >>> try_int("abc")
        'abc'
    """
    try:
        x = int(x)
        return x
    except:
        return x


def clear_first_level_nones(
    docs: list[dict], keys_keep_nones: list | None = None
) -> list[dict]:
    """Removes None values from dictionaries, with optional key exceptions.

    Args:
        docs (list): List of dictionaries to clean.
        keys_keep_nones (list, optional): Keys to keep even if their value is None.

    Returns:
        list: Cleaned list of dictionaries.

    Example:
        >>> docs = [{"a": 1, "b": None}, {"a": None, "b": 2}]
        >>> clear_first_level_nones(docs, keys_keep_nones=["a"])
        [{"a": 1}, {"a": None, "b": 2}]
    """
    if keys_keep_nones is not None:
        docs = [
            {k: v for k, v in tdict.items() if v or k in keys_keep_nones}
            for tdict in docs
        ]
    return docs


def parse_multi_item(s: str, mapper: dict, direct: list) -> defaultdict[str, list]:
    """Parses complex multi-item strings into structured data.

    Supports parsing strings with quoted or bracketed items.

    Args:
        s (str): Input string to parse.
        mapper (dict): Mapping of input keys to output keys.
        direct (list): Direct keys to extract.

    Returns:
        defaultdict: Parsed items with lists as values.

    Example:
        Parsing ``'[name: John, age: 30] [name: Jane, age: 25]'`` with
        ``mapper={"name": "full_name"}`` and ``direct=["age"]`` produces grouped
        lists under each mapped key.
    """
    if "'" in s:
        items_str = re.findall(r"\"(.*?)\"", s) + re.findall(r"\'(.*?)\'", s)
    else:
        # remove brackets
        items_str = re.findall(r"\[([^]]+)", s)[0].split()
    r: defaultdict[str, list] = defaultdict(list)
    for item in items_str:
        doc0 = [ss.strip().split(":") for ss in item.split(",")]
        if all(len(x) == 2 for x in doc0):
            doc0_dict = dict(doc0)
            for n_init, n_final in mapper.items():
                try:
                    r[n_final] += [doc0_dict[n_init]]
                except KeyError:
                    r[n_final] += [None]

            for n_final in direct:
                # Use field.name for dictionary keys (JSON serialization requires strings)
                # Handle both Field objects and strings for backward compatibility
                key = n_final.name if hasattr(n_final, "name") else str(n_final)
                try:
                    r[key] += [doc0_dict[key]]
                except KeyError:
                    r[key] += [None]
        else:
            for key, value in zip(direct, doc0):
                # Use field.name for dictionary keys (JSON serialization requires strings)
                # Handle both Field objects and strings for backward compatibility
                key_str = key.name if hasattr(key, "name") else str(key)
                r[key_str] += [value]

    return r


def pick_unique_dict(docs: list[T]) -> list[T]:
    """Remove duplicate structures from a list by content hash.

    Uses a hash-based approach that handles nested dicts, lists/tuples,
    datetime objects, and Decimal types. Preserves original objects and
    insertion order. Works for vertex dicts and edge triples alike.

    Args:
        docs: List of structures to deduplicate.

    Returns:
        List of unique structures (preserving original objects).

    Example:
        >>> docs = [{"a": 1}, {"a": 1}, {"b": 2}]
        >>> pick_unique_dict(docs)
        [{"a": 1}, {"b": 2}]
    """
    from datetime import date, datetime, time
    from decimal import Decimal

    def make_hashable(obj):
        """Convert an object to a hashable representation.

        Handles nested structures, datetime objects, and Decimal types.

        Args:
            obj: Object to make hashable

        Returns:
            Hashable representation of the object
        """
        if isinstance(obj, dict):
            # Sort items by key for consistent hashing
            return tuple(sorted((k, make_hashable(v)) for k, v in obj.items()))
        elif isinstance(obj, (list, tuple)):
            return tuple(make_hashable(item) for item in obj)
        elif isinstance(obj, (datetime, date, time)):
            # Convert to ISO format string for hashing
            return ("__datetime__", obj.isoformat())
        elif isinstance(obj, Decimal):
            # Convert to string representation to preserve precision
            return ("__decimal__", str(obj))
        elif isinstance(obj, set):
            # Convert set to sorted tuple for consistent hashing
            return tuple(sorted(make_hashable(item) for item in obj))
        elif isinstance(obj, float) and math.isnan(obj):
            # NaN != NaN, so two NaN-carrying docs would never compare equal —
            # except by accident of object identity (the np.nan singleton),
            # which a pickle round-trip (worker processes) silently breaks.
            # Normalize to a marker so dedup follows value semantics.
            return ("__nan__",)
        else:
            # Primitive types (int, float, str, bool, None) are already hashable
            return obj

    # Use a dict to preserve insertion order and original objects
    seen: dict = {}
    for doc in docs:
        # Create hashable representation
        hashable_repr = make_hashable(doc)
        # Use hashable representation as key, original doc as value
        if hashable_repr not in seen:
            seen[hashable_repr] = doc

    # Return list of unique documents (preserving original objects)
    return list(seen.values())


def split_keep_part(s: str, sep="/", keep=-1) -> str:
    """Split a string and keep specified parts.

    Args:
        s (str): String to split.
        sep (str): Separator to split on.
        keep (int or list): Index or indices to keep.

    Returns:
        str: Joined string of kept parts.

    Example:
        >>> split_keep_part("a/b/c", keep=0)
        'a'
        >>> split_keep_part("a/b/c", keep=[0, 2])
        'a/c'
    """
    if isinstance(keep, list):
        items = s.split(sep)
        return sep.join(items[k] for k in keep)
    else:
        return s.split(sep)[keep]


@lru_cache(maxsize=32768)
def remove_prefix(s: str, prefix: str) -> str:
    """Remove a prefix from a string key when present."""
    return s.removeprefix(prefix)


@lru_cache(maxsize=32768)
def remove_suffix(s: str, suffix: str) -> str:
    """Remove a suffix from a string key when present."""
    return s.removesuffix(suffix)


@lru_cache(maxsize=32768)
def camel_to_snake(s: str) -> str:
    """Convert camelCase/PascalCase names to snake_case."""
    if not s:
        return s
    step1 = _CAMEL_TO_SNAKE_STEP1_RE.sub(r"\1_\2", s)
    step2 = _CAMEL_TO_SNAKE_STEP2_RE.sub(r"\1_\2", step1)
    return step2.lower()


def _lower_leading_run(word: str) -> str:
    """Lowercase a word's leading capitals: ``HTTPServer`` -> ``httpServer``.

    The last capital of a run is kept when a lowercase letter follows it, since
    it starts the next word, unless that letter is a lone ``s``, the acronym's
    plural (``IDs`` -> ``ids``).
    """
    run = _LEADING_UPPER_RE.match(word)
    if run is None:
        return word
    end = run.end()
    if (
        end > 1
        and end < len(word)
        and word[end].islower()
        and not _PLURAL_S_RE.match(word, end)
    ):
        end -= 1
    return word[:end].lower() + word[end:]


@lru_cache(maxsize=32768)
def snake_to_camel(s: str, upper_first: bool = False) -> str:
    """Convert snake_case names to camelCase or PascalCase.

    Idempotent, and casing inside a part is kept, so names already in camelCase
    pass through: ``customerID`` stays ``customerID``. An all-caps part of a
    multi-part name is read as a word (``USER_ID`` -> ``userId``). Leading and
    trailing underscores are kept.
    """
    if not s:
        return s
    leading = _LEADING_UNDERSCORES_RE.match(s)
    trailing = _TRAILING_UNDERSCORES_RE.search(s)
    leading_part = leading.group(0) if leading else ""
    trailing_part = trailing.group(0) if trailing else ""

    parts = [part for part in s.split("_") if part]
    if not parts:
        return s
    if len(parts) > 1:
        parts = [part.lower() if part.isupper() else part for part in parts]

    head = parts[0]
    head = head[:1].upper() + head[1:] if upper_first else _lower_leading_run(head)
    tail = "".join(part[:1].upper() + part[1:] for part in parts[1:])
    return f"{leading_part}{head}{tail}{trailing_part}"


def gated_normalized_key(
    gate: str | None,
    value: str | None,
    *,
    prefix: str = "",
    strip_prefix: str | None = None,
    casefold: bool = True,
    strip_chars: str | None = None,
) -> str | None:
    """Return the normalized *value* when *gate* starts with *prefix*, else ``None``.

    Designed for conditional entity equivalence: emit a shared match key only
    for records that participate in it. ``None`` is treated as an empty value
    by identity digests, so an identity-funnel branch listing the output field
    is skipped and the record falls through to its side-local branch.

    An empty *prefix* makes the gate always pass, which lets the other side of
    an equivalence reuse the same function (and thus the same normal form)
    unconditionally.

    Args:
        gate: Field deciding participation (e.g. ``u_number``).
        value: Raw key material to normalize.
        prefix: Required prefix of *gate*; ``""`` (the default) always passes.
        strip_prefix: Prefix removed from *value* when present.
        casefold: Casefold the normalized value.
        strip_chars: Characters stripped from both ends of *value*
            (``None`` strips whitespace).

    Returns:
        The normalized key, or ``None`` when *gate* or *value* is missing or
        the gate does not match.
    """
    if value is None or gate is None:
        return None
    if not str(gate).startswith(prefix):
        return None
    return normalized_key(
        value, strip_prefix=strip_prefix, casefold=casefold, strip_chars=strip_chars
    )


def normalized_key(
    value: str | None,
    *,
    strip_prefix: str | None = None,
    casefold: bool = True,
    strip_chars: str | None = None,
) -> str | None:
    """Return *value* in the normal form :func:`gated_normalized_key` emits, ungated.

    The single-input derivation for a derived identity branch every record of a
    source takes part in: aligning ``Acme`` from one side with `` ACME `` from
    the other needs a shared normal form, not a gate. Sharing the normal form
    with :func:`gated_normalized_key` means a gated source and an ungated one
    derive the same key from the same raw value.

    Args:
        value: Raw key material to normalize.
        strip_prefix: Prefix removed from *value* when present.
        casefold: Casefold the normalized value.
        strip_chars: Characters stripped from both ends of *value*
            (``None`` strips whitespace).

    Returns:
        The normalized key, or ``None`` when *value* is missing or empty once
        normalized.
    """
    if value is None:
        return None
    key = str(value).strip(strip_chars)
    if strip_prefix:
        key = key.removeprefix(strip_prefix)
    if casefold:
        key = key.casefold()
    return key or None


def normalize_label(value: object | None) -> str | None:
    """Return *value* in label normal form, for matching names written differently.

    NFKC, casefolded, every punctuation mark and underscore read as a space,
    whitespace collapsed: ``" PUMP-x1! "`` and ``"Pump X1"`` both give
    ``"pump x1"``. Usable as a transform that fills a normalised label field,
    and applied to the query side by :func:`graflo.hq.lookup.lookup_candidates`.

    Returns:
        The normal form, or ``None`` when *value* is missing or holds no word.
    """
    if value is None:
        return None
    text = unicodedata.normalize("NFKC", str(value)).casefold()
    text = " ".join(re.sub(r"[^\w\s]|_", " ", text).split())
    return text or None


#: Scalar normalizers a field's ``match.normalizer`` names, by versioned name. A
#: name never changes meaning: a new behaviour is a new name, and since a derived
#: identity digests its normalizer's name, a new name gives new ids. Words are
#: whitespace-separated after ``label_v1``, so a script written without spaces
#: gives one word per run of letters.
NORMALIZERS: dict[str, Callable[[object | None], str | None]] = {
    "label_v1": normalize_label,
}


def affix_gated_key(
    value: str | None,
    *,
    prefix: str = "",
    suffix: str = "",
    casefold: bool = True,
    strip_chars: str | None = None,
) -> str | None:
    """Return *value* stripped of its marker affixes, or ``None`` if unmarked.

    The affixes are the admission test, not a best-effort cleanup: a value
    carrying them is stripped and accepted as canonical key material, and a
    value missing either one yields ``None``. Contrast
    :func:`gated_normalized_key`, which gates on a *sibling* field and whose
    ``strip_prefix`` is a silent no-op when absent — there, marked and unmarked
    values normalize to the same key and fuse.

    Both affixes are required when given: a marker can be a prefix (``ext_``), a
    suffix (``-legacy``), or the pair that brackets a key. Each defaults to
    ``""``, which every string carries, so naming one leaves the other
    unconstrained and naming neither admits everything while stripping nothing —
    the convention that lets a source participating unconditionally reuse the
    same function, and thus the same normal form, as one that is filtered.

    ``None`` is a fall-through, not a drop. It is an empty value to identity
    digests, so an identity-funnel branch listing the output field is skipped
    and the record lands on its side-local branch — still ingested, just not
    into the cross-source cluster.

    The marker test is case-sensitive even when *casefold* is set: casefolding
    applies to the surviving key, after the affixes have been removed.

    Args:
        value: Raw key material, expected to carry the affixes.
        prefix: Leading marker admitting *value*; removed from it.
        suffix: Trailing marker admitting *value*; removed from it.
        casefold: Casefold the surviving key.
        strip_chars: Characters stripped from both ends of *value* before the
            affixes are tested (``None`` strips whitespace).

    Returns:
        The normalized key, or ``None`` when *value* is missing, lacks either
        affix, or is empty once both are removed.
    """
    if value is None:
        return None
    key = str(value).strip(strip_chars)
    if not (key.startswith(prefix) and key.endswith(suffix)):
        return None
    # Overlapping affixes both "match" a short value without bracketing it:
    # ``"ABCX"`` starts with ``"ABC"`` and ends with ``"BCX"``, and removing
    # both would consume characters twice.
    if len(prefix) + len(suffix) > len(key):
        return None
    key = key[len(prefix) : len(key) - len(suffix)]
    if casefold:
        key = key.casefold()
    return key or None


def tagged_key(value: object, *, tag: str | None, sep: str = ":") -> str | None:
    """Namespace a side-local key: tag ``"a"`` turns ``"f2"`` into ``"a:f2"``.

    ``None``/empty *value* returns ``None``, which is an empty value to
    identity digests — the funnel branch listing the output field is skipped.
    Disambiguation is resource knowledge: each resource tags its own local
    keys, so a class-level fallback identity stays side-agnostic while
    cross-resource collisions become impossible. Normalization beyond a
    whitespace strip is a separate concern — compose another transform step.

    An empty *tag* (``""`` or ``None``) is the neutral element: the key is
    returned as-is, with no separator. That is for values already unique
    across every source of the class — a UUID, an IRI, an id the source itself
    prefixes — where a namespace would only be noise.

    Args:
        value: The side-local key material.
        tag: Namespace prefix identifying the resource/side; empty for none.
        sep: Separator between *tag* and the key.

    Returns:
        ``f"{tag}{sep}{key}"`` (or bare ``key`` under an empty tag), or
        ``None`` when *value* is missing or empty.
    """
    if value is None:
        return None
    key = str(value).strip()
    if not key:
        return None
    return f"{tag}{sep}{key}" if tag else key


def coalesce_fields(doc: dict[str, Any], *, fields: list[str]) -> Any:
    """First non-empty value among *fields* on *doc*, or ``None``.

    Called with ``strategy: all``, so it reads the whole observation and a
    field absent from the document is skipped rather than failing the step.

    Args:
        doc: The merged observation.
        fields: Field names, in priority order.

    Returns:
        The first present, non-empty value, or ``None`` when there is none.
    """
    for field in fields:
        value = doc.get(field)
        if value is None:
            continue
        if isinstance(value, str) and not value.strip():
            continue
        return value
    return None
