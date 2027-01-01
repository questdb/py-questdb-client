# See: dataframe.md for technical overview.

from decimal import Decimal
import sys
import uuid as _uuid

from cpython.bytes cimport PyBytes_AsString
from .mpdecimal_compat cimport decimal_pyobj_to_binary

# `decimal_pyobj_to_binary` reinterprets a Decimal's memory with the struct
# layout of CPython's `_decimal` accelerator, without checking that it is
# looking at one. Reading any other interpreter's Decimal that way is
# undefined behaviour, so the layout has to be established first.
#
# The interpreter is checked as well as the module. `Decimal is
# _decimal.Decimal` only says that the `decimal` module is backed by
# something named `_decimal`, which is true on other interpreters that ship
# their own `_decimal` under the same name and a different shape -- so on
# its own it admits exactly the case it is meant to exclude.
cdef str _PY_IMPL_NAME = sys.implementation.name
cdef bint _DECIMAL_IS_C
if _PY_IMPL_NAME == 'cpython':
    try:
        import _decimal as _decimal_accel
        _DECIMAL_IS_C = Decimal is getattr(_decimal_accel, 'Decimal', None)
    except ImportError:
        _DECIMAL_IS_C = False
else:
    _DECIMAL_IS_C = False


# The type object behind `decimal.Decimal`, for reading an object's real
# type through `Py_TYPE` rather than its `__class__`.
cdef PyTypeObject* _DECIMAL_C_TYPE = <PyTypeObject*><PyObject*>Decimal


cdef inline bint _is_decimal(object value) noexcept:
    """Whether `value` really is a `decimal.Decimal`.

    `isinstance` asks the object for its `__class__`, which any object
    can set to whatever it likes, and `decimal_pyobj_to_binary` goes on
    to read the object's raw memory with CPython's `Decimal` struct
    layout: it takes `mpd.len` limbs from the `mpd.data` pointer it
    finds there. An object that merely claims to be a `Decimal` sends it
    walking unrelated heap memory, which reaches the wire as a bogus
    value or takes the interpreter down with a segfault. `Py_TYPE` is
    the object's real type and nothing can forge it.

    A genuine `Decimal` subclass still passes. A subclass lays its own
    fields after the base struct, so the fields read here stay at the
    offsets the layout expects.
    """
    return PyObject_TypeCheck(value, _DECIMAL_C_TYPE)


# Auto-flush settings.
# The individual `interval`, `row_count` and `byte_count`
# settings are set to `-1` when disabled.
# If `.enabled`, then at least one of the settings are `!= -1`.
cdef struct auto_flush_mode_t:
    bint enabled
    int64_t interval  
    int64_t row_count
    int64_t byte_count


cdef struct auto_flush_t:
    # The sender's own `_impl` field, not a copy of what was in it. A
    # frame's plan build and its cells run the caller's Python, and a
    # `close()` arriving from there frees the sender and leaves the
    # field NULL -- which the auto-flush below already reads as "no
    # sender, nothing to flush". A copy taken before the run would
    # instead be a freed pointer handed to `line_sender_flush`.
    line_sender** sender_slot
    auto_flush_mode_t mode
    int64_t* last_flush_ms


cdef auto_flush_t auto_flush_blank() noexcept nogil:
    cdef auto_flush_t af
    af.sender_slot = NULL
    af.mode.enabled = False
    af.mode.interval = -1
    af.mode.row_count = -1
    af.mode.byte_count = -1
    af.last_flush_ms = NULL
    return af

cdef bint should_auto_flush(
            const auto_flush_mode_t* af_mode,
            line_sender_buffer* ls_buf,
            int64_t last_flush_ms):
    if not af_mode.enabled:
        return False

    # Check `auto_flush_rows` breach.
    if (af_mode.row_count != -1) and \
        (<int64_t>line_sender_buffer_row_count(ls_buf) >= af_mode.row_count):
        return True

    # Check `auto_flush_bytes` breach.
    if (af_mode.byte_count != -1) and \
        (<int64_t>line_sender_buffer_size(ls_buf) >= af_mode.byte_count):
        return True

    # Check for interval breach.
    if (af_mode.interval != -1) and \
        (((line_sender_now_micros() / 1000) - last_flush_ms) >= af_mode.interval):
        return True

    return False

cdef inline uint32_t bswap32(uint32_t value) noexcept:
    return (((value & 0xFF000000u) >> 24u) |
      ((value & 0x00FF0000u) >>  8u) |
      ((value & 0x0000FF00u) <<  8u) |
      ((value & 0x000000FFu) << 24u))

cdef inline uint64_t bswap64(uint64_t value) noexcept:
    return (((value & 0xFF00000000000000u) >> 56u) |
      ((value & 0x00FF000000000000u) >> 40u) |
      ((value & 0x0000FF0000000000u) >> 24u) |
      ((value & 0x000000FF00000000u) >>  8u) |
      ((value & 0x00000000FF000000u) <<  8u) |
      ((value & 0x0000000000FF0000u) << 24u) |
      ((value & 0x000000000000FF00u) << 40u) |
      ((value & 0x00000000000000FFu) << 56u))

# Bound once at import. The test below runs per cell in the DataFrame
# IPV4 builder and per column value in `Buffer.row`, where reaching
# through the module for each of the two classes is the whole cost.
cdef object _IPV4_ADDRESS = ipaddress.IPv4Address
cdef object _IPV4_INTERFACE = ipaddress.IPv4Interface
cdef object _IPV6_ADDRESS = ipaddress.IPv6Address
cdef object _UUID = _uuid.UUID

# `int.to_bytes`, unbound so a subclass cannot narrow the result. The
# row path uses it per UUID cell, where reaching through `int` for it
# each time is the whole cost.
cdef object _INT_TO_BYTES = int.to_bytes


# Why an `IPv4Interface` is refused, worded once for the three places
# that refuse one. `IPv4Interface` subclasses `IPv4Address`, so any
# message listing the accepted types reads as a contradiction on its
# own: it names the parent of the thing it has just turned away, and
# says nothing about the prefix that is the actual reason. Each caller
# adds the remedy its own shape calls for.
cdef str _IPV4_INTERFACE_REASON = (
    'ipaddress.IPv4Interface carries a network prefix, which a QuestDB '
    'IPV4 column has nowhere to keep.')


cdef str _ipv4_interface_df_message(object df_col_name):
    """The DataFrame-path refusal for an ``IPv4Interface`` cell, naming
    a remedy that works on a whole column."""
    return (
        _IPV4_INTERFACE_REASON
        + f' Pass the addresses instead, e.g. df[{df_col_name!r}] = '
        + f'df[{df_col_name!r}].map(lambda value: value.ip).')


cdef inline bint _is_ipv4_address(object value):
    """``IPv4Interface`` subclasses ``IPv4Address`` but carries a network
    prefix that QuestDB's IPV4 column has nowhere to keep, so it is not
    accepted as an address. Every other subclass is."""
    # An exact `IPv4Address` is the overwhelmingly common cell and
    # settles both questions at once: it is an address, and it is not
    # the interface subclass.
    if type(value) is _IPV4_ADDRESS:
        return True
    return (isinstance(value, _IPV4_ADDRESS)
            and not isinstance(value, _IPV4_INTERFACE))


cdef struct col_chunks_t:
    size_t n_chunks
    ArrowArray* chunks  # We calloc `n_chunks + 1` of these.


cdef struct col_cursor_t:
    ArrowArray* chunk  # Current chunk.
    size_t chunk_index
    size_t offset  # i.e. the element index (not byte offset)
    bint dictionary_large_offsets


cdef enum col_target_t:
    col_target_skip = 0
    col_target_table = 1
    col_target_symbol = 2
    col_target_column_bool = 3
    col_target_column_i64 = 4
    col_target_column_f64 = 5
    col_target_column_str = 6
    col_target_column_ts = 7
    col_target_column_arr_f64 = 8
    col_target_column_decimal = 9
    col_target_at = 10
    # Narrow numeric targets used by the column-QWP path only. Each
    # maps to a dedicated wire type (BYTE / SHORT / INT / FLOAT)
    # instead of widening to LONG / DOUBLE. Selected by
    # `_FIELD_TARGETS_QWP`, which puts these ahead of the wide
    # targets so the resolver picks them for Arrow narrow sources;
    # row-ILP uses `_FIELD_TARGETS_ROW`, which does not list them.
    col_target_column_i8 = 11
    col_target_column_i16 = 12
    col_target_column_i32 = 13
    col_target_column_f32 = 14
    col_target_column_uuid = 15
    # Reserved. No source resolves to it: LONG256 on the Arrow columnar
    # path is claimed by field metadata or `schema_overrides` and goes
    # out through `col_target_column_arrow`, and on the NumPy planner a
    # `long256` round-trip claim rides on `col_target_column_i64` with a
    # `qwp_numpy_s32` override. Re-listing it means giving it an entry in
    # `_TARGET_TO_SOURCES` as well, which is otherwise indexed unguarded.
    col_target_column_long256 = 16
    col_target_column_ipv4 = 17
    col_target_column_binary = 18
    # Generic Arrow field passthrough to the Rust importer; column-QWP only.
    col_target_column_arrow = 19


# The version stamped into `df.attrs['questdb']` by the egress and
# required by the two ingest-side readers. Bump it only when the claim
# vocabulary changes in a way an older client would misread.
cdef int _ROUNDTRIP_META_VERSION = 1


cdef object _plain_mapping(object value):
    """`value` with every mapping in it, at every depth, a plain `dict`."""
    if isinstance(value, dict):
        return {key: _plain_mapping(item) for key, item in value.items()}
    return value


class _RoundtripClaim(dict):
    """The ``df.attrs['questdb']`` payload: a ``dict`` that declines to
    be copied.

    pandas deep-copies the whole of ``attrs`` every time it propagates
    it -- ``NDFrame.__finalize__`` does ``self.attrs =
    deepcopy(other.attrs)`` -- and that runs once per column while a
    frame is being exported or sliced. With a per-column claim the copy
    is itself the size of the frame, so the pass is quadratic in the
    column count: ``pyarrow.table(df)`` on a 1024-column frame spends
    710 ms of its 730 ms inside ``copy.deepcopy``, against 26 ms once
    the claim declines to copy and 23 ms for the same frame carrying no
    claim at all. Most of those copies are pandas' own -- its Arrow
    export reads the frame a column at a time -- so the claim has to be
    cheap to copy wherever the frame goes, not only inside this client.

    Declining to copy is sound because the claim cannot be edited. It
    only recalls what each column held when it was read, so there is
    nothing two copies of a frame could legitimately disagree about,
    and every way ``dict`` offers to change its contents raises here,
    at every depth.

    It is still a ``dict``, so it indexes, iterates, compares and
    serializes exactly like a plain mapping. It pickles as a plain
    ``dict``, so a pickled frame loads without this package installed.
    A hand-written plain ``dict`` is read on the way in just the same,
    provided it carries the same two keys this one does::

        {'version': 1, 'columns': {'src_ip': {'kind': 'ipv4'}}}

    ``version`` is checked rather than merely carried: a mapping with
    any version other than 1 is not a claim this client reads, and
    every column in it is ignored. A mapping without the key reads as
    version 1. To change what a frame claims,
    assign a whole new mapping to ``df.attrs['questdb']``. The nested
    ``columns`` mapping is frozen too, so unpack that one as well::

        df.attrs['questdb'] = {
            'version': 1,
            'columns': {
                **df.attrs['questdb']['columns'],
                'grade': {'kind': 'char'}}}

    Or state the type outright with ``schema_overrides`` / ``symbols``,
    which outrank the claim.
    """
    __slots__ = ('_built',)

    def __init__(self, mapping=()):
        # Every mapping inside the claim is frozen too, so no part of
        # it can be edited in place. `dict.__init__` inserts at the C
        # level and so is not turned away by the override below --
        # which also means calling `__init__` again on a built claim
        # would edit it in place, past every other guard.
        #
        # Refused on the second call rather than on a non-empty target:
        # a result with no columns builds an empty claim, and gating on
        # emptiness left that one re-initialisable.
        # An unset slot raises on read, so `getattr` with a default is
        # what distinguishes the first call from a later one.
        if getattr(self, '_built', False):
            self._immutable()
        self._built = True
        items = mapping.items() if isinstance(mapping, dict) else mapping
        dict.__init__(self, [
            (key, _RoundtripClaim(value) if isinstance(value, dict) else value)
            for key, value in items])

    def __deepcopy__(self, memo):
        return self

    def __copy__(self):
        return self

    def __reduce__(self):
        # Pickled as a plain dict, nested mappings included, so a pickle
        # names no class of this package: a pickled frame loads wherever
        # pandas does, with or without this package installed. The frame
        # it loads into carries an ordinary dict. `dataframe()` reads it
        # the same way, and `_dataframe_freeze_claim` freezes it for the
        # length of a write, so the per-column copies pandas makes stay
        # cheap there too.
        return (dict, (_plain_mapping(self),))

    def _immutable(self, *args, **kwargs):
        raise TypeError(
            "df.attrs['questdb'] records what each column held when it "
            'was read and cannot be edited in place, because every copy '
            'of the frame shares it. Assign a whole new mapping to '
            "df.attrs['questdb'] instead; the nested 'columns' mapping "
            'is frozen too, so unpack that one as well: '
            "df.attrs['questdb'] = {'version': 1, 'columns': "
            "{**df.attrs['questdb']['columns'], "
            "'grade': {'kind': 'char'}}}. Or state the type outright "
            'with schema_overrides / symbols, which outrank the '
            'claim.')

    # Every method `dict` has that changes its contents. Blocking them
    # one by one is what lets the claim be shared rather than copied,
    # so the set has to be complete: the test walks `dir(dict)` and
    # calls each name, which turns a missing entry here into a test
    # failure rather than a claim that changes under a frame sharing it.
    __setitem__ = _immutable
    __delitem__ = _immutable
    __ior__ = _immutable
    setdefault = _immutable
    pop = _immutable
    popitem = _immutable
    update = _immutable
    clear = _immutable


# A claim is three mappings deep: the claim, its `columns` mapping and a
# column's entry. `_RoundtripClaim` freezes one mapping per level of C
# recursion, so a bound well above that keeps the recursion shallow
# however little stack the calling thread has.
cdef int _CLAIM_FREEZE_MAX_DEPTH = 16


cdef bint _claim_nesting_is_bounded(object claim) except -1:
    """Whether no mapping in `claim` sits more than
    `_CLAIM_FREEZE_MAX_DEPTH` levels down.

    `_RoundtripClaim` freezes a claim by recursing into every mapping it
    holds, so the depth has to be known before freezing starts. On
    Python 3.12 and 3.13 that recursion counts against a C-level limit
    that does not track the real stack, so on a stack of a few
    megabytes -- a Windows main thread's, for one -- the interpreter
    dies of a stack overflow before `RecursionError` can be raised. This
    walk keeps its own list of pending mappings, so it uses no C stack
    per level.

    A claim that contains itself has no bottom, so its depth runs past
    the bound and the walk stops there. A mapping that two entries
    share is not a cycle; it is walked once per entry, the way the
    freeze copies it once per entry.
    """
    cdef list pending = [(claim, 1)]
    cdef object mapping, value
    cdef int depth
    while pending:
        mapping, depth = pending.pop()
        if depth > _CLAIM_FREEZE_MAX_DEPTH:
            return False
        for _, value in mapping.items():
            if isinstance(value, dict):
                pending.append((value, depth + 1))
    return True


cdef object _dataframe_freeze_claim(object df):
    """`df`, or a shallow copy of it whose ``df.attrs['questdb']`` is a
    `_RoundtripClaim`, when `df` is a pandas frame carrying its claim
    as a plain ``dict``.

    pandas deep-copies the whole of ``attrs`` into every frame and
    Series derived from `df`, and a write derives a Series per column,
    in the planner or in pandas' Arrow export, so a plain claim with an
    entry per column makes the write quadratic in the column count. A
    claim is a plain ``dict`` when its frame was unpickled, or when it
    was written or replaced by hand. Frozen, it is shared rather than
    copied, and both readers read it the same way.

    The copy shares the frame's data and gets an ``attrs`` dict of its
    own, so `df` and its claim are left as they are. A claim that
    contains itself, or nests deeper than `_CLAIM_FREEZE_MAX_DEPTH`,
    cannot be frozen; it stays plain, and pandas copies it the way it
    copies any plain ``dict``.
    """
    cdef object attrs, claim, frozen, out
    if not _is_pandas_dataframe_object(df):
        return df
    attrs = getattr(df, 'attrs', None)
    if not isinstance(attrs, dict):
        return df
    claim = attrs.get('questdb')
    if not isinstance(claim, dict) or isinstance(claim, _RoundtripClaim):
        return df
    if not _claim_nesting_is_bounded(claim):
        return df
    frozen = _RoundtripClaim(claim)
    out = df.copy(deep=False)
    out.attrs = {**attrs, 'questdb': frozen}
    return out


cdef object _roundtrip_columns_meta(object frame):
    """The ``columns`` map of a frame's ``df.attrs['questdb']``, or
    ``None`` where the frame carries no claim this client can read.

    Both ingest-side readers start here, so a malformed or
    future-versioned ``attrs`` is turned away in one place rather than
    at two call sites with two different sets of guards.

    The version is checked rather than merely carried. The claim's
    vocabulary can gain kinds, and a client that applied a version it
    does not understand would silently write the wrong column type --
    the outcome the claim exists to prevent.

    Reading is silent; `_dataframe_log_claim_problems` reports what
    this turns away, once per write.
    """
    cdef object attrs, qmeta, cols_meta
    attrs = getattr(frame, 'attrs', None)
    if not isinstance(attrs, dict):
        return None
    qmeta = attrs.get('questdb')
    if not isinstance(qmeta, dict):
        return None
    if not _roundtrip_version_supported(qmeta):
        return None
    cols_meta = qmeta.get('columns')
    if not isinstance(cols_meta, dict):
        return None
    return cols_meta


cdef bint _roundtrip_version_supported(object qmeta) except -1:
    """Whether a claim's ``version`` is one this client reads.

    A claim with no ``version`` key reads as version 1. Version 1 is the
    only one there has been, so a mapping without the key can only be a
    hand-written version-1 claim, and 5.0 read those. A version that is
    present must be a whole number equal to 1: any other value is a
    vocabulary this client would have to guess at.
    """
    if 'version' not in qmeta:
        return True
    version = qmeta['version']
    return (_is_integral_not_bool(version)
            and int(version) == _ROUNDTRIP_META_VERSION)


# Every kind a claim can name: the ones the egress stamps, `'unknown'`
# included for a column it could not name, plus the ones only a
# hand-written claim states. Built on first use, because the egress
# vocabulary is defined after this file is included.
cdef object _ROUNDTRIP_KNOWN_KINDS = None


cdef object _roundtrip_known_kinds():
    global _ROUNDTRIP_KNOWN_KINDS
    if _ROUNDTRIP_KNOWN_KINDS is None:
        _ROUNDTRIP_KNOWN_KINDS = frozenset(
            set(_KIND_NAMES.values())
            | set(_ATTRS_OVERRIDE_KINDS)
            | {'date', 'unknown'})
    return _ROUNDTRIP_KNOWN_KINDS


_ROUNDTRIP_CLAIM_SHAPE = (
    "{'version': 1, 'columns': {'src_ip': {'kind': 'ipv4'}, "
    "'pos': {'kind': 'geohash', 'precision_bits': 20}}}")


cdef void_int _dataframe_log_claim_problems(object df) except -1:
    """Log every part of ``df.attrs['questdb']`` that is not read.

    The readers skip a claim they cannot parse, which is right for the
    write -- the claim travels with the data, and a frame can carry
    `attrs` its caller never looked at -- but a skipped claim is also
    how a column reaches the database as the wrong type. This says what
    was skipped and why.

    A problem with the claim as a whole turns all of it away and is
    reported once. A problem with one column's entry turns away only
    that entry and is reported per column. A claimed column missing from
    the frame is drift, which the claim rides out quietly, so it is not
    reported here.

    Called once per write, from `_dataframe` and `_direct_dataframe_run`,
    rather than from the readers, which run several times per write.
    """
    cdef object attrs, qmeta, cols_meta, name, meta, raw_kind
    cdef str kind
    attrs = getattr(df, 'attrs', None)
    if not isinstance(attrs, dict) or 'questdb' not in attrs:
        return 0
    qmeta = attrs['questdb']
    if not isinstance(qmeta, dict):
        _log_roundtrip_claim_unread(
            f'it is a {type(qmeta).__name__}, not a mapping')
        return 0
    if not _roundtrip_version_supported(qmeta):
        _log_roundtrip_claim_unread(
            f"its 'version' is {qmeta['version']!r}, and this client "
            'reads version 1')
        return 0
    cols_meta = qmeta.get('columns')
    if not isinstance(cols_meta, dict):
        _log_roundtrip_claim_unread(
            "its 'columns' entry is missing or not a mapping")
        return 0
    for name, meta in cols_meta.items():
        if not isinstance(meta, dict):
            _log_roundtrip_claim_entry_unread(
                name, f'the entry is {meta!r}, not a mapping')
            continue
        raw_kind = meta.get('kind')
        if not isinstance(raw_kind, str):
            _log_roundtrip_claim_entry_unread(
                name, f"its 'kind' is {raw_kind!r}, not a string")
            continue
        # The kind the readers act on, so this reports exactly what
        # they skip.
        kind = _roundtrip_kind(meta)
        if kind not in _roundtrip_known_kinds():
            _log_roundtrip_claim_entry_unread(
                name, f'{kind!r} is not a kind this client knows')
    return 0


# Both notices are logged rather than warned, like every claim notice:
# a claim the write cannot read leaves the write valid, and under
# `-W error` a warning would abort it.
cdef _log_roundtrip_claim_unread(str reason):
    logging.getLogger('questdb').warning(
        "questdb: df.attrs['questdb'] is not read, because %s. Every "
        'type claim in it is ignored, and each column goes out as its '
        'own type decides. The shape this client reads is %s.',
        reason,
        _ROUNDTRIP_CLAIM_SHAPE)


cdef _log_roundtrip_claim_entry_unread(object name, str reason):
    logging.getLogger('questdb').warning(
        "questdb: column %r has a df.attrs['questdb'] entry that is not "
        'read, because %s. Its claim is ignored, and the column goes out '
        'as its own type decides. The shape this client reads is %s.',
        name,
        reason,
        _ROUNDTRIP_CLAIM_SHAPE)


cdef str _roundtrip_kind(object meta):
    """The ``kind`` of one column's claim, or ``None`` where the entry
    is not a claim.

    ``kind`` is user data, and one of its readers looks it up in a dict.
    Hashing is the only step there that can fail, so an unhashable value
    -- a list, say, from metadata that went through JSON -- would raise
    ``TypeError`` where the contract promises the claim is skipped.
    Holding it to ``str`` here settles that for both readers.

    A ``str`` subclass -- ``numpy.str_``, a ``(str, Enum)`` member --
    comes back as a plain ``str`` holding the same characters, since
    every reader goes on to keep it in a ``str``-typed variable, which
    takes nothing else. ``str.__str__`` is the conversion because it
    reads the characters themselves: ``str()`` would call the
    subclass's own ``__str__``, which for a ``(str, Enum)`` member is
    ``'Kind.IPV4'``, not ``'ipv4'``.
    """
    cdef object kind
    if not isinstance(meta, dict):
        return None
    kind = meta.get('kind')
    if not isinstance(kind, str):
        return None
    if type(kind) is not str:
        kind = str.__str__(kind)
    return kind


cdef _log_roundtrip_claim_route(object name, str kind):
    """Say that a column's claim named a type this write cannot apply.

    The claim is read by the columnar writers. A frame serialized a row
    at a time never reaches them, so a claim of one of the QWP-only
    kinds does nothing here. The column reaches the database as its own
    dtype decides -- typically a LONG, BINARY, or TIMESTAMP rather than
    the claimed type -- and the table it creates has that type. Without
    this nothing says so.

    Separate from `_log_roundtrip_claim_dropped`, which answers a
    different question: there the column cannot carry the kind, here
    the route cannot apply it. The remedy differs with it.
    """
    # This is a diagnostic about a write that remains valid. Keep it out
    # of `warnings.warn`: under `-W error` a Python warning would become
    # an exception, abort the write, and be translated by `_dataframe`
    # into an unrelated InvalidApiCall error.
    logging.getLogger('questdb').warning(
        'questdb: column %r carries a df.attrs[\'questdb\'] claim of '
        'kind %r, which this write cannot apply. The claim is read when '
        'a frame is written a column at a time; this one is being '
        'written a row at a time, so the column goes out as its own '
        'dtype decides rather than as the claimed type, and a table '
        'created by this write gets that resulting type. Use '
        'QuestDB.dataframe(), or Sender.dataframe() over a '
        'ws:: or wss:: configuration, to have the claim applied.',
        name,
        kind)


cdef bint _row_route_drops_roundtrip_kind(str kind) except -1:
    """Whether row serialization has no way to apply this claim.

    DATE deliberately has no Arrow override: its Arrow type is the
    claim. It still belongs here because the row route does not run the
    normalization that puts that type back on a NumPy datetime column.
    """
    return kind == 'date' or kind in _ATTRS_OVERRIDE_KINDS


cdef void_int _dataframe_log_claims_this_route_drops(object df) except -1:
    """Log every claim the row-serializing write silently ignores.

    Placed at `_dataframe`, which is the one entry `Buffer.dataframe`,
    `SenderTransaction.dataframe` and `Sender.dataframe` over the
    row-serializing protocols all arrive through, so a fourth caller
    inherits the notice rather than having to remember it.
    """
    cdef object cols_meta = _roundtrip_columns_meta(df)
    cdef object name
    cdef object meta
    cdef str kind
    if not cols_meta:
        return 0
    for name, meta in cols_meta.items():
        kind = _roundtrip_kind(meta)
        if (kind is not None
                and _row_route_drops_roundtrip_kind(kind)):
            _log_roundtrip_claim_route(name, kind)
    return 0


cdef dict _TARGET_NAMES = {
    col_target_t.col_target_skip: "skipped",
    col_target_t.col_target_table: "table name",
    col_target_t.col_target_symbol: "symbol",
    col_target_t.col_target_column_bool: "boolean",
    col_target_t.col_target_column_i64: "integer",
    col_target_t.col_target_column_f64: "float",
    col_target_t.col_target_column_str: "string",
    col_target_t.col_target_column_ts: "timestamp",
    col_target_t.col_target_column_arr_f64: "array",
    col_target_t.col_target_column_decimal: "decimal",
    col_target_t.col_target_at: "designated timestamp",
    col_target_t.col_target_column_i8: "byte",
    col_target_t.col_target_column_i16: "short",
    col_target_t.col_target_column_i32: "int",
    col_target_t.col_target_column_f32: "float32",
    col_target_t.col_target_column_uuid: "uuid",
    col_target_t.col_target_column_long256: "long256",
    col_target_t.col_target_column_ipv4: "ipv4",
    col_target_t.col_target_column_binary: "binary",
    col_target_t.col_target_column_arrow: "arrow",
}


cdef enum col_source_t:
    # Note: Hundreds digit set to 1 if GIL is required.
    col_source_nulls =                       0
    col_source_bool_pyobj =             101100
    col_source_bool_numpy =             102000
    col_source_bool_arrow =             103000
    col_source_int_pyobj =              201100
    col_source_u8_numpy =               202000
    col_source_i8_numpy =               203000
    col_source_u16_numpy =              204000
    col_source_i16_numpy =              205000
    col_source_u32_numpy =              206000
    col_source_i32_numpy =              207000
    col_source_u64_numpy =              208000
    col_source_i64_numpy =              209000
    col_source_u8_arrow =               210000
    col_source_i8_arrow =               211000
    col_source_u16_arrow =              212000
    col_source_i16_arrow =              213000
    col_source_u32_arrow =              214000
    col_source_i32_arrow =              215000
    col_source_u64_arrow =              216000
    col_source_i64_arrow =              217000
    col_source_float_pyobj =            301100
    col_source_f32_numpy =              302000
    col_source_f64_numpy =              303000
    col_source_f32_arrow =              304000
    col_source_f64_arrow =              305000
    col_source_str_pyobj =              401100
    col_source_str_utf8_arrow =         402000
    col_source_str_i8_cat =             403000
    col_source_str_i16_cat =            404000
    col_source_str_i32_cat =            405000
    col_source_str_lrg_utf8_arrow =     406000
    col_source_dt64ns_numpy =           501000
    col_source_dt64ns_tz_arrow =        502000
    col_source_dt64us_numpy =           601000
    col_source_dt64us_tz_arrow =        602000
    # Designated-`at` only (columnar): widened to micros in Rust by the
    # millis/seconds designated-timestamp FFI.
    col_source_dt64ms_tz_arrow =        603000
    col_source_dt64s_tz_arrow =         604000
    col_source_arr_f64_numpyobj =       701100
    col_source_decimal_pyobj =          801100
    col_source_decimal32_arrow =        802000
    col_source_decimal64_arrow =        803000
    col_source_decimal128_arrow =       804000
    col_source_decimal256_arrow =       805000
    # `arrow.uuid`-labeled FixedSizeBinary(16) — the canonical Arrow
    # shape egress emits for UUID columns. The label is what claims the
    # column as UUID: this planner refuses an unlabelled 16-byte column
    # (see `_dataframe_series_resolve_arrow`). Column-QWP only; row-ILP
    # has no serializer for this source.
    col_source_fsb16_arrow =            901000
    # A bare 16- or 32-byte FixedSizeBinary column whose round-trip
    # claim names UUID or LONG256, the width matching the kind. The
    # claim is the label the column itself lacks, so the width alone
    # decides the wire type, and the value buffer goes out as it is.
    # `_dataframe_normalize_claimed_arrow` explains which such columns
    # reach the planner in this shape. Column-QWP only.
    col_source_fsb_claimed_arrow =      902000
    # PyObject sniff outputs for QuestDB-specific wire kinds.
    col_source_uuid_pyobj =             903100
    col_source_ipv4_pyobj =             904100
    col_source_datetime_pyobj =         905100
    col_source_bytes_pyobj =            906100
    col_source_arrow_passthrough =     1000000


cdef bint col_source_needs_gil(col_source_t source) noexcept nogil:
    # Check if hundreds digit is 1.
    return <int>source // 100 % 10 == 1


cdef set _STR_SOURCES = {
    col_source_t.col_source_str_pyobj,
    col_source_t.col_source_str_utf8_arrow,
    col_source_t.col_source_str_lrg_utf8_arrow,
    col_source_t.col_source_str_i8_cat,
    col_source_t.col_source_str_i16_cat,
    col_source_t.col_source_str_i32_cat,
}


cdef dict _PYOBJ_SOURCE_DESCR = {
    col_source_t.col_source_bool_pyobj: "bool",
    col_source_t.col_source_int_pyobj: "int",
    col_source_t.col_source_float_pyobj: "float",
    col_source_t.col_source_str_pyobj: "str",
    col_source_t.col_source_decimal_pyobj: "Decimal",
    col_source_t.col_source_uuid_pyobj: "UUID",
    col_source_t.col_source_ipv4_pyobj: "IPv4Address",
    col_source_t.col_source_datetime_pyobj: "datetime",
    col_source_t.col_source_bytes_pyobj: "bytes/bytearray/memoryview",
}


# Object-column sources only the columnar `QuestDB.dataframe()` path can ingest;
# the row-oriented `Sender.dataframe()` has no ILP target for them.
cdef frozenset _COLUMNAR_ONLY_PYOBJ_SOURCES = frozenset((
    col_source_t.col_source_uuid_pyobj,
    col_source_t.col_source_ipv4_pyobj,
    col_source_t.col_source_bytes_pyobj,
))


# Compatibility matrix for the Python dataframe planner. `QuestDB.dataframe()`
# uses the Rust Arrow RecordBatch route as the canonical Arrow policy when its
# public routing constraints are satisfied.
cdef dict _TARGET_TO_SOURCES = {
    col_target_t.col_target_skip: {
        col_source_t.col_source_nulls,
    },
    col_target_t.col_target_table: {
        col_source_t.col_source_str_pyobj,
        col_source_t.col_source_str_utf8_arrow,
        col_source_t.col_source_str_lrg_utf8_arrow,
        col_source_t.col_source_str_i8_cat,
        col_source_t.col_source_str_i16_cat,
        col_source_t.col_source_str_i32_cat,
    },
    col_target_t.col_target_symbol: {
        col_source_t.col_source_str_pyobj,
        col_source_t.col_source_str_utf8_arrow,
        col_source_t.col_source_str_lrg_utf8_arrow,
        col_source_t.col_source_str_i8_cat,
        col_source_t.col_source_str_i16_cat,
        col_source_t.col_source_str_i32_cat,
    },
    col_target_t.col_target_column_bool: {
        col_source_t.col_source_bool_pyobj,
        col_source_t.col_source_bool_numpy,
        col_source_t.col_source_bool_arrow,
    },
    col_target_t.col_target_column_i64: {
        col_source_t.col_source_int_pyobj,
        col_source_t.col_source_u8_numpy,
        col_source_t.col_source_i8_numpy,
        col_source_t.col_source_u16_numpy,
        col_source_t.col_source_i16_numpy,
        col_source_t.col_source_u32_numpy,
        col_source_t.col_source_i32_numpy,
        col_source_t.col_source_u64_numpy,
        col_source_t.col_source_i64_numpy,
        col_source_t.col_source_u8_arrow,
        col_source_t.col_source_i8_arrow,
        col_source_t.col_source_u16_arrow,
        col_source_t.col_source_i16_arrow,
        col_source_t.col_source_u32_arrow,
        col_source_t.col_source_i32_arrow,
        col_source_t.col_source_u64_arrow,
        col_source_t.col_source_i64_arrow,
    },
    col_target_t.col_target_column_f64: {
        col_source_t.col_source_float_pyobj,
        col_source_t.col_source_f32_numpy,
        col_source_t.col_source_f64_numpy,
        col_source_t.col_source_f32_arrow,
        col_source_t.col_source_f64_arrow,
    },
    col_target_t.col_target_column_i8: {
        col_source_t.col_source_i8_arrow,
    },
    col_target_t.col_target_column_i16: {
        col_source_t.col_source_i16_arrow,
    },
    col_target_t.col_target_column_i32: {
        col_source_t.col_source_i32_arrow,
    },
    col_target_t.col_target_column_f32: {
        col_source_t.col_source_f32_arrow,
    },
    col_target_t.col_target_column_uuid: {
        col_source_t.col_source_fsb16_arrow,
        col_source_t.col_source_uuid_pyobj,
    },
    col_target_t.col_target_column_binary: {
        col_source_t.col_source_bytes_pyobj,
        col_source_t.col_source_fsb_claimed_arrow,
    },
    col_target_t.col_target_column_arrow: {
        col_source_t.col_source_arrow_passthrough,
    },
    # The Rust Arrow path treats UInt32 as IPV4 only when Arrow field
    # metadata says questdb.column_type=ipv4. Pandas drops Arrow field
    # metadata before it reaches this planner, so plain UInt32 must
    # resolve through col_target_column_i64 instead.
    col_target_t.col_target_column_ipv4: {
        col_source_t.col_source_ipv4_pyobj,
    },
    col_target_t.col_target_column_str: {
        col_source_t.col_source_str_pyobj,
        col_source_t.col_source_str_utf8_arrow,
        col_source_t.col_source_str_lrg_utf8_arrow,
        col_source_t.col_source_str_i8_cat,
        col_source_t.col_source_str_i16_cat,
        col_source_t.col_source_str_i32_cat,
    },
    col_target_t.col_target_column_ts: {
        col_source_t.col_source_dt64ns_numpy,
        col_source_t.col_source_dt64ns_tz_arrow,
        col_source_t.col_source_dt64us_numpy,
        col_source_t.col_source_dt64us_tz_arrow,
        col_source_t.col_source_datetime_pyobj,
    },
    col_target_t.col_target_column_arr_f64: {
        col_source_t.col_source_arr_f64_numpyobj,
    },
    col_target_t.col_target_column_decimal: {
        col_source_t.col_source_decimal_pyobj,
        col_source_t.col_source_decimal32_arrow,
        col_source_t.col_source_decimal64_arrow,
        col_source_t.col_source_decimal128_arrow,
        col_source_t.col_source_decimal256_arrow,
    },
    col_target_t.col_target_at: {
        col_source_t.col_source_dt64ns_numpy,
        col_source_t.col_source_dt64ns_tz_arrow,
        col_source_t.col_source_dt64us_numpy,
        col_source_t.col_source_dt64us_tz_arrow,
        col_source_t.col_source_dt64ms_tz_arrow,
        col_source_t.col_source_dt64s_tz_arrow,
        col_source_t.col_source_datetime_pyobj,
    },
}


# Field-target orderings used by `_dataframe_resolve_target` — each
# protocol passes its own ordering so the resolver picks the right
# target on the first hit.
#
# Many Arrow sources sit in multiple targets' source-sets
# (`_TARGET_TO_SOURCES`) on purpose, e.g. `col_source_i8_arrow` lives
# in both `col_target_column_i64` (so row-ILP can serialize it as
# text via the existing i64 dispatch) and `col_target_column_i8` (so
# column-QWP can send it as a BYTE wire type). The two `_FIELD_TARGETS_*`
# tuples disambiguate: row-ILP lists wide targets only; column-QWP
# lists narrow targets first so they win the resolver loop.

cdef tuple _FIELD_TARGETS_ROW = (
    col_target_t.col_target_skip,
    col_target_t.col_target_column_bool,
    col_target_t.col_target_column_i64,
    col_target_t.col_target_column_f64,
    col_target_t.col_target_column_str,
    col_target_t.col_target_column_ts,
    col_target_t.col_target_column_arr_f64,
    col_target_t.col_target_column_decimal)

cdef tuple _FIELD_TARGETS_QWP = (
    col_target_t.col_target_skip,
    col_target_t.col_target_column_bool,
    # Narrow numeric targets first — they own the Arrow narrow
    # sources (`i8_arrow`, `f32_arrow`, …) so column-QWP emits the
    # corresponding narrow wire types (BYTE / SHORT / INT / FLOAT)
    # instead of widening to LONG / DOUBLE.
    col_target_t.col_target_column_i8,
    col_target_t.col_target_column_i16,
    col_target_t.col_target_column_i32,
    col_target_t.col_target_column_i64,
    # IPV4 remains a column-QWP target for the wire emitter, but this
    # pandas planner has no metadata-preserving UInt32 source that can
    # select it. Metadata-aware IPV4 routing belongs to the Rust Arrow
    # ingestion path.
    col_target_t.col_target_column_ipv4,
    col_target_t.col_target_column_f32,
    col_target_t.col_target_column_f64,
    col_target_t.col_target_column_str,
    col_target_t.col_target_column_ts,
    col_target_t.col_target_column_arr_f64,
    col_target_t.col_target_column_decimal,
    # QuestDB-extension types whose Arrow source is unique
    # (`arrow.uuid`-labeled FixedSizeBinary(16)). LONG256 is absent: no
    # pandas column states it by its own type, since pyarrow drops the
    # `questdb.column_type=long256` field metadata when it exports a
    # single column, so nothing here could select that target. A
    # `df.attrs['questdb']` LONG256 claim reaches the wire through
    # `col_target_column_binary`, whose source or override names the
    # 32-byte encoding, and an unclaimed 32-byte column is refused
    # rather than sent as opaque bytes.
    col_target_t.col_target_column_uuid,
    col_target_t.col_target_column_binary,
    col_target_t.col_target_column_arrow)


# Targets that map directly from a meta target.
cdef set _DIRECT_META_TARGETS = {
    col_target_t.col_target_table,
    col_target_t.col_target_symbol,
    col_target_t.col_target_at,
}


# This is verbose, but..
#   * Enums give us constants.
#   * Constants allow unfolding `if` statements into `switch`
#   * Switch statements can be more heavily optimized by the C compiler.
cdef enum col_dispatch_code_t:
    col_dispatch_code_skip_nulls = \
        col_target_t.col_target_skip + col_source_t.col_source_nulls

    col_dispatch_code_table__str_pyobj = \
        col_target_t.col_target_table + col_source_t.col_source_str_pyobj
    col_dispatch_code_table__str_utf8_arrow = \
        col_target_t.col_target_table + col_source_t.col_source_str_utf8_arrow
    col_dispatch_code_table__str_lrg_utf8_arrow = \
        col_target_t.col_target_table + col_source_t.col_source_str_lrg_utf8_arrow
    col_dispatch_code_table__str_i8_cat = \
        col_target_t.col_target_table + col_source_t.col_source_str_i8_cat
    col_dispatch_code_table__str_i16_cat = \
        col_target_t.col_target_table + col_source_t.col_source_str_i16_cat
    col_dispatch_code_table__str_i32_cat = \
        col_target_t.col_target_table + col_source_t.col_source_str_i32_cat

    col_dispatch_code_symbol__str_pyobj = \
        col_target_t.col_target_symbol + col_source_t.col_source_str_pyobj
    col_dispatch_code_symbol__str_utf8_arrow = \
        col_target_t.col_target_symbol + col_source_t.col_source_str_utf8_arrow
    col_dispatch_code_symbol__str_lrg_utf8_arrow = \
        col_target_t.col_target_symbol + col_source_t.col_source_str_lrg_utf8_arrow
    col_dispatch_code_symbol__str_i8_cat = \
        col_target_t.col_target_symbol + col_source_t.col_source_str_i8_cat
    col_dispatch_code_symbol__str_i16_cat = \
        col_target_t.col_target_symbol + col_source_t.col_source_str_i16_cat
    col_dispatch_code_symbol__str_i32_cat = \
        col_target_t.col_target_symbol + col_source_t.col_source_str_i32_cat

    col_dispatch_code_column_bool__bool_pyobj = \
        col_target_t.col_target_column_bool + col_source_t.col_source_bool_pyobj
    col_dispatch_code_column_bool__bool_numpy = \
        col_target_t.col_target_column_bool + col_source_t.col_source_bool_numpy
    col_dispatch_code_column_bool__bool_arrow = \
        col_target_t.col_target_column_bool + col_source_t.col_source_bool_arrow

    col_dispatch_code_column_i64__int_pyobj = \
        col_target_t.col_target_column_i64 + col_source_t.col_source_int_pyobj
    col_dispatch_code_column_i64__u8_numpy = \
        col_target_t.col_target_column_i64 + col_source_t.col_source_u8_numpy
    col_dispatch_code_column_i64__i8_numpy = \
        col_target_t.col_target_column_i64 + col_source_t.col_source_i8_numpy
    col_dispatch_code_column_i64__u16_numpy = \
        col_target_t.col_target_column_i64 + col_source_t.col_source_u16_numpy
    col_dispatch_code_column_i64__i16_numpy = \
        col_target_t.col_target_column_i64 + col_source_t.col_source_i16_numpy
    col_dispatch_code_column_i64__u32_numpy = \
        col_target_t.col_target_column_i64 + col_source_t.col_source_u32_numpy
    col_dispatch_code_column_i64__i32_numpy = \
        col_target_t.col_target_column_i64 + col_source_t.col_source_i32_numpy
    col_dispatch_code_column_i64__u64_numpy = \
        col_target_t.col_target_column_i64 + col_source_t.col_source_u64_numpy
    col_dispatch_code_column_i64__i64_numpy = \
        col_target_t.col_target_column_i64 + col_source_t.col_source_i64_numpy
    col_dispatch_code_column_i64__u8_arrow = \
        col_target_t.col_target_column_i64 + col_source_t.col_source_u8_arrow
    col_dispatch_code_column_i64__i8_arrow = \
        col_target_t.col_target_column_i64 + col_source_t.col_source_i8_arrow
    col_dispatch_code_column_i64__u16_arrow = \
        col_target_t.col_target_column_i64 + col_source_t.col_source_u16_arrow
    col_dispatch_code_column_i64__i16_arrow = \
        col_target_t.col_target_column_i64 + col_source_t.col_source_i16_arrow
    col_dispatch_code_column_i64__u32_arrow = \
        col_target_t.col_target_column_i64 + col_source_t.col_source_u32_arrow
    col_dispatch_code_column_i64__i32_arrow = \
        col_target_t.col_target_column_i64 + col_source_t.col_source_i32_arrow
    col_dispatch_code_column_i64__u64_arrow = \
        col_target_t.col_target_column_i64 + col_source_t.col_source_u64_arrow
    col_dispatch_code_column_i64__i64_arrow = \
        col_target_t.col_target_column_i64 + col_source_t.col_source_i64_arrow

    col_dispatch_code_column_f64__float_pyobj = \
        col_target_t.col_target_column_f64 + col_source_t.col_source_float_pyobj
    col_dispatch_code_column_f64__f32_numpy = \
        col_target_t.col_target_column_f64 + col_source_t.col_source_f32_numpy
    col_dispatch_code_column_f64__f64_numpy = \
        col_target_t.col_target_column_f64 + col_source_t.col_source_f64_numpy
    col_dispatch_code_column_f64__f32_arrow = \
        col_target_t.col_target_column_f64 + col_source_t.col_source_f32_arrow
    col_dispatch_code_column_f64__f64_arrow = \
        col_target_t.col_target_column_f64 + col_source_t.col_source_f64_arrow

    col_dispatch_code_column_str__str_pyobj = \
        col_target_t.col_target_column_str + col_source_t.col_source_str_pyobj
    col_dispatch_code_column_str__str_utf8_arrow = \
        col_target_t.col_target_column_str + col_source_t.col_source_str_utf8_arrow
    col_dispatch_code_column_str__str_lrg_utf8_arrow = \
        col_target_t.col_target_column_str + col_source_t.col_source_str_lrg_utf8_arrow
    col_dispatch_code_column_str__str_i8_cat = \
        col_target_t.col_target_column_str + col_source_t.col_source_str_i8_cat
    col_dispatch_code_column_str__str_i16_cat = \
        col_target_t.col_target_column_str + col_source_t.col_source_str_i16_cat
    col_dispatch_code_column_str__str_i32_cat = \
        col_target_t.col_target_column_str + col_source_t.col_source_str_i32_cat

    col_dispatch_code_column_ts__dt64ns_numpy = \
        col_target_t.col_target_column_ts + col_source_t.col_source_dt64ns_numpy
    col_dispatch_code_column_ts__dt64ns_tz_arrow = \
        col_target_t.col_target_column_ts + \
        col_source_t.col_source_dt64ns_tz_arrow

    col_dispatch_code_column_ts__dt64us_numpy = \
        col_target_t.col_target_column_ts + col_source_t.col_source_dt64us_numpy
    col_dispatch_code_column_ts__dt64us_tz_arrow = \
        col_target_t.col_target_column_ts + \
        col_source_t.col_source_dt64us_tz_arrow

    col_dispatch_code_at__dt64ns_numpy = \
        col_target_t.col_target_at + col_source_t.col_source_dt64ns_numpy
    col_dispatch_code_at__dt64ns_tz_arrow = \
        col_target_t.col_target_at + col_source_t.col_source_dt64ns_tz_arrow

    col_dispatch_code_at__dt64us_numpy = \
        col_target_t.col_target_at + col_source_t.col_source_dt64us_numpy
    col_dispatch_code_at__dt64us_tz_arrow = \
        col_target_t.col_target_at + col_source_t.col_source_dt64us_tz_arrow

    col_dispatch_code_column_arr_f64__arr_f64_numpyobj = \
        col_target_t.col_target_column_arr_f64 + col_source_t.col_source_arr_f64_numpyobj

    col_dispatch_code_column_decimal__decimal_pyobj = \
        col_target_t.col_target_column_decimal + col_source_t.col_source_decimal_pyobj
    col_dispatch_code_column_decimal__decimal32_arrow = \
        col_target_t.col_target_column_decimal + col_source_t.col_source_decimal32_arrow
    col_dispatch_code_column_decimal__decimal64_arrow = \
        col_target_t.col_target_column_decimal + col_source_t.col_source_decimal64_arrow
    col_dispatch_code_column_decimal__decimal128_arrow = \
        col_target_t.col_target_column_decimal + col_source_t.col_source_decimal128_arrow
    col_dispatch_code_column_decimal__decimal256_arrow = \
        col_target_t.col_target_column_decimal + col_source_t.col_source_decimal256_arrow

    col_dispatch_code_column_i8__i8_arrow = \
        col_target_t.col_target_column_i8 + col_source_t.col_source_i8_arrow
    col_dispatch_code_column_i16__i16_arrow = \
        col_target_t.col_target_column_i16 + col_source_t.col_source_i16_arrow
    col_dispatch_code_column_i32__i32_arrow = \
        col_target_t.col_target_column_i32 + col_source_t.col_source_i32_arrow
    col_dispatch_code_column_f32__f32_arrow = \
        col_target_t.col_target_column_f32 + col_source_t.col_source_f32_arrow
    col_dispatch_code_column_uuid__fsb16_arrow = \
        col_target_t.col_target_column_uuid + col_source_t.col_source_fsb16_arrow
    col_dispatch_code_column_uuid__uuid_pyobj = \
        col_target_t.col_target_column_uuid + col_source_t.col_source_uuid_pyobj
    col_dispatch_code_column_ipv4__u32_arrow = \
        col_target_t.col_target_column_ipv4 + col_source_t.col_source_u32_arrow
    col_dispatch_code_column_ipv4__ipv4_pyobj = \
        col_target_t.col_target_column_ipv4 + col_source_t.col_source_ipv4_pyobj
    col_dispatch_code_column_ts__datetime_pyobj = \
        col_target_t.col_target_column_ts + col_source_t.col_source_datetime_pyobj
    col_dispatch_code_at__datetime_pyobj = \
        col_target_t.col_target_at + col_source_t.col_source_datetime_pyobj
    col_dispatch_code_column_binary__bytes_pyobj = \
        col_target_t.col_target_column_binary + col_source_t.col_source_bytes_pyobj
    col_dispatch_code_column_binary__fsb_claimed_arrow = \
        col_target_t.col_target_column_binary + col_source_t.col_source_fsb_claimed_arrow


# Int values in order for sorting (as needed for API's sequential coupling).
cdef enum meta_target_t:
    meta_target_table = <int>col_target_t.col_target_table
    meta_target_symbol = <int>col_target_t.col_target_symbol
    meta_target_field = <int>col_target_t.col_target_column_bool
    meta_target_at = <int>col_target_t.col_target_at


cdef struct col_setup_t:
    col_chunks_t chunks
    size_t orig_index
    Py_buffer pybuf
    ArrowSchema arrow_schema  # Schema of first chunk.
    qwp_arrow_import* arrow_import
    col_source_t source
    meta_target_t meta_target
    col_target_t target
    bint has_override
    qwp_numpy_dtype override_dtype
    uint8_t override_geohash_bits
    bint nat_scan_done
    bint nat_found


cdef struct col_t:
    col_dispatch_code_t dispatch_code  # source + target. Determines serializer.
    line_sender_column_name name
    col_cursor_t cursor
    col_setup_t* setup  # Grouping to reduce size of struct.
    uint8_t scale # For arrow decimal types only, else 0.


cdef void col_t_release(col_t* col) noexcept:
    """
    Release a (possibly) initialized column.

    col_t objects are `calloc`ed, so uninitialized (or partially) initialized
    objects will have their pointers and other values set to 0.
    """
    cdef size_t chunk_index
    cdef ArrowArray* chunk

    if col.setup == NULL:
        return

    if Py_buffer_obj_is_set(&col.setup.pybuf):
        PyBuffer_Release(&col.setup.pybuf)  # Note: Sets `.pybuf.obj` to NULL.

    if col.setup.arrow_import != NULL:
        qwp_arrow_import_free(col.setup.arrow_import)
        col.setup.arrow_import = NULL

    for chunk_index in range(col.setup.chunks.n_chunks):
        chunk = &col.setup.chunks.chunks[chunk_index]
        if chunk.release != NULL:
            chunk.release(chunk)
        memset(chunk, 0, sizeof(ArrowArray))

    if col.setup.arrow_schema.release != NULL:
        col.setup.arrow_schema.release(&col.setup.arrow_schema)

    free(col.setup.chunks.chunks)
    col.setup.chunks.chunks = NULL
    col.setup.chunks.n_chunks = 0

    free(col.setup)
    col.setup = NULL


# Calloc'd array of col_t.
cdef struct col_t_arr:
    size_t size
    col_t* d


# Storage for one column's PyObject-sniffed, pre-built typed buffers.
#
# Lifetime is bound to the dataframe_plan_t that owns it. Buffers are
# heap-allocated and freed in `pyobj_built_free`. The columnar emitter
# accesses them via raw pointers (offsets / bytes / data / validity)
# until the chunk flush completes.
cdef struct pyobj_built_t:
    # Per-source typed payload. Only one of these is set:
    #   - str_pyobj    : str_offsets + str_bytes
    #   - int_pyobj    : data (int64*)
    #   - float_pyobj  : data (double*)
    #   - bool_pyobj   : data (uint8* — LSB-packed Arrow bitmap, value bits)
    void* data
    int32_t* str_offsets       # NULL except for str_pyobj
    uint8_t* str_bytes         # NULL except for str_pyobj
    size_t str_bytes_len       # bytes used (not capacity)

    # Validity bitmap (Arrow LSB-first). NULL when no nulls were seen.
    uint8_t* validity
    bint has_nulls

    size_t row_count


cdef struct dataframe_plan_t:
    size_t row_count
    size_t col_count
    line_sender_table_name c_table_name
    int64_t at_value
    col_t_arr cols
    bint any_cols_need_gil
    qdb_pystr_pos str_buf_marker
    # Per-column pre-built PyObject buffers, indexed by col_index;
    # NULL slot for non-PyObject columns. The outer array is NULL until
    # `_dataframe_columnar_prebuild_pyobj` runs.
    pyobj_built_t** pyobj_built


cdef col_t_arr col_t_arr_blank() noexcept nogil:
    cdef col_t_arr arr
    arr.size = 0
    arr.d = NULL
    return arr


cdef col_t_arr col_t_arr_new(size_t size) noexcept nogil:
    cdef col_t_arr arr
    cdef size_t index
    cdef size_t freed
    arr.size = size
    arr.d = <col_t*>calloc(size, sizeof(col_t))
    if arr.d == NULL:
        arr.size = 0
        return arr
    for index in range(size):
        arr.d[index].setup = <col_setup_t*>calloc(1, sizeof(col_setup_t))
        if arr.d[index].setup == NULL:
            for freed in range(index):
                free(arr.d[freed].setup)
            free(arr.d)
            return col_t_arr_blank()
    return arr


cdef void col_t_arr_release(col_t_arr* arr) noexcept:
    cdef size_t index
    if arr.d:
        for index in range(arr.size):
            col_t_release(&arr.d[index])
        free(arr.d)
        arr.size = 0
        arr.d = NULL


cdef dataframe_plan_t dataframe_plan_blank() noexcept nogil:
    cdef dataframe_plan_t plan
    plan.row_count = 0
    plan.col_count = 0
    plan.c_table_name.buf = NULL
    plan.c_table_name.len = 0
    plan.at_value = 0
    plan.cols = col_t_arr_blank()
    plan.any_cols_need_gil = False
    plan.str_buf_marker.chain = 0
    plan.str_buf_marker.string = 0
    plan.pyobj_built = NULL
    return plan


cdef void pyobj_built_free(pyobj_built_t* b) noexcept nogil:
    if b == NULL:
        return
    if b.data != NULL:
        free(b.data)
    if b.str_offsets != NULL:
        free(b.str_offsets)
    if b.str_bytes != NULL:
        free(b.str_bytes)
    if b.validity != NULL:
        free(b.validity)
    free(b)


cdef void dataframe_plan_release(dataframe_plan_t* plan) noexcept:
    cdef size_t i
    if plan.pyobj_built != NULL:
        for i in range(plan.col_count):
            pyobj_built_free(plan.pyobj_built[i])
        free(plan.pyobj_built)
        plan.pyobj_built = NULL
    col_t_arr_release(&plan.cols)
    plan.row_count = 0
    plan.col_count = 0
    plan.c_table_name.buf = NULL
    plan.c_table_name.len = 0
    plan.at_value = 0
    plan.any_cols_need_gil = False
    plan.str_buf_marker.chain = 0
    plan.str_buf_marker.string = 0


cdef object _NUMPY = None  # module object
cdef object _NUMPY_BOOL = None
cdef object _NUMPY_UINT8 = None
cdef object _NUMPY_INT8 = None
cdef object _NUMPY_UINT16 = None
cdef object _NUMPY_INT16 = None
cdef object _NUMPY_UINT32 = None
cdef object _NUMPY_INT32 = None
cdef object _NUMPY_UINT64 = None
cdef object _NUMPY_INT64 = None
cdef object _NUMPY_FLOAT32 = None
cdef object _NUMPY_FLOAT64 = None
cdef object _NUMPY_DATETIME64 = None
cdef object _NUMPY_OBJECT = None
cdef object _PANDAS = None  # module object
cdef object _PANDAS_IMPORT_LOCK = threading.Lock()
cdef object _PANDAS_NA = None  # pandas.NA
cdef object _PANDAS_NAT = None  # pandas.NaT
cdef object _PYARROW = None  # module object, if available or None

cdef int64_t _NAT = INT64_MIN  # pandas NaT
cdef object _EPOCH_AWARE_UTC = None  # datetime(1970, 1, 1, tzinfo=utc)

cdef bint _dataframe_count_row_path_emissions = False
cdef uint64_t _dataframe_row_path_emissions = 0


cdef str _pandas_too_old_message(object pandas, str what):
    return (
        f'`pandas` {pandas.__version__} is too old: {what} needs '
        '`pandas.ArrowDtype` (pandas 1.5 or later), and the client is '
        'tested with pandas 2.2 or later. See: '
        'https://py-questdb-client.readthedocs.io/'
        'en/latest/installation.html.')


cdef object _pandas_module():
    """Import pandas once, serializing its first import across callers."""
    global _PANDAS
    if _PANDAS is None:
        with _PANDAS_IMPORT_LOCK:
            if _PANDAS is None:
                import pandas
                _PANDAS = pandas
    return _PANDAS


cdef object _dataframe_may_import_deps():
    global _NUMPY, _PANDAS, _PANDAS_NA, _PANDAS_NAT, _EPOCH_AWARE_UTC
    global _NUMPY_BOOL
    global _NUMPY_UINT8
    global _NUMPY_INT8
    global _NUMPY_UINT16
    global _NUMPY_INT16
    global _NUMPY_UINT32
    global _NUMPY_INT32
    global _NUMPY_UINT64
    global _NUMPY_INT64
    global _NUMPY_FLOAT32
    global _NUMPY_FLOAT64
    global _NUMPY_DATETIME64
    global _NUMPY_OBJECT
    if _NUMPY is not None:
        return
    with _PANDAS_IMPORT_LOCK:
        if _NUMPY is not None:
            return
        try:
            if _PANDAS is None:
                import pandas
                _PANDAS = pandas
            pandas = _PANDAS
            import numpy
        except ImportError as ie:
            raise ImportError(
                'Missing dependencies: `pandas` and `numpy` must be installed ' +
                'to use the `.dataframe()` method. ' +
                'See: https://py-questdb-client.readthedocs.io/' +
                'en/latest/installation.html.') from ie
        # pandas < 1.5 has no `ArrowDtype`, which the dtype checks read for
        # every column. Fail before any global is set, so that a later call
        # checks again instead of finding a half-initialised state.
        if not hasattr(pandas, 'ArrowDtype'):
            raise ImportError(
                _pandas_too_old_message(pandas, 'the `.dataframe()` method'))
        _NUMPY_BOOL = type(numpy.dtype('bool'))
        _NUMPY_UINT8 = type(numpy.dtype('uint8'))
        _NUMPY_INT8 = type(numpy.dtype('int8'))
        _NUMPY_UINT16 = type(numpy.dtype('uint16'))
        _NUMPY_INT16 = type(numpy.dtype('int16'))
        _NUMPY_UINT32 = type(numpy.dtype('uint32'))
        _NUMPY_INT32 = type(numpy.dtype('int32'))
        _NUMPY_UINT64 = type(numpy.dtype('uint64'))
        _NUMPY_INT64 = type(numpy.dtype('int64'))
        _NUMPY_FLOAT32 = type(numpy.dtype('float32'))
        _NUMPY_FLOAT64 = type(numpy.dtype('float64'))
        _NUMPY_DATETIME64 = type(numpy.dtype('datetime64[ns]'))
        _NUMPY_OBJECT = type(numpy.dtype('object'))
        _PANDAS = pandas
        _PANDAS_NA = pandas.NA
        _PANDAS_NAT = pandas.NaT
        _EPOCH_AWARE_UTC = datetime.datetime(
            1970, 1, 1, tzinfo=datetime.timezone.utc)
        _NUMPY = numpy


cdef object _dataframe_require_pyarrow():
    global _PYARROW
    if _PYARROW is not None:
        return
    try:
        import pyarrow
    except ImportError as ie:
        raise ImportError(
            '`pyarrow` is required for this DataFrame path '
            '(ArrowDtype and Categorical columns, pyarrow Table/RecordBatch '
            'sources, schema_overrides). Install with '
            '`pip install pyarrow`.') from ie
    _PYARROW = pyarrow


cdef bint _PYARROW_IMPORT_FAILED = False


cdef bint _dataframe_try_import_pyarrow():
    global _PYARROW, _PYARROW_IMPORT_FAILED
    if _PYARROW is not None:
        return True
    if _PYARROW_IMPORT_FAILED:
        return False
    try:
        import pyarrow
    except ImportError:
        _PYARROW_IMPORT_FAILED = True
        return False
    _PYARROW = pyarrow
    return True


def _debug_dataframe_pyarrow_loaded():
    """Internal: True iff `.dataframe()` has lazily imported pyarrow in
    this process. Intended for tests that verify a code path stayed
    pyarrow-free."""
    return _PYARROW is not None


cdef object _dataframe_check_is_dataframe(object df):
    if not isinstance(df, _PANDAS.DataFrame):
        raise QuestDBError(
            QuestDBErrorCode.InvalidApiCall,
            f'Bad argument `df`: Expected {_fqn(_PANDAS.DataFrame)}, ' +
            f'not an object of type {_fqn(type(df))}.')


cdef ssize_t _dataframe_resolve_table_name(
        qdb_pystr_buf* b,
        object df,
        list pandas_cols,
        col_t_arr* cols,
        object table_name,
        object table_name_col,
        size_t col_count,
        line_sender_table_name* name_out) except -2:
    """
    Resolve the table name string or column.

    Returns -1 if the table name is a string, otherwise the column index.
    """
    cdef size_t col_index = 0
    cdef PandasCol pandas_col
    cdef col_t* col
    if table_name is not None:
        if table_name_col is not None:
            raise ValueError(
                'Can specify only one of `table_name` or `table_name_col`.')
        if isinstance(table_name, str):
            try:
                str_to_table_name_copy(b, <PyObject*>table_name, name_out)
                return -1  # Magic value for "no column index".
            except QuestDBError as ie:
                raise ValueError(
                    f'Bad argument `table_name`: {ie}')
        else:
            raise TypeError('Bad argument `table_name`: Must be str.')
    elif table_name_col is not None:
        if isinstance(table_name_col, str):
            _dataframe_get_loc(df, table_name_col, 'table_name_col', &col_index)
        elif isinstance(table_name_col, int):
            _bind_col_index(
                'table_name_col', table_name_col, col_count, &col_index)
        else:
            raise TypeError(
                'Bad argument `table_name_col`: ' +
                'must be a column name (str) or index (int).')
        pandas_col = pandas_cols[col_index]
        col = &cols.d[col_index]
        _dataframe_check_column_is_str(
            'Bad argument `table_name_col`: ',
            pandas_col,
            col.setup.source)
        col.setup.meta_target = meta_target_t.meta_target_table
        name_out.len = 0
        name_out.buf = NULL
        return col_index
    elif df.index.name:
        if not isinstance(df.index.name, str):
            raise TypeError(
                'Bad dataframe index name as table name: Expected str, ' +
                f'not an object of type {_fqn(type(df.index.name))}.')

        # If the index has a name, use that as the table name.
        try:
            str_to_table_name_copy(b, <PyObject*>df.index.name, name_out)
            return -1  # Magic value for "no column index".
        except QuestDBError as ie:
            raise ValueError(
                f'Bad dataframe index name as table name: {ie}')
    else:
        raise ValueError(
            'Must specify at least one of `table_name` or `table_name_col`, ' +
            'or set the dataframe index name (df.index.name = \'tbl_name\').')


cdef void_int _bind_col_index(
        str arg_name, int col_num, size_t col_count,
        size_t* col_index) except -1:
    """
    Validate that `col_index` is in bounds for `col_count`.
    This function also converts negative indicies (e.g. -1 for last column) to
    positive indicies.
    """
    cdef bint bad = False
    cdef int orig_col_num = col_num
    if col_num < 0:
        col_num += col_count  # Try convert negative offsets to positive ones.
    if col_num < 0:
        bad = True
    if (not bad) and (<size_t>col_num >= col_count):
        bad = True
    if bad:
        raise IndexError(
            f'Bad argument `{arg_name}`: {orig_col_num} index out of range')
    col_index[0] = <size_t>col_num


cdef void_int _dataframe_check_column_is_str(
        str err_msg_prefix,
        PandasCol pandas_col,
        col_source_t source) except -1:
    cdef str inferred_descr = ""
    if not source in _STR_SOURCES:
        if isinstance(pandas_col.dtype, _NUMPY_OBJECT):
            inferred_descr = (
                f' (inferred type: '
                f'{_PYOBJ_SOURCE_DESCR.get(source, "unknown")})')
        raise QuestDBError(
            QuestDBErrorCode.BadDataFrame,
            err_msg_prefix + 
            f'Bad dtype `{pandas_col.dtype}`{inferred_descr} for the ' +
            f'{pandas_col.name!r} column: Must be a strings column.')


@cython.internal
cdef class PandasCol:
    """Python object representing a column to parse .dataframe() arguments."""
    cdef str name
    cdef object dtype
    cdef object series
    # The `kind` of the column's `df.attrs['questdb']` claim, read only
    # for the column-QWP planner, or None.
    cdef str claim_kind

    def __init__(
            self,
            str name,
            object dtype,
            object series):
        self.name = name
        self.dtype = dtype
        self.series = series
        self.claim_kind = None

cdef void_int _dataframe_resolve_symbols(
        object df,
        list pandas_cols,
        col_t_arr* cols,
        ssize_t table_name_col,
        ssize_t at_col,
        object symbols) except -1:
    cdef size_t col_index = 0
    cdef object symbol
    cdef PandasCol pandas_col
    cdef col_t* col
    if symbols == 'auto':
        for col_index in range(cols.size):
            pandas_col = pandas_cols[col_index]
            col = &cols.d[col_index]
            if col.setup.meta_target == meta_target_t.meta_target_field:
                if isinstance(pandas_col.dtype, _PANDAS.CategoricalDtype):
                    col.setup.meta_target = meta_target_t.meta_target_symbol
    elif symbols is False:
        pass
    elif symbols is True:
        for col_index in range(cols.size):
            col = &cols.d[col_index]
            if col.setup.source in _STR_SOURCES:
                pandas_col = pandas_cols[col_index]
                if col.setup.meta_target == meta_target_t.meta_target_field:
                    col.setup.meta_target = meta_target_t.meta_target_symbol
    else:
        if not isinstance(symbols, (tuple, list)):
            raise TypeError(
                f'Bad argument `symbols`: Must be a bool or a tuple or list '+
                'of column names (str) or indices (int).')
        for symbol in symbols:
            if isinstance(symbol, str):
                _dataframe_get_loc(df, symbol, 'symbols', &col_index)
            elif isinstance(symbol, int):
                _bind_col_index('symbol', symbol, cols.size, &col_index) 
            else:
                raise TypeError(
                    f'Bad argument `symbols`: Elements must ' +
                    'be a column name (str) or index (int).')
            if (table_name_col >= 0) and (col_index == <size_t>table_name_col):
                raise ValueError(
                    f'Bad argument `symbols`: Cannot use the same column ' +
                    f'{symbol!r} as both the table_name and as a symbol.')
            if (at_col >= 0) and (col_index == <size_t>at_col):
                raise ValueError(
                    f'Bad argument `symbols`: Cannot use the `at` column ' +
                    f'({df.columns[at_col]!r}) as a symbol column.')
            pandas_col = pandas_cols[col_index]
            col = &cols.d[col_index]
            _dataframe_check_column_is_str(
                'Bad argument `symbols`: ',
                pandas_col,
                col.setup.source)
            col.setup.meta_target = meta_target_t.meta_target_symbol


cdef void_int _dataframe_get_loc(
        object df, str col_name, str arg_name,
        size_t* col_index_out) except -1:
    """
    Return the column index for `col_name`.
    """
    try:
        col_index_out[0] = df.columns.get_loc(col_name)
    except KeyError:
        raise KeyError(
            f'Bad argument `{arg_name}`: ' +
            f'Column {col_name!r} not found in the dataframe.')


# The values -2 and -1 are safe to use as a sentinel because the TimestampNanos
# type already validates that the value is >= 0.
cdef int64_t _AT_IS_SERVER_NOW = -2
cdef int64_t _AT_IS_SET_BY_COLUMN = -1


cdef str _SUPPORTED_DATETIMES = 'datetime64[ns], datetime64[us], datetime64[ns, tz], datetime64[us, tz], timestamp[ns][pyarrow], or timestamp[us][pyarrow]'


cdef int _dataframe_classify_numpy_timestamp_dtype(object dtype):
    cdef str dtype_str = str(dtype)
    # Pandas 3 may infer bare numpy.datetime64 values as coarser units such as
    # datetime64[s]. We already serialize numpy timestamps via the existing
    # microsecond or nanosecond buffer paths, so normalize these coarser units
    # to microseconds before exporting the raw numpy buffer.
    if dtype_str == 'datetime64[ns]':
        return col_source_t.col_source_dt64ns_numpy
    elif dtype_str in (
            'datetime64[us]',
            'datetime64[ms]',
            'datetime64[s]',
            'datetime64[m]',
            'datetime64[h]',
            'datetime64[D]',
            'datetime64[W]'):
        return col_source_t.col_source_dt64us_numpy
    else:
        return 0


cdef int _dataframe_classify_timestamp_dtype(object dtype) except -1:
    """
    Classify the dtype and determine if it's supported for use as a timestamp.

    Returns:
        > 0 - a value castable to a `col_source_t`.
        0 - dtype is not a supported timestamp datatype.
    """
    cdef object arrow_type
    if isinstance(dtype, _NUMPY_DATETIME64):
        return _dataframe_classify_numpy_timestamp_dtype(dtype)
    elif isinstance(dtype, _PANDAS.DatetimeTZDtype):
        if dtype.unit == 'ns':
            return col_source_t.col_source_dt64ns_tz_arrow
        elif dtype.unit == 'us':
            return col_source_t.col_source_dt64us_tz_arrow
        else:
            raise QuestDBError(
                QuestDBErrorCode.BadDataFrame,
                f'Unsupported pandas dtype {dtype} unit {dtype.unit}. ' +
                'Raise an issue if you think it should be supported: ' +
                'https://github.com/questdb/py-questdb-client/issues.')
    elif isinstance(dtype, _PANDAS.ArrowDtype):
        _dataframe_require_pyarrow()
        arrow_type = dtype.pyarrow_dtype
        if arrow_type.id == _PYARROW.lib.Type_TIMESTAMP:
            if arrow_type.unit == "ns":
                return col_source_t.col_source_dt64ns_tz_arrow
            elif arrow_type.unit == "us":
                return col_source_t.col_source_dt64us_tz_arrow
            # s / ms fall through: field -> generic Arrow passthrough;
            # designated-at -> _dataframe_classify_at_timestamp_dtype.
    return 0


cdef int _dataframe_classify_at_timestamp_dtype(object dtype) except -1:
    # ms / s designated-`at` Arrow timestamps, widened to micros in Rust by
    # the millis/seconds designated-timestamp FFI. Kept out of the shared
    # field classifier so timestamp fields still route to the generic Arrow
    # passthrough and row-ILP stays untouched.
    cdef object arrow_type
    if isinstance(dtype, _PANDAS.ArrowDtype):
        _dataframe_require_pyarrow()
        arrow_type = dtype.pyarrow_dtype
        if arrow_type.id == _PYARROW.lib.Type_TIMESTAMP:
            if arrow_type.unit == "ms":
                return col_source_t.col_source_dt64ms_tz_arrow
            elif arrow_type.unit == "s":
                return col_source_t.col_source_dt64s_tz_arrow
    return 0


cdef ssize_t _dataframe_resolve_at(
        object df,
        col_t_arr* cols,
        object at,
        size_t col_count,
        int64_t* at_value_out,
        bint columnar) except -2:
    cdef size_t col_index
    cdef object dtype
    cdef PandasCol pandas_col
    cdef TimestampNanos at_nanos
    cdef int64_t at_value
    cdef int at_source
    if at is None:
        at_value_out[0] = _AT_IS_SERVER_NOW
        return -1
    elif isinstance(at, TimestampNanos):
        at_nanos = at
        at_value_out[0] = at_nanos._value
        return -1
    elif isinstance(at, cp_datetime):
        at_value = datetime_to_nanos(at)
        if at_value < 0:
            raise ValueError(
                'Bad argument `at`: Cannot use a datetime before the ' +
                'Unix epoch (1970-01-01 00:00:00).')
        at_value_out[0] = at_value
        return -1
    elif isinstance(at, str):
        _dataframe_get_loc(df, at, 'at', &col_index)
    elif isinstance(at, int):
        _bind_col_index('at', at, col_count, &col_index)
    else:
        raise TypeError(
            f'Bad argument `at`: Unsupported type {_fqn(type(at))}. ' +
            'Must be one of: None, TimestampNanos, datetime, ' +
            'int (column index), str (colum name)')
    dtype = df.dtypes.iloc[col_index]
    if _dataframe_classify_timestamp_dtype(dtype) != 0:
        at_value_out[0] = _AT_IS_SET_BY_COLUMN
        col = &cols.d[col_index]
        col.setup.meta_target = meta_target_t.meta_target_at
        return col_index
    if columnar:
        # ms / s Arrow timestamps resolved to the generic passthrough source
        # in `_dataframe_resolve_source_and_buffers`; the buffers are already
        # mapped, so override the source to the designated-ts unit and let the
        # Rust millis/seconds FFI widen to micros.
        at_source = _dataframe_classify_at_timestamp_dtype(dtype)
        if at_source != 0:
            at_value_out[0] = _AT_IS_SET_BY_COLUMN
            col = &cols.d[col_index]
            col.setup.source = <col_source_t>at_source
            col.setup.meta_target = meta_target_t.meta_target_at
            return col_index
    raise TypeError(
        f'Bad argument `at`: Bad dtype `{dtype}` ' +
        f'for the {at!r} column: Must be a {_SUPPORTED_DATETIMES} column.')


cdef void_int _dataframe_alloc_chunks(
        size_t n_chunks, col_t* col) except -1:
    cdef ArrowArray* chunks = <ArrowArray*>calloc(
        n_chunks + 1,  # See `_dataframe_col_advance` on why +1.
        sizeof(ArrowArray))
    if chunks == NULL:
        raise MemoryError()
    col.setup.chunks.chunks = chunks
    col.setup.chunks.n_chunks = n_chunks


cdef void _dataframe_free_mapped_arrow(ArrowArray* arr) noexcept nogil:
    free(arr.buffers)
    arr.buffers = NULL
    arr.release = NULL


cdef void_int _dataframe_series_as_pybuf(
        PandasCol pandas_col, col_t* col, str fallback_dtype=None) except -1:
    cdef object nparr = pandas_col.series.to_numpy(dtype=fallback_dtype)
    cdef ArrowArray* mapped
    cdef int get_buf_ret
    if not PyObject_CheckBuffer(nparr):
        raise TypeError(
            f'Bad column {pandas_col.name!r}: Expected a buffer, got ' +
            f'{pandas_col.series!r} ({_fqn(type(pandas_col.series))})')
    try:
        # Note! We don't need to support numpy strides since Pandas doesn't.
        # Also note that this guarantees a 1D buffer.
        get_buf_ret = PyObject_GetBuffer(nparr, &col.setup.pybuf, PyBUF_SIMPLE)
    except ValueError as ve:
        raise QuestDBError(
            QuestDBErrorCode.BadDataFrame,
            f'Bad column {pandas_col.name!r}: {ve}') from ve
    except BufferError as be:
        raise QuestDBError(
            QuestDBErrorCode.BadDataFrame,
            f'Bad column {pandas_col.name!r}: Expected a buffer, got ' +
            f'{pandas_col.series!r} ({_fqn(type(pandas_col.series))})') from be
    _dataframe_alloc_chunks(1, col)
    mapped = &col.setup.chunks.chunks[0]

    # Total number of elements.
    mapped.length = (
        <int64_t>col.setup.pybuf.len // <int64_t>col.setup.pybuf.itemsize)
    mapped.null_count = 0
    mapped.offset = 0
    mapped.n_buffers = 2
    mapped.n_children = 0
    mapped.buffers = <const void**>calloc(2, sizeof(const void*))
    if mapped.buffers == NULL:
        raise MemoryError()
    mapped.buffers[0] = NULL
    mapped.buffers[1] = <const void*>col.setup.pybuf.buf
    mapped.children = NULL
    mapped.dictionary = NULL
    mapped.release = _dataframe_free_mapped_arrow  # to cleanup allocated array.

cdef list _dataframe_series_to_arrow_chunks(PandasCol pandas_col):
    cdef object array
    _dataframe_require_pyarrow()
    array = _PYARROW.Array.from_pandas(pandas_col.series)
    if isinstance(array, _PYARROW.ChunkedArray):
        return array.chunks
    else:
        return [array]


cdef void_int _dataframe_export_arrow_chunks(
        list chunks, col_t* col) except -1:
    cdef size_t n_chunks = len(chunks)
    cdef size_t chunk_index
    _dataframe_alloc_chunks(n_chunks, col)
    for chunk_index in range(n_chunks):
        if chunk_index == 0:
            chunks[chunk_index]._export_to_c(
                <uintptr_t>&col.setup.chunks.chunks[chunk_index],
                <uintptr_t>&col.setup.arrow_schema)
        else:
            chunks[chunk_index]._export_to_c(
                <uintptr_t>&col.setup.chunks.chunks[chunk_index])


cdef void_int _dataframe_series_as_arrow(
        PandasCol pandas_col,
        col_t* col) except -1:
    _dataframe_export_arrow_chunks(
        _dataframe_series_to_arrow_chunks(pandas_col), col)
    

# Canonical Apache Arrow extension name that claims a
# `FixedSizeBinary(16)` column as a UUID whose bytes are RFC 4122
# big-endian. The native client reads it from the exported schema's
# `ARROW:extension:name` metadata.
cdef str _ARROW_EXT_UUID = 'arrow.uuid'


# polars exports its `Object` dtype as `fixed_size_binary(8)`: one 8-byte
# handle to an object in its own process per cell, with no field or
# schema metadata saying so, and it refuses to nest `Object` inside a
# struct or list. Once the column has left polars -- through `to_arrow()`,
# a `RecordBatchReader`, a wrapper's `__arrow_c_stream__`, or a pandas
# `ArrowDtype` -- that top-level width is all there is to recognise it by.
# The column-QWP routes therefore refuse every 8-byte fixed-size binary
# column with `ArrowUnsupportedColumnKind`, the code 5.0 raises for the
# same inputs; storing it would write meaningless BINARY blobs.
cdef const char* _ARROW_FMT_FSB8 = "w:8"
cdef const char* _ARROW_FMT_STRUCT = "+s"

# The most top-level columns the native Arrow importer accepts. It mirrors
# `MAX_ARROW_TOP_LEVEL_COLUMNS` in `questdb-rs-ffi/src/lib.rs`, which the
# importer checks before it reads a single child pointer.
cdef int64_t _ARROW_MAX_TOP_LEVEL_COLUMNS = 4095


cdef str _polars_object_remedy(object name):
    """How to write the values a polars `Object` column holds. The column
    may reach the client still in polars, or already converted to pyarrow
    or to a pandas `ArrowDtype`; either way the fix starts from the polars
    frame."""
    return (
        f'For uuid.UUID or ipaddress.IPv4Address values, convert the '
        f'polars frame with `df.to_pandas()` (for a Series, '
        f'`series.to_frame().to_pandas()`), without a `types_mapper`, and '
        f'pass the result: its object column lands as UUID or IPV4. Or '
        f'convert the values in polars first: UUIDs to 16-byte '
        f'`pl.Binary` with `schema_overrides={{{name!r}: \'uuid\'}}`, '
        f'addresses to `pl.UInt32` with '
        f'`schema_overrides={{{name!r}: \'ipv4\'}}`. Convert any other '
        f'objects to a type QuestDB stores.')


cdef str _fsb8_refusal_message(object name):
    return (
        f'Bad column {name!r}: its values are 8 bytes each (Arrow type '
        f'fixed_size_binary(8)), the shape polars exports its Object '
        f'dtype in: handles to objects in its own process rather than '
        f'data. Such a column is refused rather than stored as BINARY, '
        f'whatever its label. If it came from a polars Object column, '
        f'start from the polars frame. '
        + _polars_object_remedy(name)
        + f' If it holds genuine 8-byte values, make it variable-length '
        f'binary (`pa.binary()`, `pl.Binary`, or a pandas object column '
        f'of `bytes`) to store it as BINARY. A UUID or LONG256 claim '
        f'needs 16- or 32-byte values.')


cdef void_int _refuse_fsb8_column(const ArrowSchema* col) except -1:
    cdef str name = ''
    if col.format == NULL or strncmp(col.format, _ARROW_FMT_FSB8, 4) != 0:
        return 0
    if col.name != NULL:
        name = (<bytes>col.name).decode('utf-8', 'replace')
    raise QuestDBError(
        QuestDBErrorCode.ArrowUnsupportedColumnKind,
        _fsb8_refusal_message(name))


cdef void_int _refuse_fsb8_columns(const ArrowSchema* schema) except -1:
    """Refuse a top-level 8-byte fixed-size binary column in an exported
    Arrow stream schema.

    A struct root is a table, whose fields are its columns; that includes
    a struct-typed polars Series. Any other root is a single column, as a
    polars Series of another type exports. Comparing four bytes includes
    the terminator, so `"w:8"` matches exactly.

    The schema comes straight from the producer and the native importer
    has not validated it yet, so a declared child count is trusted only
    within the bound the importer itself enforces before reading any
    child. Outside it -- negative, or over the column cap -- this walk
    reads nothing and leaves the importer to refuse the schema."""
    cdef int64_t i
    if (schema.format != NULL
            and strncmp(schema.format, _ARROW_FMT_STRUCT, 3) == 0):
        if (schema.children == NULL
                or schema.n_children < 0
                or schema.n_children > _ARROW_MAX_TOP_LEVEL_COLUMNS):
            return 0
        for i in range(schema.n_children):
            if schema.children[i] != NULL:
                _refuse_fsb8_column(schema.children[i])
        return 0
    return _refuse_fsb8_column(schema)


# Sixteen and thirty-two bytes are the two fixed-size binary widths that
# mean something else in QuestDB: UUID and LONG256. Width alone decides
# neither. A column says which through the `arrow.uuid` extension type
# (16 bytes), `questdb.column_type` field metadata of `uuid` or `long256`,
# `schema_overrides`, or a `df.attrs['questdb']` claim; with none of those
# it is unlabelled. These are exactly the labels the native Arrow ingest
# honours, so anything else -- another extension type, a misspelt
# `questdb.column_type` such as `UUID` -- is unlabelled here too, rather
# than taken as a label the native side then quietly writes as BINARY.
#
# What happens to an unlabelled one depends on where it came from, not on
# which planner writes it. Any pandas frame refuses it: an `ArrowDtype`
# holds a type and no field, so field metadata does not survive the trip
# into pandas, and an unlabelled column there may be a UUID column whose
# label was dropped on the way. Native Arrow input -- a `pa.Table`, a
# `RecordBatch`, a reader, any `__arrow_c_stream__` producer -- keeps its
# field metadata, so an unlabelled column there is taken at its word and
# written as BINARY, with a `questdb` WARNING naming the remedies. Hash
# columns read straight from Parquet or a database are common in that
# shape, and refusing them would break pipelines that mean exactly that.
cdef const char* _ARROW_FMT_FSB16 = "w:16"
cdef const char* _ARROW_FMT_FSB32 = "w:32"
cdef const char* _ARROW_C_MD_COLUMN_TYPE = "questdb.column_type"
cdef const char* _ARROW_C_MD_EXTENSION_NAME = "ARROW:extension:name"
cdef const char* _ARROW_C_MD_UUID = "uuid"
cdef const char* _ARROW_C_MD_LONG256 = "long256"
cdef const char* _ARROW_C_EXT_UUID = "arrow.uuid"
cdef const char* _ARROW_C_MD_BINARY = "binary"
cdef const char* _ARROW_FMT_BINARY = "z"
cdef const char* _ARROW_FMT_LARGE_BINARY = "Z"
cdef const char* _ARROW_FMT_BINARY_VIEW = "vz"


cdef str _unlabelled_fsb32_message(object name):
    return (
        f'Bad column {name!r}: its values are 32 bytes each (Arrow type '
        f'fixed_size_binary(32)). They could be LONG256 numbers or plain '
        f'binary data, and the column does not say which. To store '
        f'LONG256, do one of the following: pass '
        f'`schema_overrides={{{name!r}: \'long256\'}}` to dataframe(), '
        f'which works only when every column of the DataFrame is '
        f'Arrow-backed, e.g. after '
        f'`df = df.convert_dtypes(dtype_backend="pyarrow")`; or pass '
        f'dataframe() a `pa.Table` or `pa.RecordBatch` instead of a '
        f'DataFrame, with `{{"questdb.column_type": "long256"}}` in this '
        f'column\'s field metadata (a pandas DataFrame cannot hold field '
        f'metadata). Each value is read as an unsigned integer, least '
        f'significant byte first, which is what '
        f'`value.to_bytes(32, \'little\')` produces. To store plain binary '
        f'data, pass `schema_overrides={{{name!r}: \'binary\'}}`, which '
        f'also needs every column Arrow-backed; or make it variable-length '
        f'binary, `pd.ArrowDtype(pa.binary())`, or a column of Python '
        f'`bytes` objects.')


cdef str _unlabelled_fsb16_message(object name):
    return (
        f'Bad column {name!r}: its values are 16 bytes each (Arrow type '
        f'fixed_size_binary(16)). They could be UUIDs or plain binary '
        f'data, and the column does not say which. To store UUIDs, do one '
        f'of the following: make it a column of `uuid.UUID` objects; give '
        f'it the Arrow UUID type, `pd.ArrowDtype(pa.uuid())`'
        + ('' if hasattr(_PYARROW, 'uuid')
           else f', which needs pyarrow 18 or newer (installed: '
                f'{_PYARROW.__version__})')
        + f'; or pass `schema_overrides={{{name!r}: \'uuid\'}}` to '
        f'dataframe(), which works only when every column of the '
        f'DataFrame is Arrow-backed, e.g. after '
        f'`df = df.convert_dtypes(dtype_backend="pyarrow")`. Raw UUID '
        f'bytes must be in the standard order (RFC 4122), which is what '
        f'`uuid.UUID.bytes` returns and `uuid.UUID(bytes=...)` expects. '
        f'If you produce them as `value.int.to_bytes(16, \'little\')`, the '
        f'order version 5.0 of this client expected, reverse each value '
        f'with `b[::-1]` first, or every UUID will be stored reversed. To '
        f'store plain binary data, pass '
        f'`schema_overrides={{{name!r}: \'binary\'}}`, which also needs '
        f'every column Arrow-backed; or make it variable-length binary, '
        f'`pd.ArrowDtype(pa.binary())`, or a column of Python `bytes` '
        f'objects.')


cdef bint _arrow_metadata_holds(
        const char* metadata, const char* key, const char* value) noexcept:
    """Whether an Arrow C-schema metadata blob maps `key` to exactly
    `value`.

    The blob is an int32 pair count followed, per pair, by an int32 key
    length, the key bytes, an int32 value length and the value bytes, in
    native byte order with no alignment promised, so each length is
    copied out rather than read in place. The blob comes from the
    producer as the native importer will read it; a negative count or
    length ends the walk without a match and leaves the importer to
    judge the schema."""
    cdef int32_t n_pairs
    cdef int32_t key_len_here
    cdef int32_t value_len_here
    cdef int32_t i
    cdef size_t key_len = strlen(key)
    cdef size_t value_len = strlen(value)
    cdef const char* key_here
    cdef const char* p = metadata
    cdef bint holds = False
    if metadata == NULL:
        return False
    memcpy(&n_pairs, p, sizeof(int32_t))
    p += sizeof(int32_t)
    if n_pairs < 0:
        return False
    for i in range(n_pairs):
        memcpy(&key_len_here, p, sizeof(int32_t))
        p += sizeof(int32_t)
        if key_len_here < 0:
            return False
        key_here = p
        p += key_len_here
        memcpy(&value_len_here, p, sizeof(int32_t))
        p += sizeof(int32_t)
        if value_len_here < 0:
            return False
        # A producer may repeat a key. The native importer collects the
        # pairs into a map, so the last one wins there, and it wins here.
        if (<size_t>key_len_here == key_len
                and memcmp(key_here, key, key_len) == 0):
            holds = (<size_t>value_len_here == value_len
                     and memcmp(p, value, value_len) == 0)
        p += value_len_here
    return holds


cdef bint _arrow_overrides_name(
        const qwp_arrow_override* overrides,
        size_t overrides_len,
        const char* name,
        size_t name_len) noexcept:
    cdef size_t i
    for i in range(overrides_len):
        if (overrides[i].column_len == name_len
                and memcmp(overrides[i].column, name, name_len) == 0):
            return True
    return False


cdef void_int _log_unlabelled_fsb_columns(object unlabelled) except -1:
    """Log a `questdb` WARNING for each `(name, width)` the schema walk
    collected.

    Called once the write has gone through and its connection is
    closed: a logging handler is caller Python, and running it after the
    native state is gone keeps it from re-entering a write that is still
    in progress. A diagnostic about a write that went ahead, so it stays
    out of `warnings.warn`, which `-W error` would turn into an error."""
    cdef object name
    cdef int width
    if not unlabelled:
        return 0
    for name, width in unlabelled:
        if width == 16:
            logging.getLogger('questdb').warning(
                'questdb: column %r is fixed_size_binary(16) and nothing '
                'labels it as UUID, so it was written as BINARY. If it '
                'holds UUIDs, give it the type pa.uuid(), put '
                '{"questdb.column_type": "uuid"} in its field metadata, or '
                'pass schema_overrides={%r: \'uuid\'}; the bytes must be in '
                'RFC 4122 order, which uuid.UUID.bytes gives. If it holds '
                'plain binary data, say so to write it without this '
                'warning: {"questdb.column_type": "binary"} in its field '
                'metadata, or schema_overrides={%r: \'binary\'}.',
                name, name, name)
        else:
            logging.getLogger('questdb').warning(
                'questdb: column %r is fixed_size_binary(32) and nothing '
                'labels it as LONG256, so it was written as BINARY. If it '
                'holds LONG256 numbers, put '
                '{"questdb.column_type": "long256"} in its field metadata '
                'or pass schema_overrides={%r: \'long256\'}; each value is '
                'read as an unsigned integer, least significant byte first. '
                'If it holds plain binary data, say so to write it without '
                'this warning: {"questdb.column_type": "binary"} in its '
                'field metadata, or schema_overrides={%r: \'binary\'}.',
                name, name, name)
    return 0


# Arrow C format strings by the name the native ingest's errors give the
# type (arrow-rs `DataType` debug names), so a refusal made here reads the
# way the native side's own refusal of the same mistake reads.
cdef dict _ARROW_FORMAT_TYPE_NAMES = {
    'n': 'Null', 'b': 'Boolean',
    'c': 'Int8', 'C': 'UInt8', 's': 'Int16', 'S': 'UInt16',
    'i': 'Int32', 'I': 'UInt32', 'l': 'Int64', 'L': 'UInt64',
    'e': 'Float16', 'f': 'Float32', 'g': 'Float64',
    'u': 'Utf8', 'U': 'LargeUtf8', 'vu': 'Utf8View',
    'tdD': 'Date32', 'tdm': 'Date64',
    '+l': 'List', '+L': 'LargeList', '+vl': 'ListView', '+s': 'Struct',
    '+m': 'Map',
}

cdef tuple _ARROW_FORMAT_PREFIX_TYPE_NAMES = (
    ('ts', 'Timestamp'), ('tt', 'Time'), ('tD', 'Duration'),
    ('ti', 'Interval'), ('d:', 'Decimal'), ('+w:', 'FixedSizeList'),
)


cdef str _arrow_type_name(const ArrowSchema* col):
    """A readable name for a column's Arrow type: the arrow-rs name for
    the common types, the format string itself otherwise. A dictionary
    column's format is its index type, so it is named by the dictionary
    instead."""
    cdef str fmt
    cdef str prefix
    cdef str type_name
    if col.dictionary != NULL:
        return 'Dictionary'
    fmt = (<bytes>col.format).decode('utf-8', 'replace')
    type_name = _ARROW_FORMAT_TYPE_NAMES.get(fmt)
    if type_name is not None:
        return type_name
    for prefix, type_name in _ARROW_FORMAT_PREFIX_TYPE_NAMES:
        if fmt.startswith(prefix):
            return type_name
    return f'with format {fmt!r}'


cdef bint _arrow_format_is_binary(const char* fmt) noexcept:
    """Whether an Arrow format string is one of the binary types:
    fixed-size (`w:N`), variable-length (`z`), large (`Z`) or a view
    (`vz`). Comparing the terminator too makes each match exact."""
    return (strncmp(fmt, "w:", 2) == 0
            or strncmp(fmt, _ARROW_FMT_BINARY, 2) == 0
            or strncmp(fmt, _ARROW_FMT_LARGE_BINARY, 2) == 0
            or strncmp(fmt, _ARROW_FMT_BINARY_VIEW, 3) == 0)


cdef void_int _check_fsb_column(
        const ArrowSchema* col,
        const qwp_arrow_override* overrides,
        size_t overrides_len,
        object binary_names,
        object seen_binary_names,
        object unlabelled) except -1:
    cdef int width = 0
    cdef bint labelled_as_wide_type = False
    cdef bytes name_bytes = b''
    cdef str name
    if col.format == NULL:
        return 0
    # Five bytes include the terminator, so `"w:16"` matches exactly.
    if strncmp(col.format, _ARROW_FMT_FSB16, 5) == 0:
        width = 16
        labelled_as_wide_type = (
            _arrow_metadata_holds(
                col.metadata, _ARROW_C_MD_COLUMN_TYPE, _ARROW_C_MD_UUID)
            or _arrow_metadata_holds(
                col.metadata, _ARROW_C_MD_EXTENSION_NAME,
                _ARROW_C_EXT_UUID))
    elif strncmp(col.format, _ARROW_FMT_FSB32, 5) == 0:
        width = 32
        labelled_as_wide_type = _arrow_metadata_holds(
            col.metadata, _ARROW_C_MD_COLUMN_TYPE, _ARROW_C_MD_LONG256)
    if binary_names:
        if col.name != NULL:
            name_bytes = <bytes>col.name
        if name_bytes in binary_names:
            seen_binary_names.add(name_bytes)
            name = name_bytes.decode('utf-8', 'replace')
            if (col.dictionary != NULL
                    or not _arrow_format_is_binary(col.format)):
                raise QuestDBError(
                    QuestDBErrorCode.ArrowIngest,
                    f"override 'binary' is not applicable to column "
                    f"{name!r} of Arrow type {_arrow_type_name(col)}: it "
                    f"applies to binary columns only.")
            if labelled_as_wide_type:
                # The native ingest honours the column's own label over
                # an override it never receives, so the two cannot both
                # stand.
                raise QuestDBError(
                    QuestDBErrorCode.ArrowIngest,
                    f"override 'binary' on column {name!r} conflicts with "
                    f"the column's own "
                    f"{'UUID' if width == 16 else 'LONG256'} label (its "
                    f"Arrow type or field metadata). Drop one of the two.")
            return 0
    if width == 0 or labelled_as_wide_type:
        return 0
    if _arrow_metadata_holds(
            col.metadata, _ARROW_C_MD_COLUMN_TYPE, _ARROW_C_MD_BINARY):
        return 0
    if col.name != NULL and _arrow_overrides_name(
            overrides, overrides_len, col.name, strlen(col.name)):
        return 0
    if unlabelled is not None:
        unlabelled.append((
            (<bytes>col.name).decode('utf-8', 'replace')
            if col.name != NULL else '',
            width))
    return 0


cdef void_int _check_fsb_columns(
        const ArrowSchema* schema,
        const qwp_arrow_override* overrides,
        size_t overrides_len,
        object binary_names,
        object unlabelled) except -1:
    """Check every top-level column of an Arrow stream schema against
    the fixed-size binary labelling rules.

    Refuses a `'binary'` schema override that names no column, names a
    column that is not binary, or names one that already carries a UUID
    or LONG256 label; that override never reaches the native ingest, so
    the checks it would make fall to this walk. Appends `(name, width)`
    to `unlabelled`, when given, for each 16- or 32-byte column nothing
    labels, for `_log_unlabelled_fsb_columns` to report once the write is
    done. A pandas frame never has one by then: the capsule path refuses
    it first (`_refuse_unlabelled_fsb_pandas_columns`). The walk bounds
    the child count the way `_refuse_fsb8_columns` does."""
    cdef int64_t i
    cdef set seen_binary_names = set()
    cdef object missing
    if (schema.format != NULL
            and strncmp(schema.format, _ARROW_FMT_STRUCT, 3) == 0):
        if (schema.children == NULL
                or schema.n_children < 0
                or schema.n_children > _ARROW_MAX_TOP_LEVEL_COLUMNS):
            return 0
        for i in range(schema.n_children):
            if schema.children[i] != NULL:
                _check_fsb_column(
                    schema.children[i], overrides, overrides_len,
                    binary_names, seen_binary_names, unlabelled)
    else:
        _check_fsb_column(
            schema, overrides, overrides_len,
            binary_names, seen_binary_names, unlabelled)
    if binary_names:
        missing = sorted(set(binary_names) - seen_binary_names)
        if missing:
            raise QuestDBError(
                QuestDBErrorCode.ArrowIngest,
                f"override targets unknown column "
                f"{missing[0].decode('utf-8', 'replace')!r}")
    return 0


cdef void_int _refuse_unlabelled_fsb_pandas_columns(
        object df, object dtypes, object overrides) except -1:
    """Refuse a pandas frame's unlabelled 16- or 32-byte column on the
    Arrow capsule path, before any connection is opened.

    `dtypes` is the frame's `df.dtypes` plus its exported index levels
    (`_pandas_export_dtypes`), built once by the caller and shared with
    the claim lookup. `overrides` is the merged
    list of `(name_bytes, kind, arg)` the capsule path holds:
    `schema_overrides` (`'binary'` included), `symbols` and the frame's
    `df.attrs['questdb']` claims. A column named there is labelled, and
    so is a 16-byte one whose `ArrowDtype` is `pa.uuid()`; any other
    extension type is judged by its storage. A pandas frame cannot carry
    field metadata."""
    cdef object name
    cdef object dtype
    cdef object arrowtype
    cdef object ext_name
    cdef object entry
    cdef set labelled = set()
    if dtypes is None or not _is_pandas_dataframe_object(df):
        return 0
    if not _dataframe_try_import_pyarrow():
        # No pyarrow means no `ArrowDtype` column to check.
        return 0
    if overrides is not None:
        for entry in overrides:
            labelled.add(entry[0])
    for name, dtype in dtypes.items():
        arrowtype = getattr(dtype, 'pyarrow_dtype', None)
        if arrowtype is None:
            continue
        ext_name = None
        if isinstance(arrowtype, _PYARROW.lib.BaseExtensionType):
            ext_name = arrowtype.extension_name
            arrowtype = arrowtype.storage_type
        if (arrowtype.id != _PYARROW.lib.Type_FIXED_SIZE_BINARY
                or arrowtype.byte_width not in (16, 32)
                or (arrowtype.byte_width == 16
                    and ext_name == _ARROW_EXT_UUID)
                or _arrow_export_name(name).encode('utf-8') in labelled):
            continue
        raise QuestDBError(
            QuestDBErrorCode.BadDataFrame,
            _unlabelled_fsb16_message(name)
            if arrowtype.byte_width == 16
            else _unlabelled_fsb32_message(name))
    return 0


cdef const char* _ARROW_FMT_INT8 = "c"
cdef const char* _ARROW_FMT_INT16 = "s"
cdef const char* _ARROW_FMT_INT32 = "i"
cdef const char* _ARROW_FMT_UTF8_STRING = 'u'
cdef const char* _ARROW_FMT_LRG_UTF8_STRING = 'U'


cdef void_int _dataframe_category_series_as_arrow(
        PandasCol pandas_col, col_t* col) except -1:
    cdef const char* format
    cdef list chunks = _dataframe_series_to_arrow_chunks(pandas_col)

    _dataframe_export_arrow_chunks(chunks, col)

    format = col.setup.arrow_schema.format
    if strncmp(format, _ARROW_FMT_INT8, 1) == 0:
        col.setup.source = col_source_t.col_source_str_i8_cat
    elif strncmp(format, _ARROW_FMT_INT16, 1) == 0:
        col.setup.source = col_source_t.col_source_str_i16_cat
    elif strncmp(format, _ARROW_FMT_INT32, 1) == 0:
        col.setup.source = col_source_t.col_source_str_i32_cat
    else:
        raise QuestDBError(
            QuestDBErrorCode.BadDataFrame,
            f'Bad column {pandas_col.name!r}: ' +
            'Unsupported arrow category index type. ' +
            f'Got {(<bytes>format).decode("utf-8")!r}.')

    format = col.setup.arrow_schema.dictionary.format
    if (strncmp(format, _ARROW_FMT_UTF8_STRING, 1) != 0 and
            strncmp(format, _ARROW_FMT_LRG_UTF8_STRING, 1) != 0):
        raise QuestDBError(
            QuestDBErrorCode.BadDataFrame,
            f'Bad column {pandas_col.name!r}: ' +
            'Expected a category of strings, ' +
            f'got a category of {pandas_col.series.dtype.categories.dtype}.')

cdef void_int _dataframe_series_resolve_arrow(
        PandasCol pandas_col,
        object arrowtype,
        col_t *col,
        bint qwp_planner) except -1:
    cdef bint is_decimal_col = False
    _dataframe_require_pyarrow()
    if arrowtype.id == _PYARROW.lib.Type_STRING:
        _dataframe_series_as_arrow(pandas_col, col)
        col.setup.source = col_source_t.col_source_str_utf8_arrow
        col.scale = 0
        return 0
    elif arrowtype.id == _PYARROW.lib.Type_LARGE_STRING:
        _dataframe_series_as_arrow(pandas_col, col)
        col.setup.source = col_source_t.col_source_str_lrg_utf8_arrow
        col.scale = 0
        return 0

    # Unwrap pyarrow extension types (e.g. `arrow.uuid` wrapping
    # `FixedSizeBinary(16)`) to their storage type so dispatch picks the
    # storage-shape source, but keep the extension name: it is what makes
    # a 16-byte column a UUID rather than opaque BINARY.
    # pyarrow exposes no `Type_EXTENSION` constant in all versions we
    # support; check via `BaseExtensionType` instead.
    #
    # The name is legible here only where pyarrow built an extension
    # *type*. `arrow.uuid` is a canonical extension registered from
    # pyarrow 18 on, and a column carries the type when it comes from
    # `pa.uuid()` or is imported over the C data interface or IPC, both
    # of which rebuild it from the field's `ARROW:extension:name` key.
    # That key written as plain field metadata — `pa.Table.from_arrays`
    # over a hand-built schema, say — stays on the field, and a pandas
    # `ArrowDtype` holds a type and no field, so it never reaches this
    # planner. Building the column from `pa.uuid()` is the one spelling
    # readable from both sides.
    cdef object ext_name = None
    if isinstance(arrowtype, _PYARROW.lib.BaseExtensionType):
        ext_name = arrowtype.extension_name
        arrowtype = arrowtype.storage_type

    # A round-trip claim is a label: `uuid` on a 16-byte column or
    # `long256` on a 32-byte one makes it `col_source_fsb_claimed_arrow`,
    # whose value buffer is already the wire layout. An `arrow.uuid`
    # column keeps its own source below, which states UUID to the
    # native importer.
    if (qwp_planner
            and arrowtype.id == _PYARROW.lib.Type_FIXED_SIZE_BINARY
            and ext_name != _ARROW_EXT_UUID
            and ((arrowtype.byte_width == 16
                    and pandas_col.claim_kind == 'uuid')
                or (arrowtype.byte_width == 32
                    and pandas_col.claim_kind == 'long256'))):
        _dataframe_series_as_arrow(pandas_col, col)
        col.setup.source = col_source_t.col_source_fsb_claimed_arrow
        col.scale = 0
        return 0

    # An unlabelled 16- or 32-byte column is refused: this planner only
    # ever sees pandas frames, and a pandas frame may have dropped the
    # label on the way in. `_ARROW_FMT_FSB16` explains the rule, which
    # the Arrow capsule path applies to pandas frames too
    # (`_refuse_unlabelled_fsb_pandas_columns`), with the same messages.
    #
    # The check does not consult the pyarrow version. `pa.uuid()` exists
    # from pyarrow 18 on, so the message notes that version when it is
    # missing, but which columns are accepted must not vary: an optional
    # dependency's version deciding whether a write errors or lands as
    # the wrong type is a worse trap than either outcome on its own.
    #
    # Row-ILP takes neither branch. It has no LONG256 and no BINARY at
    # all, so every remedy below is a dead end there; the column falls
    # through to the resolver's own "could not map to any ILP type".
    if (qwp_planner
            and arrowtype.id == _PYARROW.lib.Type_FIXED_SIZE_BINARY
            and arrowtype.byte_width == 32):
        raise QuestDBError(
            QuestDBErrorCode.BadDataFrame,
            _unlabelled_fsb32_message(pandas_col.name))

    if (qwp_planner
            and arrowtype.id == _PYARROW.lib.Type_FIXED_SIZE_BINARY
            and arrowtype.byte_width == 16
            and ext_name != _ARROW_EXT_UUID):
        raise QuestDBError(
            QuestDBErrorCode.BadDataFrame,
            _unlabelled_fsb16_message(pandas_col.name))

    # Eight bytes is the shape of a polars `Object` column's handles (see
    # `_ARROW_FMT_FSB8`), refused whatever its label. The two widths above
    # raise `BadDataFrame`; this one raises `ArrowUnsupportedColumnKind`,
    # the code 5.0 raises for this width, so callers written against 5.0
    # see the same code. Without this check the column would reach the
    # native writer through `col_source_arrow_passthrough` and land as
    # BINARY.
    if (qwp_planner
            and arrowtype.id == _PYARROW.lib.Type_FIXED_SIZE_BINARY
            and arrowtype.byte_width == 8):
        raise QuestDBError(
            QuestDBErrorCode.ArrowUnsupportedColumnKind,
            _fsb8_refusal_message(pandas_col.name))

    cdef object t_dec32 = getattr(_PYARROW.lib, 'Type_DECIMAL32', None)
    cdef object t_dec64 = getattr(_PYARROW.lib, 'Type_DECIMAL64', None)
    _dataframe_series_as_arrow(pandas_col, col)
    if t_dec32 is not None and arrowtype.id == t_dec32:
        col.setup.source = col_source_t.col_source_decimal32_arrow
        is_decimal_col = True
    elif t_dec64 is not None and arrowtype.id == t_dec64:
        col.setup.source = col_source_t.col_source_decimal64_arrow
        is_decimal_col = True
    elif arrowtype.id == _PYARROW.lib.Type_DECIMAL128:
        col.setup.source = col_source_t.col_source_decimal128_arrow
        is_decimal_col = True
    elif arrowtype.id == _PYARROW.lib.Type_DECIMAL256:
        col.setup.source = col_source_t.col_source_decimal256_arrow
        is_decimal_col = True
    elif arrowtype.id == _PYARROW.lib.Type_BOOL:
        col.setup.source = col_source_t.col_source_bool_arrow
    elif arrowtype.id == _PYARROW.lib.Type_FLOAT:
        col.setup.source = col_source_t.col_source_f32_arrow
    elif arrowtype.id == _PYARROW.lib.Type_DOUBLE:
        col.setup.source = col_source_t.col_source_f64_arrow
    elif arrowtype.id == _PYARROW.lib.Type_INT8:
        col.setup.source = col_source_t.col_source_i8_arrow
    elif arrowtype.id == _PYARROW.lib.Type_INT16:
        col.setup.source = col_source_t.col_source_i16_arrow
    elif arrowtype.id == _PYARROW.lib.Type_INT32:
        col.setup.source = col_source_t.col_source_i32_arrow
    elif arrowtype.id == _PYARROW.lib.Type_INT64:
        col.setup.source = col_source_t.col_source_i64_arrow
    elif (arrowtype.id == _PYARROW.lib.Type_FIXED_SIZE_BINARY
            and arrowtype.byte_width == 16
            and ext_name == _ARROW_EXT_UUID):
        col.setup.source = col_source_t.col_source_fsb16_arrow
    elif arrowtype.id == _PYARROW.lib.Type_UINT32:
        col.setup.source = col_source_t.col_source_u32_arrow
    else:
        col.setup.source = col_source_t.col_source_arrow_passthrough
        col.scale = 0
        return 0
    if is_decimal_col:
        if arrowtype.scale < 0 or arrowtype.scale > 76:
            raise QuestDBError(
                QuestDBErrorCode.BadDataFrame,
                f'Bad column {pandas_col.name!r}: ' +
                f'Unsupported decimal scale {arrowtype.scale}: ' +
                'Must be in the range 0 to 76 inclusive.')
        col.scale = <uint8_t>arrowtype.scale
    else:
        col.scale = 0
    return 0

cdef inline bint _dataframe_is_float_nan(PyObject* obj) noexcept:
    return PyFloat_CheckExact(obj) and isnan(PyFloat_AS_DOUBLE(obj))


cdef inline bint _dataframe_is_null_pyobj(PyObject* obj) noexcept:
    return (
        (obj == Py_None) or
        (obj == <PyObject*>_PANDAS_NA) or
        (obj == <PyObject*>_PANDAS_NAT) or
        _dataframe_is_float_nan(obj))


cdef str _row_wrapper_calls_sentence(str type_name):
    return (
        f'Storing {type_name} from a DataFrame works only with '
        '`QuestDB.dataframe()`, `PooledSender.dataframe()`, and '
        '`Sender.dataframe()` over `ws::` or `wss::`, not with '
        '`Buffer.dataframe()` or with `Sender.dataframe()` over other '
        'protocols.')


cdef str _row_wrapper_arrow_sentence(object col_name, str kind):
    return (
        'make every column Arrow-backed with '
        '`df = df.convert_dtypes(dtype_backend="pyarrow")`, and pass '
        f'`schema_overrides={{{col_name!r}: {kind}}}`.')


cdef object _dataframe_row_wrapper_df_message(
        object col_name, object obj):
    """A working DataFrame route for a scalar wrapper learned from row()."""
    cdef str col = f'df[{col_name!r}]'
    cdef object precision
    if isinstance(obj, Char):
        return (
            '`questdb.Char` values work only with `row()`, not in a '
            'DataFrame. To store this column as CHAR, convert it with '
            f'`{col} = {col}.map(lambda v: ord(v.value)).astype(\'uint16\')`, '
            + _row_wrapper_arrow_sentence(col_name, "'char'") + ' '
            + _row_wrapper_calls_sentence('CHAR'))
    if isinstance(obj, DateMillis):
        return (
            '`questdb.DateMillis` values work only with `row()`, not in a '
            'DataFrame. To store this column as DATE, convert it with '
            f'`{col} = {col}.map(lambda v: v.value)'
            '.astype(pd.ArrowDtype(pa.timestamp(\'ms\')))`. The Arrow type '
            'alone selects DATE, and `date32()` and `date64()` columns work '
            'too; `schema_overrides` has no DATE option. '
            + _row_wrapper_calls_sentence('DATE'))
    if isinstance(obj, Long256):
        return (
            '`questdb.Long256` values work only with `row()`, not in a '
            'DataFrame. To store this column as LONG256, convert it with '
            f'`{col} = {col}.map(lambda v: v.value.to_bytes(32, \'little\'))'
            '.astype(pd.ArrowDtype(pa.binary(32)))`, '
            + _row_wrapper_arrow_sentence(col_name, "'long256'") + ' '
            + _row_wrapper_calls_sentence('LONG256'))
    if isinstance(obj, Geohash):
        precision = obj.precision
        return (
            '`questdb.Geohash` values work only with `row()`, not in a '
            'DataFrame. To store this column as GEOHASH, convert it with '
            f'`{col} = {col}.map(lambda v: v.bits)`, '
            + _row_wrapper_arrow_sentence(
                col_name, f"('geohash', {precision})")
            + ' Every value in the column must have a precision of '
            f'{precision} bits. '
            + _row_wrapper_calls_sentence('GEOHASH'))
    return None

# noinspection PyUnreachableCode
cdef void_int _dataframe_series_sniff_pyobj(
        PandasCol pandas_col, col_t* col) except -1:
    """
    Deduct the type of the object column.
    Object columns can contain pretty much anything, but they usually don't.
    We make an educated guess by finding the first non-null value in the column.
    """
    # To access elements.
    cdef size_t el_index
    cdef size_t n_elements = len(pandas_col.series)
    cdef PyObject** obj_arr
    cdef PyObject* obj
    # Owns the cell for as long as `obj` points at it. Code the cell
    # runs while it is read, such as a `__class__` lookup inside
    # `isinstance` or a property, can replace it in the frame's array
    # and so drop the array's reference to it.
    cdef object obj_ref

    # To access elements which are themselves arrays.
    cdef PyArrayObject* arr
    cdef npy_int arr_type
    cdef cnp.dtype arr_descr  # A cython defn for `PyArray_Descr*`
    cdef str arr_type_name
    cdef object wrapper_message

    _dataframe_series_as_pybuf(pandas_col, col)
    obj_arr = <PyObject**>(col.setup.pybuf.buf)
    for el_index in range(n_elements):
        obj_ref = <object>obj_arr[el_index]
        obj = <PyObject*>obj_ref
        if not _dataframe_is_null_pyobj(obj):
            if PyBool_Check(obj):
                col.setup.source = col_source_t.col_source_bool_pyobj
            elif PyLong_CheckExact(obj):
                col.setup.source = col_source_t.col_source_int_pyobj
            elif PyFloat_CheckExact(obj):
                col.setup.source = col_source_t.col_source_float_pyobj
            elif PyUnicode_CheckExact(obj):
                col.setup.source = col_source_t.col_source_str_pyobj
            elif PyArray_CheckExact(obj):
                arr = <PyArrayObject*>obj
                arr_type = PyArray_TYPE(arr)
                if arr_type == NPY_DOUBLE:
                    col.setup.source = col_source_t.col_source_arr_f64_numpyobj
                else:
                    arr_type_name = '??unknown??'
                    arr_descr = cnp.PyArray_DescrFromType(arr_type)
                    if arr_descr is not None:
                        # numpy 2.x returns str; 1.x returned bytes.
                        arr_type_name = arr_descr.name
                        if isinstance(arr_type_name, bytes):
                            arr_type_name = arr_type_name.decode('ascii')
                    raise QuestDBError(
                        QuestDBErrorCode.BadDataFrame,
                        f'Bad column {pandas_col.name!r}: ' +
                        'Unsupported object column containing a numpy array ' +
                        f'of an unsupported element type {arr_type_name}.')
            elif (PyBytes_Check(<object>obj) or
                  PyByteArray_Check(<object>obj) or
                  PyMemoryView_Check(<object>obj)):
                col.setup.source = col_source_t.col_source_bytes_pyobj
            elif isinstance(<object>obj, _uuid.UUID):
                col.setup.source = col_source_t.col_source_uuid_pyobj
            elif _is_ipv4_address(<object>obj):
                col.setup.source = col_source_t.col_source_ipv4_pyobj
            elif isinstance(<object>obj, datetime.datetime):
                col.setup.source = col_source_t.col_source_datetime_pyobj
            elif _is_decimal(<object>obj):
                col.setup.source = col_source_t.col_source_decimal_pyobj
            elif isinstance(<object>obj, _IPV4_INTERFACE):
                raise QuestDBError(
                    QuestDBErrorCode.BadDataFrame,
                    f'Bad column {pandas_col.name!r}: ' +
                    _ipv4_interface_df_message(pandas_col.name))
            else:
                wrapper_message = _dataframe_row_wrapper_df_message(
                    pandas_col.name, obj_ref)
                if wrapper_message is not None:
                    raise QuestDBError(
                        QuestDBErrorCode.BadDataFrame,
                        f'Bad column {pandas_col.name!r}: ' + wrapper_message)
                raise QuestDBError(
                    QuestDBErrorCode.BadDataFrame,
                    f'Bad column {pandas_col.name!r}: ' +
                    f'Unsupported object column containing an object of type ' +
                    _fqn(type(<object>obj)) + '.')
            return 0

    # We haven't returned yet, so we've hit an object column that
    # exclusively has null values. We will just skip this column.
    col.setup.source = col_source_t.col_source_nulls
    

cdef void_int _dataframe_resolve_source_and_buffers(
        PandasCol pandas_col, col_t* col, bint qwp_planner) except -1:
    cdef object dtype = pandas_col.dtype
    cdef int ts_col_source = _dataframe_classify_timestamp_dtype(dtype)
    if ts_col_source != 0:
        col.setup.source = <col_source_t>ts_col_source
        if col.setup.source == col_source_t.col_source_dt64ns_numpy:
            _dataframe_series_as_pybuf(pandas_col, col)
        elif col.setup.source == col_source_t.col_source_dt64us_numpy:
            # NumPy-backed datetimes are serialized from the raw array buffer.
            # This source type covers both native datetime64[us] columns and
            # coarser numpy datetime64 units that we normalize to microseconds.
            _dataframe_series_as_pybuf(
                pandas_col, col, 'datetime64[us]')
        else:
            _dataframe_series_as_arrow(pandas_col, col)
    elif isinstance(dtype, _NUMPY_BOOL):
        col.setup.source = col_source_t.col_source_bool_numpy
        _dataframe_series_as_pybuf(pandas_col, col)
    elif isinstance(dtype, _PANDAS.BooleanDtype):
        col.setup.source = col_source_t.col_source_bool_arrow
        _dataframe_series_as_arrow(pandas_col, col)
    elif isinstance(dtype, _NUMPY_UINT8):
        col.setup.source = col_source_t.col_source_u8_numpy
        _dataframe_series_as_pybuf(pandas_col, col)
    elif isinstance(dtype, _NUMPY_INT8):
        col.setup.source = col_source_t.col_source_i8_numpy
        _dataframe_series_as_pybuf(pandas_col, col)
    elif isinstance(dtype, _NUMPY_UINT16):
        col.setup.source = col_source_t.col_source_u16_numpy
        _dataframe_series_as_pybuf(pandas_col, col)
    elif isinstance(dtype, _NUMPY_INT16):
        col.setup.source = col_source_t.col_source_i16_numpy
        _dataframe_series_as_pybuf(pandas_col, col)
    elif isinstance(dtype, _NUMPY_UINT32):
        col.setup.source = col_source_t.col_source_u32_numpy
        _dataframe_series_as_pybuf(pandas_col, col)
    elif isinstance(dtype, _NUMPY_INT32):
        col.setup.source = col_source_t.col_source_i32_numpy
        _dataframe_series_as_pybuf(pandas_col, col)
    elif isinstance(dtype, _NUMPY_UINT64):
        col.setup.source = col_source_t.col_source_u64_numpy
        _dataframe_series_as_pybuf(pandas_col, col)
    elif isinstance(dtype, _NUMPY_INT64):
        col.setup.source = col_source_t.col_source_i64_numpy
        _dataframe_series_as_pybuf(pandas_col, col)
    elif isinstance(dtype, _PANDAS.UInt8Dtype):
        col.setup.source = col_source_t.col_source_u8_arrow
        _dataframe_series_as_arrow(pandas_col, col)
    elif isinstance(dtype, _PANDAS.Int8Dtype):
        col.setup.source = col_source_t.col_source_i8_arrow
        _dataframe_series_as_arrow(pandas_col, col)
    elif isinstance(dtype, _PANDAS.UInt16Dtype):
        col.setup.source = col_source_t.col_source_u16_arrow
        _dataframe_series_as_arrow(pandas_col, col)
    elif isinstance(dtype, _PANDAS.Int16Dtype):
        col.setup.source = col_source_t.col_source_i16_arrow
        _dataframe_series_as_arrow(pandas_col, col)
    elif isinstance(dtype, _PANDAS.UInt32Dtype):
        col.setup.source = col_source_t.col_source_u32_arrow
        _dataframe_series_as_arrow(pandas_col, col)
    elif isinstance(dtype, _PANDAS.Int32Dtype):
        col.setup.source = col_source_t.col_source_i32_arrow
        _dataframe_series_as_arrow(pandas_col, col)
    elif isinstance(dtype, _PANDAS.UInt64Dtype):
        col.setup.source = col_source_t.col_source_u64_arrow
        _dataframe_series_as_arrow(pandas_col, col)
    elif isinstance(dtype, _PANDAS.Int64Dtype):
        col.setup.source = col_source_t.col_source_i64_arrow
        _dataframe_series_as_arrow(pandas_col, col)
    elif isinstance(dtype, _NUMPY_FLOAT32):
        col.setup.source = col_source_t.col_source_f32_numpy
        _dataframe_series_as_pybuf(pandas_col, col)
    elif isinstance(dtype, _NUMPY_FLOAT64):
        col.setup.source = col_source_t.col_source_f64_numpy
        _dataframe_series_as_pybuf(pandas_col, col)
    elif isinstance(dtype, _PANDAS.Float32Dtype):
        col.setup.source = col_source_t.col_source_f32_arrow
        _dataframe_series_as_arrow(pandas_col, col)
    elif isinstance(dtype, _PANDAS.Float64Dtype):
        col.setup.source = col_source_t.col_source_f64_arrow
        _dataframe_series_as_arrow(pandas_col, col)
    elif isinstance(dtype, _PANDAS.StringDtype):
        if dtype.storage == 'pyarrow':
            _dataframe_series_as_arrow(pandas_col, col)
            if strncmp(col.setup.arrow_schema.format, _ARROW_FMT_UTF8_STRING, 1) == 0:
                col.setup.source = col_source_t.col_source_str_utf8_arrow
            elif strncmp(col.setup.arrow_schema.format, _ARROW_FMT_LRG_UTF8_STRING, 1) == 0:
                col.setup.source = col_source_t.col_source_str_lrg_utf8_arrow
            else:
                raise QuestDBError(
                    QuestDBErrorCode.BadDataFrame,
                    f'Unknown string dtype storage: {dtype.storage} ' +
                    f'for column {pandas_col.name} of dtype {dtype}. ' +
                    f'Format specifier: ' + repr(bytes(col.setup.arrow_schema.format).decode('latin-1')))
        elif dtype.storage == 'python':
            col.setup.source = col_source_t.col_source_str_pyobj
            _dataframe_series_as_pybuf(pandas_col, col)
        else:
            raise QuestDBError(
                QuestDBErrorCode.BadDataFrame,
                f'Unknown string dtype storage: f{dtype.storage} ' +
                f'for column {pandas_col.name} of dtype {dtype}.')
    elif isinstance(dtype, _PANDAS.CategoricalDtype):
        _dataframe_category_series_as_arrow(pandas_col, col)
    elif isinstance(dtype, _NUMPY_OBJECT):
        _dataframe_series_sniff_pyobj(pandas_col, col)
    elif isinstance(dtype, _PANDAS.ArrowDtype):
        _dataframe_series_resolve_arrow(
            pandas_col, dtype.pyarrow_dtype, col, qwp_planner)
    else:
        raise QuestDBError(
            QuestDBErrorCode.BadDataFrame,
            f'Unsupported dtype {dtype} for column {pandas_col.name!r}. ' +
            'Raise an issue if you think it should be supported: ' +
            'https://github.com/questdb/py-questdb-client/issues.')

cdef void_int _dataframe_resolve_target(
        PandasCol pandas_col, col_t* col, tuple field_targets) except -1:
    cdef col_target_t target
    cdef set target_sources
    if col.setup.meta_target in _DIRECT_META_TARGETS:
        col.setup.target = <col_target_t><int>col.setup.meta_target
        return 0
    for target in field_targets:
        target_sources = _TARGET_TO_SOURCES[target]
        if col.setup.source in target_sources:
            col.setup.target = target
            return 0
    if col.setup.source in _COLUMNAR_ONLY_PYOBJ_SOURCES:
        # `QuestDB.dataframe()` is named with the configuration that
        # reaches it: `questdb.connect()` takes `ws::` / `wss::` only,
        # so a `udp::` or ILP sender told to go there would find no
        # door. `Sender.row()` is the one that opens from where they
        # are, on any QWP protocol.
        raise QuestDBError(
            QuestDBErrorCode.BadDataFrame,
            f'Column {pandas_col.name!r} holds '
            f'{_PYOBJ_SOURCE_DESCR[col.setup.source]} objects, which the '
            f'row-serializing Sender.dataframe() cannot write on any '
            f'protocol. Pass the values to Sender.row(), which takes them '
            f'on a udp::, ws:: or wss:: sender, or write the frame with '
            f'QuestDB.dataframe() over a ws:: or wss:: configuration, '
            f'which sends it columnar.')
    raise QuestDBError(
        QuestDBErrorCode.BadDataFrame,
        f'Could not map column source type (code {col.setup.source} for ' +
        f'column {pandas_col.name!r} ' +
        f' ({pandas_col.dtype}) to any ILP type.')


cdef void _dataframe_init_cursor(col_t* col) noexcept nogil:
    col.cursor.chunk = col.setup.chunks.chunks
    col.cursor.chunk_index = 0
    while ((col.cursor.chunk_index < col.setup.chunks.n_chunks) and
            (col.cursor.chunk.length == 0)):
        col.cursor.chunk_index += 1
        col.cursor.chunk += 1
    col.cursor.offset = col.cursor.chunk.offset
    col.cursor.dictionary_large_offsets = (
        col.setup.arrow_schema.dictionary != NULL and
        strncmp(
            col.setup.arrow_schema.dictionary.format,
            _ARROW_FMT_LRG_UTF8_STRING,
            1) == 0)


cdef void_int _dataframe_resolve_cols(
        qdb_pystr_buf* b,
        list pandas_cols,
        col_t_arr* cols,
        bint* any_cols_need_gil_out,
        bint qwp_planner) except -1:
    cdef size_t index
    cdef size_t len_dataframe_cols = len(pandas_cols)
    cdef PandasCol pandas_col
    cdef col_t* col
    any_cols_need_gil_out[0] = False
    for index in range(len_dataframe_cols):
        pandas_col = pandas_cols[index]
        col = &cols.d[index]

        # The target is resolved in stages:
        # * We first assign all column `.meta_target`s to be fields.
        # * Then, depending on argument parsing some/none of the columns
        #   obtain a meta-target of "table", "symbol" or "at".
        # * Finally, based on the source, any remaining "meta_target_field"
        #   columns are converted to the appropriate target.
        #   See: _dataframe_resolve_col_targets_and_dc(..).
        col.setup.meta_target = meta_target_t.meta_target_field

        # We will sort columns later. The index will be used to achieve a stable
        # sort among columns with the same `.meta_target`.
        col.setup.orig_index = index

        _dataframe_resolve_source_and_buffers(pandas_col, col, qwp_planner)
        _dataframe_init_cursor(col)
        if col_source_needs_gil(col.setup.source):
            any_cols_need_gil_out[0] = True


cdef void_int _dataframe_resolve_cols_target_name_and_dc(
        qdb_pystr_buf* b,
        list pandas_cols,
        col_t_arr* cols,
        tuple field_targets) except -1:
    cdef size_t index
    cdef col_t* col
    cdef PandasCol pandas_col
    for index in range(cols.size):
        col = &cols.d[index]
        pandas_col = pandas_cols[index]
        _dataframe_resolve_target(pandas_col, col, field_targets)
        if col.setup.source not in _TARGET_TO_SOURCES[col.setup.target]:
            raise ValueError(
                f'Bad value: Column {pandas_col.name!r} ' +
                f'({pandas_col.dtype}) is not ' +
                f'supported as a {_TARGET_NAMES[col.setup.target]} column.')
        col.dispatch_code = <col_dispatch_code_t>(
            <int>col.setup.source + <int>col.setup.target)

        # Since we don't need to send the column names for 'table' and
        # 'at' columns, we don't need to validate and encode them as
        # column names. This allows unsupported names for these columns.
        if ((col.setup.meta_target != meta_target_t.meta_target_table) and
                (col.setup.meta_target != meta_target_t.meta_target_at)):
            str_to_column_name_copy(b, pandas_col.name, &col.name)


cdef int _dataframe_compare_cols(const void* lhs, const void* rhs) noexcept nogil:
    cdef col_t* lhs_col = <col_t*>lhs
    cdef col_t* rhs_col = <col_t*>rhs
    cdef int source_diff = lhs_col.setup.meta_target - rhs_col.setup.meta_target
    if source_diff != 0:
        return source_diff
    return <int>lhs_col.setup.orig_index - <int>rhs_col.setup.orig_index

# noinspection PyUnreachableCode
cdef void_int _dataframe_resolve_args(
        object df,
        object table_name,
        object table_name_col,
        object symbols,
        object at,
        qdb_pystr_buf* b,
        size_t col_count,
        line_sender_table_name* c_table_name_out,
        int64_t* at_value_out,
        col_t_arr* cols,
        bint* any_cols_need_gil_out,
        tuple field_targets) except -1:
    cdef ssize_t name_col
    cdef ssize_t at_col
    cdef object cols_meta
    cdef PandasCol pandas_col

    cdef list pandas_cols = [
        PandasCol(name, df.dtypes.iloc[index], series)
        for index, (name, series) in enumerate(df.items())]
    cdef bint qwp_planner = field_targets is _FIELD_TARGETS_QWP
    if qwp_planner:
        # The classifier reads the claim for one shape only: a bare
        # 16- or 32-byte Arrow column, which it refuses without one.
        cols_meta = _roundtrip_columns_meta(df)
        if cols_meta:
            for pandas_col in pandas_cols:
                pandas_col.claim_kind = _roundtrip_kind(
                    cols_meta.get(pandas_col.name))
    _dataframe_resolve_cols(
        b, pandas_cols, cols, any_cols_need_gil_out, qwp_planner)
    name_col = _dataframe_resolve_table_name(
        b,
        df,
        pandas_cols,
        cols,
        table_name,
        table_name_col,
        col_count,
        c_table_name_out)
    at_col = _dataframe_resolve_at(
        df, cols, at, col_count, at_value_out, qwp_planner)
    _dataframe_resolve_symbols(df, pandas_cols, cols, name_col, at_col, symbols)
    _dataframe_resolve_cols_target_name_and_dc(
        b, pandas_cols, cols, field_targets)
    qsort(cols.d, col_count, sizeof(col_t), _dataframe_compare_cols)


cdef void_int _dataframe_plan_build(
        qdb_pystr_buf* b,
        object df,
        object table_name,
        object table_name_col,
        object symbols,
        object at,
        dataframe_plan_t* plan,
        tuple field_targets) except -1:
    _dataframe_may_import_deps()
    _dataframe_check_is_dataframe(df)
    plan.row_count = len(df)
    if (len(df.columns) == 0) or (plan.row_count == 0):
        plan.col_count = 0
        return 0

    plan.col_count = len(df.columns)
    qdb_pystr_buf_clear(b)
    plan.cols = col_t_arr_new(plan.col_count)
    if plan.cols.d == NULL:
        raise MemoryError()
    _dataframe_resolve_args(
        df,
        table_name,
        table_name_col,
        symbols,
        at if not isinstance(at, ServerTimestampType) else None,
        b,
        plan.col_count,
        &plan.c_table_name,
        &plan.at_value,
        &plan.cols,
        &plan.any_cols_need_gil,
        field_targets)

    # Headers and table names stored in `b` are borrowed by the plan.
    # Serialization rewinds to this point for every row without dropping
    # those borrowed strings.
    plan.str_buf_marker = qdb_pystr_buf_tell(b)


cdef object _dataframe_plan_debug_str(const char* buf, size_t length):
    if buf == NULL:
        return None
    return PyUnicode_FromStringAndSize(buf, <Py_ssize_t>length)


def _debug_dataframe_plan(
        object df,
        *,
        object table_name=None,
        object table_name_col=None,
        object symbols='auto',
        object at=None):
    cdef qdb_pystr_buf* b = qdb_pystr_buf_new()
    cdef dataframe_plan_t plan = dataframe_plan_blank()
    cdef size_t col_index
    cdef col_t* col
    cdef list cols = []
    try:
        _dataframe_plan_build(
            b,
            df,
            table_name,
            table_name_col,
            symbols,
            at,
            &plan,
            _FIELD_TARGETS_ROW)
        for col_index in range(plan.col_count):
            col = &plan.cols.d[col_index]
            cols.append({
                'orig_index': col.setup.orig_index,
                'orig_name': df.columns[col.setup.orig_index],
                'target': _TARGET_NAMES[col.setup.target],
                'target_name': _dataframe_plan_debug_str(
                    col.name.buf,
                    col.name.len),
                'source_code': <int>col.setup.source,
                'dispatch_code': <int>col.dispatch_code,
            })
        if plan.at_value == _AT_IS_SERVER_NOW:
            at_value = 'server_now'
        elif plan.at_value == _AT_IS_SET_BY_COLUMN:
            at_value = 'column'
        else:
            at_value = plan.at_value
        return {
            'row_count': plan.row_count,
            'col_count': plan.col_count,
            'fixed_table_name': _dataframe_plan_debug_str(
                plan.c_table_name.buf,
                plan.c_table_name.len),
            'at_value': at_value,
            'any_cols_need_gil': bool(plan.any_cols_need_gil),
            'cols': cols,
        }
    finally:
        dataframe_plan_release(&plan)
        qdb_pystr_buf_free(b)


cdef inline bint _dataframe_arrow_get_bool(col_cursor_t* cursor) noexcept nogil:
    return (
        (<uint8_t*>cursor.chunk.buffers[1])[cursor.offset // 8] &
        (1 << (cursor.offset % 8))
    )


cdef inline bint _dataframe_arrow_is_valid(col_cursor_t* cursor) noexcept nogil:
    """Check if the value is set according to the validity bitmap."""
    return (
        cursor.chunk.null_count == 0 or
        (
            (<uint8_t*>cursor.chunk.buffers[0])[cursor.offset // 8] &
            (1 << (cursor.offset % 8))
        )
    )


cdef inline void _dataframe_arrow_get_cat_value(
        col_cursor_t* cursor, 
        size_t key,
        size_t* len_out,
        const char** buf_out) noexcept nogil:
    cdef int32_t* value_index_access
    cdef int64_t* value_lrg_index_access
    cdef int32_t value_begin
    cdef int64_t value_lrg_begin
    cdef uint8_t* value_char_access
    value_char_access = <uint8_t*>cursor.chunk.dictionary.buffers[2]
    if cursor.dictionary_large_offsets:
        value_lrg_index_access = <int64_t*>cursor.chunk.dictionary.buffers[1]
        value_lrg_begin = value_lrg_index_access[key]
        len_out[0] = <size_t>(
            value_lrg_index_access[key + 1] - value_lrg_begin)
        buf_out[0] = <const char*>&value_char_access[
            <size_t>value_lrg_begin]
    else:
        value_index_access = <int32_t*>cursor.chunk.dictionary.buffers[1]
        value_begin = value_index_access[key]
        len_out[0] = value_index_access[key + 1] - value_begin
        buf_out[0] = <const char*>&value_char_access[value_begin]


cdef inline bint _dataframe_arrow_get_cat_i8(
        col_cursor_t* cursor, size_t* len_out, const char** buf_out) noexcept nogil:
    cdef bint valid = _dataframe_arrow_is_valid(cursor)
    cdef int8_t* key_access
    cdef int8_t key
    if valid:
        key_access = <int8_t*>cursor.chunk.buffers[1]
        key = key_access[cursor.offset]
        _dataframe_arrow_get_cat_value(cursor, <size_t>key, len_out, buf_out)
    return valid


cdef inline bint _dataframe_arrow_get_cat_i16(
        col_cursor_t* cursor, size_t* len_out, const char** buf_out) noexcept nogil:
    cdef bint valid = _dataframe_arrow_is_valid(cursor)
    cdef int16_t* key_access
    cdef int16_t key
    if valid:
        key_access = <int16_t*>cursor.chunk.buffers[1]
        key = key_access[cursor.offset]
        _dataframe_arrow_get_cat_value(cursor, <size_t>key, len_out, buf_out)
    return valid


cdef inline bint _dataframe_arrow_get_cat_i32(
        col_cursor_t* cursor, size_t* len_out, const char** buf_out) noexcept nogil:
    cdef bint valid = _dataframe_arrow_is_valid(cursor)
    cdef int32_t* key_access
    cdef int32_t key
    if valid:
        key_access = <int32_t*>cursor.chunk.buffers[1]
        key = key_access[cursor.offset]
        _dataframe_arrow_get_cat_value(cursor, <size_t>key, len_out, buf_out)
    return valid


cdef inline bint _dataframe_arrow_str_utf8(
        col_cursor_t* cursor,
        size_t* len_out,
        const char** buf_out) noexcept nogil:
    cdef int32_t* index_access
    cdef uint8_t* char_access
    cdef int32_t begin
    cdef bint valid = _dataframe_arrow_is_valid(cursor)
    if valid:
        index_access = <int32_t*>cursor.chunk.buffers[1]
        char_access = <uint8_t*>cursor.chunk.buffers[2]
        begin = index_access[cursor.offset]
        len_out[0] = index_access[cursor.offset + 1] - begin
        buf_out[0] = <const char*>&char_access[begin]
    return valid

cdef inline bint _dataframe_arrow_str_utf8_lrg(
        col_cursor_t* cursor,
        size_t* len_out,
        const char** buf_out) noexcept nogil:
    cdef int64_t* index_access
    cdef uint8_t* char_access
    cdef int64_t begin
    cdef bint valid = _dataframe_arrow_is_valid(cursor)
    if valid:
        index_access = <int64_t*>cursor.chunk.buffers[1]
        char_access = <uint8_t*>cursor.chunk.buffers[2]
        begin = index_access[cursor.offset]
        len_out[0] = index_access[cursor.offset + 1] - begin
        buf_out[0] = <const char*>&char_access[begin]
    return valid


cdef inline void_int _dataframe_cell_str_pyobj_to_utf8(
        qdb_pystr_buf* b,
        col_cursor_t* cursor,
        bint* valid_out,
        line_sender_utf8* utf8_out) except -1: 
    cdef PyObject** access = <PyObject**>cursor.chunk.buffers[1]
    cdef PyObject* cell = access[cursor.offset]
    if PyUnicode_CheckExact(cell):
        str_to_utf8(b, cell, utf8_out)
        valid_out[0] = True
    elif _dataframe_is_null_pyobj(cell):
        valid_out[0] = False
    else:
        raise ValueError(
            'Expected a string, ' +
            f'got an object of type {_fqn(type(<object>cell))}.')


cdef void_int _dataframe_serialize_cell_table__str_pyobj(
        line_sender_buffer* ls_buf,
        qdb_pystr_buf* b,
        col_t* col) except -1:
    cdef line_sender_error* err = NULL
    cdef PyObject** access = <PyObject**>col.cursor.chunk.buffers[1]
    cdef PyObject* cell = access[col.cursor.offset]
    cdef line_sender_table_name c_table_name
    if not PyUnicode_CheckExact(cell):
        if _dataframe_is_null_pyobj(cell):
            raise ValueError('Expected a table name, got a null value')
        else:
            raise ValueError(
                'Expected a table name (str object), ' +
                f'got an object of type {_fqn(type(<object>cell))}.')
    str_to_table_name(b, cell, &c_table_name)
    if not line_sender_buffer_table(ls_buf, c_table_name, &err):
        raise c_err_to_py(err)


cdef void_int _dataframe_serialize_cell_table__str_utf8_arrow(
        line_sender_buffer* ls_buf,
        qdb_pystr_buf* b,
        col_t* col,
        PyThreadState** gs) except -1:
    cdef line_sender_error* err = NULL
    cdef size_t c_len
    cdef const char* buf
    cdef line_sender_table_name c_table_name
    if _dataframe_arrow_str_utf8(&col.cursor, &c_len, &buf):
        if not line_sender_table_name_init(&c_table_name, c_len, buf, &err):
            _ensure_has_gil(gs)
            raise c_err_to_py(err)
        if not line_sender_buffer_table(ls_buf, c_table_name, &err):
            _ensure_has_gil(gs)
            raise c_err_to_py(err)
    else:
        _ensure_has_gil(gs)
        raise ValueError('Table name cannot be null')

cdef void_int _dataframe_serialize_cell_table__str_lrg_utf8_arrow(
        line_sender_buffer* ls_buf,
        qdb_pystr_buf* b,
        col_t* col,
        PyThreadState** gs) except -1:
    cdef line_sender_error* err = NULL
    cdef size_t c_len
    cdef const char* buf
    cdef line_sender_table_name c_table_name
    if _dataframe_arrow_str_utf8_lrg(&col.cursor, &c_len, &buf):
        if not line_sender_table_name_init(&c_table_name, c_len, buf, &err):
            _ensure_has_gil(gs)
            raise c_err_to_py(err)
        if not line_sender_buffer_table(ls_buf, c_table_name, &err):
            _ensure_has_gil(gs)
            raise c_err_to_py(err)
    else:
        _ensure_has_gil(gs)
        raise ValueError('Table name cannot be null')


cdef void_int _dataframe_serialize_cell_table__str_i8_cat(
        line_sender_buffer* ls_buf,
        qdb_pystr_buf* b,
        col_t* col,
        PyThreadState** gs) except -1:
    cdef line_sender_error* err = NULL
    cdef size_t c_len
    cdef const char* c_buf
    cdef line_sender_table_name c_table_name
    if _dataframe_arrow_get_cat_i8(&col.cursor, &c_len, &c_buf):
        if not line_sender_table_name_init(&c_table_name, c_len, c_buf, &err):
            _ensure_has_gil(gs)
            raise c_err_to_py(err)
        if not line_sender_buffer_table(ls_buf, c_table_name, &err):
            _ensure_has_gil(gs)
            raise c_err_to_py(err)
    else:
        _ensure_has_gil(gs)
        raise ValueError('Table name cannot be null')


cdef void_int _dataframe_serialize_cell_table__str_i16_cat(
        line_sender_buffer* ls_buf,
        qdb_pystr_buf* b,
        col_t* col,
        PyThreadState** gs) except -1:
    cdef line_sender_error* err = NULL
    cdef size_t c_len
    cdef const char* c_buf
    cdef line_sender_table_name c_table_name
    if _dataframe_arrow_get_cat_i16(&col.cursor, &c_len, &c_buf):
        if not line_sender_table_name_init(&c_table_name, c_len, c_buf, &err):
            _ensure_has_gil(gs)
            raise c_err_to_py(err)
        if not line_sender_buffer_table(ls_buf, c_table_name, &err):
            _ensure_has_gil(gs)
            raise c_err_to_py(err)
    else:
        _ensure_has_gil(gs)
        raise ValueError('Table name cannot be null')


cdef void_int _dataframe_serialize_cell_table__str_i32_cat(
        line_sender_buffer* ls_buf,
        qdb_pystr_buf* b,
        col_t* col,
        PyThreadState** gs) except -1:
    cdef line_sender_error* err = NULL
    cdef size_t c_len
    cdef const char* c_buf
    cdef line_sender_table_name c_table_name
    if _dataframe_arrow_get_cat_i32(&col.cursor, &c_len, &c_buf):
        if not line_sender_table_name_init(&c_table_name, c_len, c_buf, &err):
            _ensure_has_gil(gs)
            raise c_err_to_py(err)
        if not line_sender_buffer_table(ls_buf, c_table_name, &err):
            _ensure_has_gil(gs)
            raise c_err_to_py(err)
    else:
        _ensure_has_gil(gs)
        raise ValueError('Table name cannot be null')


cdef void_int _dataframe_serialize_cell_symbol__str_pyobj(
        line_sender_buffer* ls_buf,
        qdb_pystr_buf* b,
        col_t* col) except -1:
    cdef line_sender_error* err = NULL
    cdef bint valid = False
    cdef line_sender_utf8 utf8
    _dataframe_cell_str_pyobj_to_utf8(b, &col.cursor, &valid, &utf8)
    if valid and not line_sender_buffer_symbol(ls_buf, col.name, utf8, &err):
        raise c_err_to_py(err)


cdef void_int _dataframe_serialize_cell_symbol__str_utf8_arrow(
        line_sender_buffer* ls_buf,
        qdb_pystr_buf* b,
        col_t* col,
        PyThreadState** gs) except -1:
    cdef line_sender_error* err = NULL
    cdef line_sender_utf8 utf8
    if _dataframe_arrow_str_utf8(&col.cursor, &utf8.len, &utf8.buf):
        if not line_sender_buffer_symbol(ls_buf, col.name, utf8, &err):
            _ensure_has_gil(gs)
            raise c_err_to_py(err)

cdef void_int _dataframe_serialize_cell_symbol__str_lrg_utf8_arrow(
        line_sender_buffer* ls_buf,
        qdb_pystr_buf* b,
        col_t* col,
        PyThreadState** gs) except -1:
    cdef line_sender_error* err = NULL
    cdef line_sender_utf8 utf8
    if _dataframe_arrow_str_utf8_lrg(&col.cursor, &utf8.len, &utf8.buf):
        if not line_sender_buffer_symbol(ls_buf, col.name, utf8, &err):
            _ensure_has_gil(gs)
            raise c_err_to_py(err)


cdef void_int _dataframe_serialize_cell_symbol__str_i8_cat(
        line_sender_buffer* ls_buf,
        qdb_pystr_buf* b,
        col_t* col,
        PyThreadState** gs) except -1:
    cdef line_sender_error* err = NULL
    cdef line_sender_utf8 utf8
    if _dataframe_arrow_get_cat_i8(&col.cursor, &utf8.len, &utf8.buf):
        if not line_sender_buffer_symbol(ls_buf, col.name, utf8, &err):
            _ensure_has_gil(gs)
            raise c_err_to_py(err)


cdef void_int _dataframe_serialize_cell_symbol__str_i16_cat(
        line_sender_buffer* ls_buf,
        qdb_pystr_buf* b,
        col_t* col,
        PyThreadState** gs) except -1:
    cdef line_sender_error* err = NULL
    cdef line_sender_utf8 utf8
    if _dataframe_arrow_get_cat_i16(&col.cursor, &utf8.len, &utf8.buf):
        if not line_sender_buffer_symbol(ls_buf, col.name, utf8, &err):
            _ensure_has_gil(gs)
            raise c_err_to_py(err)


cdef void_int _dataframe_serialize_cell_symbol__str_i32_cat(
        line_sender_buffer* ls_buf,
        qdb_pystr_buf* b,
        col_t* col,
        PyThreadState** gs) except -1:
    cdef line_sender_error* err = NULL
    cdef line_sender_utf8 utf8
    if _dataframe_arrow_get_cat_i32(&col.cursor, &utf8.len, &utf8.buf):
        if not line_sender_buffer_symbol(ls_buf, col.name, utf8, &err):
            _ensure_has_gil(gs)
            raise c_err_to_py(err)


cdef void_int _dataframe_serialize_cell_column_bool__bool_pyobj(
        line_sender_buffer* ls_buf,
        qdb_pystr_buf* b,
        col_t* col) except -1:
    cdef line_sender_error* err = NULL
    cdef PyObject** access = <PyObject**>col.cursor.chunk.buffers[1]
    cdef PyObject* cell = access[col.cursor.offset]
    if PyBool_Check(cell):
        if not line_sender_buffer_column_bool(
                ls_buf, col.name, cell == Py_True, &err):
            raise c_err_to_py(err)
    elif _dataframe_is_null_pyobj(cell):
        raise ValueError('Cannot insert null values into a boolean column.')
    else:
        raise ValueError(
            'Expected an object of type bool, got a ' +
            _fqn(type(<object>cell)) + '.')


cdef void_int _dataframe_serialize_cell_column_bool__bool_numpy(
        line_sender_buffer* ls_buf,
        qdb_pystr_buf* b,
        col_t* col,
        PyThreadState** gs) except -1:
    cdef line_sender_error* err = NULL
    cdef uint8_t* access = <uint8_t*>col.cursor.chunk.buffers[1]
    cdef uint8_t cell = access[col.cursor.offset]
    if not line_sender_buffer_column_bool(ls_buf, col.name, not not cell, &err):
        _ensure_has_gil(gs)
        raise c_err_to_py(err)


cdef void_int _dataframe_serialize_cell_column_bool__bool_arrow(
        line_sender_buffer* ls_buf,
        qdb_pystr_buf* b,
        col_t* col,
        PyThreadState** gs) except -1:
    cdef line_sender_error* err = NULL
    cdef bint valid = _dataframe_arrow_is_valid(&col.cursor)
    cdef bint value
    if valid:
        value = _dataframe_arrow_get_bool(&col.cursor)
        if not line_sender_buffer_column_bool(ls_buf, col.name, value, &err):
            _ensure_has_gil(gs)
            raise c_err_to_py(err)
    else:
        _ensure_has_gil(gs)
        raise ValueError('Cannot insert null values into a boolean column.')


cdef void_int _dataframe_serialize_cell_column_i64__int_pyobj(
        line_sender_buffer* ls_buf,
        qdb_pystr_buf* b,
        col_t* col) except -1:
    cdef line_sender_error* err = NULL
    cdef PyObject** access = <PyObject**>col.cursor.chunk.buffers[1]
    cdef PyObject* cell = access[col.cursor.offset]
    cdef int64_t value
    if PyLong_CheckExact(cell):
        value = PyLong_AsLongLong(cell)
        if not line_sender_buffer_column_i64(ls_buf, col.name, value, &err):
            raise c_err_to_py(err)
    elif _dataframe_is_null_pyobj(cell):
        pass
    else:
        raise ValueError(
            'Expected an object of type int, got an object of type ' +
            _fqn(type(<object>cell)) + '.')


cdef void_int _dataframe_serialize_cell_column_i64__u8_numpy(
        line_sender_buffer* ls_buf,
        qdb_pystr_buf* b,
        col_t* col,
        PyThreadState** gs) except -1:
    cdef line_sender_error* err = NULL
    cdef uint8_t* access = <uint8_t*>col.cursor.chunk.buffers[1]
    cdef uint8_t cell = access[col.cursor.offset]
    if not line_sender_buffer_column_i64(ls_buf, col.name, <int64_t>cell, &err):
        _ensure_has_gil(gs)
        raise c_err_to_py(err)


cdef void_int _dataframe_serialize_cell_column_i64__i8_numpy(
        line_sender_buffer* ls_buf,
        qdb_pystr_buf* b,
        col_t* col,
        PyThreadState** gs) except -1:
    cdef line_sender_error* err = NULL
    cdef int8_t* access = <int8_t*>col.cursor.chunk.buffers[1]
    cdef int8_t cell = access[col.cursor.offset]
    if not line_sender_buffer_column_i64(ls_buf, col.name, <int64_t>cell, &err):
        _ensure_has_gil(gs)
        raise c_err_to_py(err)


cdef void_int _dataframe_serialize_cell_column_i64__u16_numpy(
        line_sender_buffer* ls_buf,
        qdb_pystr_buf* b,
        col_t* col,
        PyThreadState** gs) except -1:
    cdef line_sender_error* err = NULL
    cdef uint16_t* access = <uint16_t*>col.cursor.chunk.buffers[1]
    cdef uint16_t cell = access[col.cursor.offset]
    if not line_sender_buffer_column_i64(ls_buf, col.name, <int64_t>cell, &err):
        _ensure_has_gil(gs)
        raise c_err_to_py(err)


cdef void_int _dataframe_serialize_cell_column_i64__i16_numpy(
        line_sender_buffer* ls_buf,
        qdb_pystr_buf* b,
        col_t* col,
        PyThreadState** gs) except -1:
    cdef line_sender_error* err = NULL
    cdef int16_t* access = <int16_t*>col.cursor.chunk.buffers[1]
    cdef int16_t cell = access[col.cursor.offset]
    if not line_sender_buffer_column_i64(ls_buf, col.name, <int64_t>cell, &err):
        _ensure_has_gil(gs)
        raise c_err_to_py(err)


cdef void_int _dataframe_serialize_cell_column_i64__u32_numpy(
        line_sender_buffer* ls_buf,
        qdb_pystr_buf* b,
        col_t* col,
        PyThreadState** gs) except -1:
    cdef line_sender_error* err = NULL
    cdef uint32_t* access = <uint32_t*>col.cursor.chunk.buffers[1]
    cdef uint32_t cell = access[col.cursor.offset]
    if not line_sender_buffer_column_i64(ls_buf, col.name, <int64_t>cell, &err):
        _ensure_has_gil(gs)
        raise c_err_to_py(err)


cdef void_int _dataframe_serialize_cell_column_i64__i32_numpy(
        line_sender_buffer* ls_buf,
        qdb_pystr_buf* b,
        col_t* col,
        PyThreadState** gs) except -1:
    cdef line_sender_error* err = NULL
    cdef int32_t* access = <int32_t*>col.cursor.chunk.buffers[1]
    cdef int32_t cell = access[col.cursor.offset]
    if not line_sender_buffer_column_i64(ls_buf, col.name, <int64_t>cell, &err):
        _ensure_has_gil(gs)
        raise c_err_to_py(err)


cdef void_int _dataframe_serialize_cell_column_i64__u64_numpy(
        line_sender_buffer* ls_buf,
        qdb_pystr_buf* b,
        col_t* col,
        PyThreadState** gs) except -1:
    cdef line_sender_error* err = NULL
    cdef uint64_t* access = <uint64_t*>col.cursor.chunk.buffers[1]
    cdef uint64_t cell = access[col.cursor.offset]
    if cell > <uint64_t>INT64_MAX:
        _ensure_has_gil(gs)
        raise OverflowError('uint64 value too large for int64 column type.')
    if not line_sender_buffer_column_i64(ls_buf, col.name, <int64_t>cell, &err):
        _ensure_has_gil(gs)
        raise c_err_to_py(err)


cdef void_int _dataframe_serialize_cell_column_i64__i64_numpy(
        line_sender_buffer* ls_buf,
        qdb_pystr_buf* b,
        col_t* col,
        PyThreadState** gs) except -1:
    cdef line_sender_error* err = NULL
    cdef int64_t* access = <int64_t*>col.cursor.chunk.buffers[1]
    cdef int64_t cell = access[col.cursor.offset]
    if not line_sender_buffer_column_i64(ls_buf, col.name, cell, &err):
        _ensure_has_gil(gs)
        raise c_err_to_py(err)


cdef void_int _dataframe_serialize_cell_column_i64__u8_arrow(
        line_sender_buffer* ls_buf,
        qdb_pystr_buf* b,
        col_t* col,
        PyThreadState** gs) except -1:
    cdef line_sender_error* err = NULL
    cdef bint valid = _dataframe_arrow_is_valid(&col.cursor)
    cdef uint8_t* access
    if valid:
        access = <uint8_t*>col.cursor.chunk.buffers[1]
        if not line_sender_buffer_column_i64(
                ls_buf,
                col.name,
                <int64_t>access[col.cursor.offset],
                &err):
            _ensure_has_gil(gs)
            raise c_err_to_py(err)


cdef void_int _dataframe_serialize_cell_column_i64__i8_arrow(
        line_sender_buffer* ls_buf,
        qdb_pystr_buf* b,
        col_t* col,
        PyThreadState** gs) except -1:
    cdef line_sender_error* err = NULL
    cdef bint valid = _dataframe_arrow_is_valid(&col.cursor)
    cdef int8_t* access
    if valid:
        access = <int8_t*>col.cursor.chunk.buffers[1]
        if not line_sender_buffer_column_i64(
                ls_buf,
                col.name,
                <int64_t>access[col.cursor.offset],
                &err):
            _ensure_has_gil(gs)
            raise c_err_to_py(err)


cdef void_int _dataframe_serialize_cell_column_i64__u16_arrow(
        line_sender_buffer* ls_buf,
        qdb_pystr_buf* b,
        col_t* col,
        PyThreadState** gs) except -1:
    cdef line_sender_error* err = NULL
    cdef bint valid = _dataframe_arrow_is_valid(&col.cursor)
    cdef uint16_t* access
    if valid:
        access = <uint16_t*>col.cursor.chunk.buffers[1]
        if not line_sender_buffer_column_i64(
                ls_buf,
                col.name,
                <int64_t>access[col.cursor.offset],
                &err):
            _ensure_has_gil(gs)
            raise c_err_to_py(err)


cdef void_int _dataframe_serialize_cell_column_i64__i16_arrow(
        line_sender_buffer* ls_buf,
        qdb_pystr_buf* b,
        col_t* col,
        PyThreadState** gs) except -1:
    cdef line_sender_error* err = NULL
    cdef bint valid = _dataframe_arrow_is_valid(&col.cursor)
    cdef int16_t* access
    if valid:
        access = <int16_t*>col.cursor.chunk.buffers[1]
        if not line_sender_buffer_column_i64(
                ls_buf,
                col.name,
                <int64_t>access[col.cursor.offset],
                &err):
            _ensure_has_gil(gs)
            raise c_err_to_py(err)


cdef void_int _dataframe_serialize_cell_column_i64__u32_arrow(
        line_sender_buffer* ls_buf,
        qdb_pystr_buf* b,
        col_t* col,
        PyThreadState** gs) except -1:
    cdef line_sender_error* err = NULL
    cdef bint valid = _dataframe_arrow_is_valid(&col.cursor)
    cdef uint32_t* access
    if valid:
        access = <uint32_t*>col.cursor.chunk.buffers[1]
        if not line_sender_buffer_column_i64(
                ls_buf,
                col.name,
                <int64_t>access[col.cursor.offset],
                &err):
            _ensure_has_gil(gs)
            raise c_err_to_py(err)


cdef void_int _dataframe_serialize_cell_column_i64__i32_arrow(
        line_sender_buffer* ls_buf,
        qdb_pystr_buf* b,
        col_t* col,
        PyThreadState** gs) except -1:
    cdef line_sender_error* err = NULL
    cdef bint valid = _dataframe_arrow_is_valid(&col.cursor)
    cdef int32_t* access
    if valid:
        access = <int32_t*>col.cursor.chunk.buffers[1]
        if not line_sender_buffer_column_i64(
                ls_buf,
                col.name,
                <int64_t>access[col.cursor.offset],
                &err):
            _ensure_has_gil(gs)
            raise c_err_to_py(err)


cdef void_int _dataframe_serialize_cell_column_i64__u64_arrow(
        line_sender_buffer* ls_buf,
        qdb_pystr_buf* b,
        col_t* col,
        PyThreadState** gs) except -1:
    cdef line_sender_error* err = NULL
    cdef bint valid = _dataframe_arrow_is_valid(&col.cursor)
    cdef uint64_t* access
    cdef uint64_t cell
    if valid:
        access = <uint64_t*>col.cursor.chunk.buffers[1]
        cell = access[col.cursor.offset]
        if cell > <uint64_t>INT64_MAX:
            _ensure_has_gil(gs)
            raise OverflowError('uint64 value too large for int64 column type.')
        if not line_sender_buffer_column_i64(
                ls_buf,
                col.name,
                <int64_t>cell,
                &err):
            _ensure_has_gil(gs)
            raise c_err_to_py(err)


cdef void_int _dataframe_serialize_cell_column_i64__i64_arrow(
        line_sender_buffer* ls_buf,
        qdb_pystr_buf* b,
        col_t* col,
        PyThreadState** gs) except -1:
    cdef line_sender_error* err = NULL
    cdef bint valid = _dataframe_arrow_is_valid(&col.cursor)
    cdef int64_t* access
    if valid:
        access = <int64_t*>col.cursor.chunk.buffers[1]
        if not line_sender_buffer_column_i64(
                ls_buf,
                col.name,
                access[col.cursor.offset],
                &err):
            _ensure_has_gil(gs)
            raise c_err_to_py(err)


cdef void_int _dataframe_serialize_cell_column_f64__float_pyobj(
        line_sender_buffer* ls_buf,
        qdb_pystr_buf* b,
        col_t* col) except -1:
    cdef line_sender_error* err = NULL
    cdef PyObject** access = <PyObject**>col.cursor.chunk.buffers[1]
    cdef PyObject* cell = access[col.cursor.offset]
    cdef double value
    if PyFloat_CheckExact(cell):
        value = PyFloat_AS_DOUBLE(cell)
        if not line_sender_buffer_column_f64(ls_buf, col.name, value, &err):
            raise c_err_to_py(err)
    elif _dataframe_is_null_pyobj(cell):
        pass
    else:
        raise ValueError(
            'Expected an object of type float, got an object of type ' +
            _fqn(type(<object>cell)) + '.')


cdef void_int _dataframe_serialize_cell_column_f64__f32_numpy(
        line_sender_buffer* ls_buf,
        qdb_pystr_buf* b,
        col_t* col,
        PyThreadState** gs) except -1:
    cdef line_sender_error* err = NULL
    # Note: This is the C `float` type, not the Python `float` type.
    cdef float* access = <float*>col.cursor.chunk.buffers[1]
    cdef float cell = access[col.cursor.offset]
    if not line_sender_buffer_column_f64(ls_buf, col.name, <double>cell, &err):
        _ensure_has_gil(gs)
        raise c_err_to_py(err)


cdef void_int _dataframe_serialize_cell_column_f64__f64_numpy(
        line_sender_buffer* ls_buf,
        qdb_pystr_buf* b,
        col_t* col,
        PyThreadState** gs) except -1:
    cdef line_sender_error* err = NULL
    cdef double* access = <double*>col.cursor.chunk.buffers[1]
    cdef double cell = access[col.cursor.offset]
    if not line_sender_buffer_column_f64(ls_buf, col.name, cell, &err):
        _ensure_has_gil(gs)
        raise c_err_to_py(err)


cdef void_int _dataframe_serialize_cell_column_f64__f32_arrow(
        line_sender_buffer* ls_buf,
        qdb_pystr_buf* b,
        col_t* col,
        PyThreadState** gs) except -1:
    cdef line_sender_error* err = NULL
    cdef bint valid = _dataframe_arrow_is_valid(&col.cursor)
    cdef float* access
    if valid:
        access = <float*>col.cursor.chunk.buffers[1]
        if not line_sender_buffer_column_f64(
                ls_buf,
                col.name,
                <double>access[col.cursor.offset],
                &err):
            _ensure_has_gil(gs)
            raise c_err_to_py(err)


cdef void_int _dataframe_serialize_cell_column_f64__f64_arrow(
        line_sender_buffer* ls_buf,
        qdb_pystr_buf* b,
        col_t* col,
        PyThreadState** gs) except -1:
    cdef line_sender_error* err = NULL
    cdef bint valid = _dataframe_arrow_is_valid(&col.cursor)
    cdef double* access
    if valid:
        access = <double*>col.cursor.chunk.buffers[1]
        if not line_sender_buffer_column_f64(
                ls_buf,
                col.name,
                access[col.cursor.offset],
                &err):
            _ensure_has_gil(gs)
            raise c_err_to_py(err)


cdef void_int _dataframe_serialize_cell_column_str__str_pyobj(
        line_sender_buffer* ls_buf,
        qdb_pystr_buf* b,
        col_t* col) except -1:
    cdef line_sender_error* err = NULL
    cdef bint valid = False
    cdef line_sender_utf8 utf8
    _dataframe_cell_str_pyobj_to_utf8(b, &col.cursor,  &valid, &utf8)
    if valid and not line_sender_buffer_column_str(
            ls_buf, col.name, utf8, &err):
        raise c_err_to_py(err)


cdef void_int _dataframe_serialize_cell_column_str__str_utf8_arrow(
        line_sender_buffer* ls_buf,
        qdb_pystr_buf* b,
        col_t* col,
        PyThreadState** gs) except -1:
    cdef line_sender_error* err = NULL
    cdef line_sender_utf8 utf8
    if _dataframe_arrow_str_utf8(&col.cursor, &utf8.len, &utf8.buf):
        if not line_sender_buffer_column_str(ls_buf, col.name, utf8, &err):
            _ensure_has_gil(gs)
            raise c_err_to_py(err)

cdef void_int _dataframe_serialize_cell_column_str__str_lrg_utf8_arrow(
        line_sender_buffer* ls_buf,
        qdb_pystr_buf* b,
        col_t* col,
        PyThreadState** gs) except -1:
    cdef line_sender_error* err = NULL
    cdef line_sender_utf8 utf8
    if _dataframe_arrow_str_utf8_lrg(&col.cursor, &utf8.len, &utf8.buf):
        if not line_sender_buffer_column_str(ls_buf, col.name, utf8, &err):
            _ensure_has_gil(gs)
            raise c_err_to_py(err)


cdef void_int _dataframe_serialize_cell_column_str__str_i8_cat(
        line_sender_buffer* ls_buf,
        qdb_pystr_buf* b,
        col_t* col,
        PyThreadState** gs) except -1:
    cdef line_sender_error* err = NULL
    cdef line_sender_utf8 utf8
    if _dataframe_arrow_get_cat_i8(&col.cursor, &utf8.len, &utf8.buf):
        if not line_sender_buffer_column_str(ls_buf, col.name, utf8, &err):
            _ensure_has_gil(gs)
            raise c_err_to_py(err)


cdef void_int _dataframe_serialize_cell_column_str__str_i16_cat(
        line_sender_buffer* ls_buf,
        qdb_pystr_buf* b,
        col_t* col,
        PyThreadState** gs) except -1:
    cdef line_sender_error* err = NULL
    cdef line_sender_utf8 utf8
    if _dataframe_arrow_get_cat_i16(&col.cursor, &utf8.len, &utf8.buf):
        if not line_sender_buffer_column_str(ls_buf, col.name, utf8, &err):
            _ensure_has_gil(gs)
            raise c_err_to_py(err)


cdef void_int _dataframe_serialize_cell_column_str__str_i32_cat(
        line_sender_buffer* ls_buf,
        qdb_pystr_buf* b,
        col_t* col,
        PyThreadState** gs) except -1:
    cdef line_sender_error* err = NULL
    cdef line_sender_utf8 utf8
    if _dataframe_arrow_get_cat_i32(&col.cursor, &utf8.len, &utf8.buf):
        if not line_sender_buffer_column_str(ls_buf, col.name, utf8, &err):
            _ensure_has_gil(gs)
            raise c_err_to_py(err)


cdef void_int _dataframe_serialize_cell_column_ts__dt64ns_numpy(
        line_sender_buffer* ls_buf,
        qdb_pystr_buf* b,
        col_t* col,
        PyThreadState** gs) except -1:
    cdef line_sender_error* err = NULL
    cdef int64_t* access = <int64_t*>col.cursor.chunk.buffers[1]
    cdef int64_t cell = access[col.cursor.offset]
    if cell != _NAT:
        if not line_sender_buffer_column_ts_nanos(ls_buf, col.name, cell, &err):
            _ensure_has_gil(gs)
            raise c_err_to_py(err)


cdef void_int _dataframe_serialize_cell_column_ts__dt64us_numpy(
        line_sender_buffer* ls_buf,
        qdb_pystr_buf* b,
        col_t* col,
        PyThreadState** gs) except -1:
    cdef line_sender_error* err = NULL
    cdef int64_t* access = <int64_t*>col.cursor.chunk.buffers[1]
    cdef int64_t cell = access[col.cursor.offset]
    if cell != _NAT:
        if not line_sender_buffer_column_ts_micros(ls_buf, col.name, cell, &err):
            _ensure_has_gil(gs)
            raise c_err_to_py(err)


cdef void_int _dataframe_serialize_cell_column_ts__datetime_pyobj(
        line_sender_buffer* ls_buf,
        qdb_pystr_buf* b,
        col_t* col) except -1:
    cdef line_sender_error* err = NULL
    cdef PyObject** access = <PyObject**>col.cursor.chunk.buffers[1]
    cdef PyObject* cell = access[col.cursor.offset]
    cdef object dt
    cdef object delta
    cdef int64_t micros
    if _dataframe_is_null_pyobj(cell):
        return 0
    if not isinstance(<object>cell, cp_datetime):
        raise ValueError(
            'Expected an object of type datetime, got an object of type ' +
            _fqn(type(<object>cell)) + '.')
    dt = <object>cell
    if dt.tzinfo is None:
        micros = (
            _days_from_civil(
                PyDateTime_GET_YEAR(dt),
                PyDateTime_GET_MONTH(dt),
                PyDateTime_GET_DAY(dt)) * <int64_t>86_400_000_000
            + <int64_t>PyDateTime_DATE_GET_HOUR(dt) * <int64_t>3_600_000_000
            + <int64_t>PyDateTime_DATE_GET_MINUTE(dt) * 60_000_000
            + <int64_t>PyDateTime_DATE_GET_SECOND(dt) * 1_000_000
            + <int64_t>PyDateTime_DATE_GET_MICROSECOND(dt))
    else:
        delta = dt - _EPOCH_AWARE_UTC
        micros = (
            <int64_t>delta.days * <int64_t>86_400_000_000
            + <int64_t>delta.seconds * 1_000_000
            + <int64_t>delta.microseconds)
    if not line_sender_buffer_column_ts_micros(ls_buf, col.name, micros, &err):
        raise c_err_to_py(err)
    return 0


cdef void_int _dataframe_serialize_cell_column_arr_f64__arr_f64_numpyobj(
        line_sender_buffer* ls_buf,
        qdb_pystr_buf* b,
        col_t* col) except -1:
    cdef PyObject** access = <PyObject**>col.cursor.chunk.buffers[1]
    cdef PyObject* cell = access[col.cursor.offset]
    cdef PyArrayObject* arr
    cdef npy_int arr_type
    cdef cnp.dtype arr_descr
    if _dataframe_is_null_pyobj(cell):
        return 0
    if not PyArray_CheckExact(cell):
        raise ValueError(
            'Expected an object of type numpy.ndarray, got an object of type ' +
            _fqn(type(<object>cell)) + '.')
    arr = <PyArrayObject*>cell
    arr_type = PyArray_TYPE(arr)
    if arr_type != NPY_DOUBLE:
        arr_descr = cnp.PyArray_DescrFromType(arr_type)
        raise QuestDBError(
            QuestDBErrorCode.ArrayError,
            f'Only float64 numpy arrays are supported, got dtype: {arr_descr}')
    cdef:
        size_t rank = PyArray_NDIM(arr)
        const double* data_ptr = <const double *> PyArray_DATA(arr)
        line_sender_error * err = NULL

    if PyArray_FLAGS(arr) & NPY_ARRAY_C_CONTIGUOUS != 0:
        if not line_sender_buffer_column_f64_arr_c_major(
                ls_buf,
                col.name,
                rank,
                <const size_t *> PyArray_DIMS(arr),
                data_ptr,
                PyArray_SIZE(arr),
                &err):
            raise c_err_to_py(err)
    else:
        if not line_sender_buffer_column_f64_arr_byte_strides(
                ls_buf,
                col.name,
                rank,
                <const size_t*> PyArray_DIMS(arr),
                <const ssize_t*> PyArray_STRIDES(arr), # N.B.: Strides expressed as byte jumps
                data_ptr,
                PyArray_SIZE(arr),
                &err):
            raise c_err_to_py(err)

cdef void_int serialize_decimal_py_obj(line_sender_buffer *buf, line_sender_column_name c_name, PyObject* value) except -1:
    cdef line_sender_error* err = NULL
    cdef unsigned int scale = 0
    cdef uint8_t[32] unscaled
    cdef int unscaled_length

    if not _is_decimal(<object>value):
        raise ValueError(
            'Expected an object of type Decimal, got an object of type ' +
            _fqn(type(<object>value)) + '.')
    if not _DECIMAL_IS_C:
        raise ValueError(
            f'DECIMAL columns are encoded by reading the memory of a '
            f'`decimal.Decimal` in the layout CPython\'s `_decimal` '
            f'accelerator gives it, so they need CPython with that '
            f'accelerator present; this interpreter is '
            f'{_PY_IMPL_NAME!r}. Send the value as a float or as a '
            f'string instead, or use a CPython build.')

    unscaled_length = decimal_pyobj_to_binary(
        value,
        unscaled,
        &scale,
        QuestDBError,
        QuestDBErrorCode.BadDataFrame)
    if unscaled_length == 0:
        return 0

    if not line_sender_buffer_column_dec(buf, c_name, scale, unscaled, <size_t>unscaled_length, &err):
        raise c_err_to_py(err)

    return 0


cdef void_int _dataframe_serialize_cell_column_decimal__decimal_pyobj(
        line_sender_buffer* ls_buf,
        qdb_pystr_buf* b,
        col_t* col) except -1:
    cdef PyObject** access = <PyObject**>col.cursor.chunk.buffers[1]
    cdef PyObject* cell = access[col.cursor.offset]

    if _dataframe_is_null_pyobj(cell):
        return 0

    return serialize_decimal_py_obj(ls_buf, col.name, cell)


cdef void_int _dataframe_serialize_cell_column_decimal__decimal32_arrow(
        line_sender_buffer* ls_buf,
        qdb_pystr_buf* b,
        col_t* col,
        PyThreadState** gs) except -1:
    cdef line_sender_error* err = NULL
    cdef bint valid = _dataframe_arrow_is_valid(&col.cursor)
    cdef uint32_t value
    if valid:
        value = bswap32((<uint32_t*>col.cursor.chunk.buffers[1])[col.cursor.offset])
        if not line_sender_buffer_column_dec(ls_buf, col.name, col.scale, <uint8_t *> &value, sizeof(value), &err):
            _ensure_has_gil(gs)
            raise c_err_to_py(err)

cdef void_int _dataframe_serialize_cell_column_decimal__decimal64_arrow(
        line_sender_buffer* ls_buf,
        qdb_pystr_buf* b,
        col_t* col,
        PyThreadState** gs) except -1:
    cdef line_sender_error* err = NULL
    cdef bint valid = _dataframe_arrow_is_valid(&col.cursor)
    cdef uint64_t value
    if valid:
        value = bswap64((<uint64_t*>col.cursor.chunk.buffers[1])[col.cursor.offset])
        if not line_sender_buffer_column_dec(ls_buf, col.name, col.scale, <uint8_t *> &value, sizeof(value), &err):
            _ensure_has_gil(gs)
            raise c_err_to_py(err)

cdef void_int _dataframe_serialize_cell_column_decimal__decimal128_arrow(
        line_sender_buffer* ls_buf,
        qdb_pystr_buf* b,
        col_t* col,
        PyThreadState** gs) except -1:
    cdef line_sender_error* err = NULL
    cdef bint valid = _dataframe_arrow_is_valid(&col.cursor)
    cdef uint64_t *cell
    cdef uint64_t[2] value
    if valid:
        cell = &(<uint64_t*>col.cursor.chunk.buffers[1])[col.cursor.offset << 1]
        value[0] = bswap64(cell[1])
        value[1] = bswap64(cell[0])
        if not line_sender_buffer_column_dec(ls_buf, col.name, col.scale, <uint8_t *> value, 16, &err):
            _ensure_has_gil(gs)
            raise c_err_to_py(err)

cdef void_int _dataframe_serialize_cell_column_decimal__decimal256_arrow(
        line_sender_buffer* ls_buf,
        qdb_pystr_buf* b,
        col_t* col,
        PyThreadState** gs) except -1:
    cdef line_sender_error* err = NULL
    cdef bint valid = _dataframe_arrow_is_valid(&col.cursor)
    cdef uint64_t *cell
    cdef uint64_t[4] value
    if valid:
        cell = &(<uint64_t*>col.cursor.chunk.buffers[1])[col.cursor.offset << 2]
        value[0] = bswap64(cell[3])
        value[1] = bswap64(cell[2])
        value[2] = bswap64(cell[1])
        value[3] = bswap64(cell[0])
        if not line_sender_buffer_column_dec(ls_buf, col.name, col.scale, <uint8_t *> value, 32, &err):
            _ensure_has_gil(gs)
            raise c_err_to_py(err)


cdef void_int _dataframe_serialize_cell_column_ts__dt64ns_tz_arrow(
        line_sender_buffer* ls_buf,
        qdb_pystr_buf* b,
        col_t* col,
        PyThreadState** gs) except -1:
    cdef line_sender_error* err = NULL
    cdef bint valid = _dataframe_arrow_is_valid(&col.cursor)
    cdef int64_t cell
    cdef int64_t* access
    if valid:
        access = <int64_t*>col.cursor.chunk.buffers[1]
        cell = access[col.cursor.offset]
        if not line_sender_buffer_column_ts_nanos(ls_buf, col.name, cell, &err):
            _ensure_has_gil(gs)
            raise c_err_to_py(err)


cdef void_int _dataframe_serialize_cell_column_ts__dt64us_tz_arrow(
        line_sender_buffer* ls_buf,
        qdb_pystr_buf* b,
        col_t* col,
        PyThreadState** gs) except -1:
    cdef line_sender_error* err = NULL
    cdef bint valid = _dataframe_arrow_is_valid(&col.cursor)
    cdef int64_t cell
    cdef int64_t* access
    if valid:
        access = <int64_t*>col.cursor.chunk.buffers[1]
        cell = access[col.cursor.offset]
        if not line_sender_buffer_column_ts_micros(ls_buf, col.name, cell, &err):
            _ensure_has_gil(gs)
            raise c_err_to_py(err)


cdef void_int _dataframe_serialize_cell_at_dt64ns_numpy(
        line_sender_buffer* ls_buf,
        qdb_pystr_buf* b,
        col_t* col,
        PyThreadState** gs) except -1:
    cdef line_sender_error* err = NULL
    cdef int64_t* access = <int64_t*>col.cursor.chunk.buffers[1]
    cdef int64_t cell = access[col.cursor.offset]
    if cell == _NAT:
        if not line_sender_buffer_at_now(ls_buf, &err):
            _ensure_has_gil(gs)
            raise c_err_to_py(err)
    else:
        # Note: ls_buf will validate against negative numbers.
        if not line_sender_buffer_at_nanos(ls_buf, cell, &err):
            _ensure_has_gil(gs)
            raise c_err_to_py(err)


cdef void_int _dataframe_serialize_cell_at_dt64us_numpy(
        line_sender_buffer* ls_buf,
        qdb_pystr_buf* b,
        col_t* col,
        PyThreadState** gs) except -1:
    cdef line_sender_error* err = NULL
    cdef int64_t* access = <int64_t*>col.cursor.chunk.buffers[1]
    cdef int64_t cell = access[col.cursor.offset]
    if cell == _NAT:
        if not line_sender_buffer_at_now(ls_buf, &err):
            _ensure_has_gil(gs)
            raise c_err_to_py(err)
    else:
        # Note: ls_buf will validate against negative numbers.
        if not line_sender_buffer_at_micros(ls_buf, cell, &err):
            _ensure_has_gil(gs)
            raise c_err_to_py(err)


cdef void_int _dataframe_serialize_cell_at_dt64ns_tz_arrow(
        line_sender_buffer* ls_buf,
        qdb_pystr_buf* b,
        col_t* col,
        PyThreadState** gs) except -1:
    cdef line_sender_error* err = NULL
    cdef bint valid = _dataframe_arrow_is_valid(&col.cursor)
    cdef int64_t* access
    cdef int64_t cell
    if valid:
        access = <int64_t*>col.cursor.chunk.buffers[1]
        cell = access[col.cursor.offset]
        # Note: ls_buf will validate against negative numbers.
        if not line_sender_buffer_at_nanos(ls_buf, cell, &err):
            _ensure_has_gil(gs)
            raise c_err_to_py(err)
    else:
        if not line_sender_buffer_at_now(ls_buf, &err):
            _ensure_has_gil(gs)
            raise c_err_to_py(err)


cdef void_int _dataframe_serialize_cell_at_dt64us_tz_arrow(
        line_sender_buffer* ls_buf,
        qdb_pystr_buf* b,
        col_t* col,
        PyThreadState** gs) except -1:
    cdef line_sender_error* err = NULL
    cdef bint valid = _dataframe_arrow_is_valid(&col.cursor)
    cdef int64_t* access
    cdef int64_t cell
    if valid:
        access = <int64_t*>col.cursor.chunk.buffers[1]
        cell = access[col.cursor.offset]
        # Note: ls_buf will validate against negative numbers.
        if not line_sender_buffer_at_micros(ls_buf, cell, &err):
            _ensure_has_gil(gs)
            raise c_err_to_py(err)
    else:
        if not line_sender_buffer_at_now(ls_buf, &err):
            _ensure_has_gil(gs)
            raise c_err_to_py(err)


cdef void_int _dataframe_serialize_cell(
        line_sender_buffer* ls_buf,
        qdb_pystr_buf* b,
        col_t* col,
        PyThreadState** gs) except -1:
    cdef col_dispatch_code_t dc = col.dispatch_code
    global _dataframe_row_path_emissions
    if _dataframe_count_row_path_emissions:
        _dataframe_row_path_emissions += 1
    # Note!: Code below will generate a `switch` statement.
    # Ensure this happens! Don't break the `dc == ...` pattern.
    if dc == col_dispatch_code_t.col_dispatch_code_skip_nulls:
        pass  # We skip a null column. Nothing to do.
    elif dc == col_dispatch_code_t.col_dispatch_code_table__str_pyobj:
        _dataframe_serialize_cell_table__str_pyobj(ls_buf, b, col)
    elif dc == col_dispatch_code_t.col_dispatch_code_table__str_utf8_arrow:
        _dataframe_serialize_cell_table__str_utf8_arrow(ls_buf, b, col, gs)
    elif dc == col_dispatch_code_t.col_dispatch_code_table__str_lrg_utf8_arrow:
        _dataframe_serialize_cell_table__str_lrg_utf8_arrow(ls_buf, b, col, gs)
    elif dc == col_dispatch_code_t.col_dispatch_code_table__str_i8_cat:
        _dataframe_serialize_cell_table__str_i8_cat(ls_buf, b, col, gs)
    elif dc == col_dispatch_code_t.col_dispatch_code_table__str_i16_cat:
        _dataframe_serialize_cell_table__str_i16_cat(ls_buf, b, col, gs)
    elif dc == col_dispatch_code_t.col_dispatch_code_table__str_i32_cat:
        _dataframe_serialize_cell_table__str_i32_cat(ls_buf, b, col, gs)
    elif dc == col_dispatch_code_t.col_dispatch_code_symbol__str_pyobj:
        _dataframe_serialize_cell_symbol__str_pyobj(ls_buf, b, col)
    elif dc == col_dispatch_code_t.col_dispatch_code_symbol__str_utf8_arrow:
        _dataframe_serialize_cell_symbol__str_utf8_arrow(ls_buf, b, col, gs)
    elif dc == col_dispatch_code_t.col_dispatch_code_symbol__str_lrg_utf8_arrow:
        _dataframe_serialize_cell_symbol__str_lrg_utf8_arrow(ls_buf, b, col, gs)
    elif dc == col_dispatch_code_t.col_dispatch_code_symbol__str_i8_cat:
        _dataframe_serialize_cell_symbol__str_i8_cat(ls_buf, b, col, gs)
    elif dc == col_dispatch_code_t.col_dispatch_code_symbol__str_i16_cat:
        _dataframe_serialize_cell_symbol__str_i16_cat(ls_buf, b, col, gs)
    elif dc == col_dispatch_code_t.col_dispatch_code_symbol__str_i32_cat:
        _dataframe_serialize_cell_symbol__str_i32_cat(ls_buf, b, col, gs)
    elif dc == col_dispatch_code_t.col_dispatch_code_column_bool__bool_pyobj:
        _dataframe_serialize_cell_column_bool__bool_pyobj(ls_buf, b, col)
    elif dc == col_dispatch_code_t.col_dispatch_code_column_bool__bool_numpy:
        _dataframe_serialize_cell_column_bool__bool_numpy(ls_buf, b, col, gs)
    elif dc == col_dispatch_code_t.col_dispatch_code_column_bool__bool_arrow:
        _dataframe_serialize_cell_column_bool__bool_arrow(ls_buf, b, col, gs)
    elif dc == col_dispatch_code_t.col_dispatch_code_column_i64__int_pyobj:
        _dataframe_serialize_cell_column_i64__int_pyobj(ls_buf, b, col)
    elif dc == col_dispatch_code_t.col_dispatch_code_column_i64__u8_numpy:
        _dataframe_serialize_cell_column_i64__u8_numpy(ls_buf, b, col, gs)
    elif dc == col_dispatch_code_t.col_dispatch_code_column_i64__i8_numpy:
        _dataframe_serialize_cell_column_i64__i8_numpy(ls_buf, b, col, gs)
    elif dc == col_dispatch_code_t.col_dispatch_code_column_i64__u16_numpy:
        _dataframe_serialize_cell_column_i64__u16_numpy(ls_buf, b, col, gs)
    elif dc == col_dispatch_code_t.col_dispatch_code_column_i64__i16_numpy:
        _dataframe_serialize_cell_column_i64__i16_numpy(ls_buf, b, col, gs)
    elif dc == col_dispatch_code_t.col_dispatch_code_column_i64__u32_numpy:
        _dataframe_serialize_cell_column_i64__u32_numpy(ls_buf, b, col, gs)
    elif dc == col_dispatch_code_t.col_dispatch_code_column_i64__i32_numpy:
        _dataframe_serialize_cell_column_i64__i32_numpy(ls_buf, b, col, gs)
    elif dc == col_dispatch_code_t.col_dispatch_code_column_i64__u64_numpy:
        _dataframe_serialize_cell_column_i64__u64_numpy(ls_buf, b, col, gs)
    elif dc == col_dispatch_code_t.col_dispatch_code_column_i64__i64_numpy:
        _dataframe_serialize_cell_column_i64__i64_numpy(ls_buf, b, col, gs)
    elif dc == col_dispatch_code_t.col_dispatch_code_column_i64__u8_arrow:
        _dataframe_serialize_cell_column_i64__u8_arrow(ls_buf, b, col, gs)
    elif dc == col_dispatch_code_t.col_dispatch_code_column_i64__i8_arrow:
        _dataframe_serialize_cell_column_i64__i8_arrow(ls_buf, b, col, gs)
    elif dc == col_dispatch_code_t.col_dispatch_code_column_i64__u16_arrow:
        _dataframe_serialize_cell_column_i64__u16_arrow(ls_buf, b, col, gs)
    elif dc == col_dispatch_code_t.col_dispatch_code_column_i64__i16_arrow:
        _dataframe_serialize_cell_column_i64__i16_arrow(ls_buf, b, col, gs)
    elif dc == col_dispatch_code_t.col_dispatch_code_column_i64__u32_arrow:
        _dataframe_serialize_cell_column_i64__u32_arrow(ls_buf, b, col, gs)
    elif dc == col_dispatch_code_t.col_dispatch_code_column_i64__i32_arrow:
        _dataframe_serialize_cell_column_i64__i32_arrow(ls_buf, b, col, gs)
    elif dc == col_dispatch_code_t.col_dispatch_code_column_i64__u64_arrow:
        _dataframe_serialize_cell_column_i64__u64_arrow(ls_buf, b, col, gs)
    elif dc == col_dispatch_code_t.col_dispatch_code_column_i64__i64_arrow:
        _dataframe_serialize_cell_column_i64__i64_arrow(ls_buf, b, col, gs)
    elif dc == col_dispatch_code_t.col_dispatch_code_column_f64__float_pyobj:
        _dataframe_serialize_cell_column_f64__float_pyobj(ls_buf, b, col)
    elif dc == col_dispatch_code_t.col_dispatch_code_column_f64__f32_numpy:
        _dataframe_serialize_cell_column_f64__f32_numpy(ls_buf, b, col, gs)
    elif dc == col_dispatch_code_t.col_dispatch_code_column_f64__f64_numpy:
        _dataframe_serialize_cell_column_f64__f64_numpy(ls_buf, b, col, gs)
    elif dc == col_dispatch_code_t.col_dispatch_code_column_f64__f32_arrow:
        _dataframe_serialize_cell_column_f64__f32_arrow(ls_buf, b, col, gs)
    elif dc == col_dispatch_code_t.col_dispatch_code_column_f64__f64_arrow:
        _dataframe_serialize_cell_column_f64__f64_arrow(ls_buf, b, col, gs)
    elif dc == col_dispatch_code_t.col_dispatch_code_column_str__str_pyobj:
        _dataframe_serialize_cell_column_str__str_pyobj(ls_buf, b, col)
    elif dc == col_dispatch_code_t.col_dispatch_code_column_str__str_utf8_arrow:
        _dataframe_serialize_cell_column_str__str_utf8_arrow(ls_buf, b, col, gs)
    elif dc == col_dispatch_code_t.col_dispatch_code_column_str__str_lrg_utf8_arrow:
        _dataframe_serialize_cell_column_str__str_lrg_utf8_arrow(ls_buf, b, col, gs)
    elif dc == col_dispatch_code_t.col_dispatch_code_column_str__str_i8_cat:
        _dataframe_serialize_cell_column_str__str_i8_cat(ls_buf, b, col, gs)
    elif dc == col_dispatch_code_t.col_dispatch_code_column_str__str_i16_cat:
        _dataframe_serialize_cell_column_str__str_i16_cat(ls_buf, b, col, gs)
    elif dc == col_dispatch_code_t.col_dispatch_code_column_str__str_i32_cat:
        _dataframe_serialize_cell_column_str__str_i32_cat(ls_buf, b, col, gs)
    elif dc == col_dispatch_code_t.col_dispatch_code_column_ts__dt64ns_numpy:
        _dataframe_serialize_cell_column_ts__dt64ns_numpy(ls_buf, b, col, gs)
    elif dc == col_dispatch_code_t.col_dispatch_code_column_ts__dt64us_numpy:
        _dataframe_serialize_cell_column_ts__dt64us_numpy(ls_buf, b, col, gs)
    elif dc == col_dispatch_code_t.col_dispatch_code_column_ts__datetime_pyobj:
        _dataframe_serialize_cell_column_ts__datetime_pyobj(ls_buf, b, col)
    elif dc == col_dispatch_code_t.col_dispatch_code_column_arr_f64__arr_f64_numpyobj:
        _dataframe_serialize_cell_column_arr_f64__arr_f64_numpyobj(ls_buf, b, col)
    elif dc == col_dispatch_code_t.col_dispatch_code_column_decimal__decimal_pyobj:
        _dataframe_serialize_cell_column_decimal__decimal_pyobj(ls_buf, b, col)
    elif dc == col_dispatch_code_t.col_dispatch_code_column_decimal__decimal32_arrow:
        _dataframe_serialize_cell_column_decimal__decimal32_arrow(ls_buf, b, col, gs)
    elif dc == col_dispatch_code_t.col_dispatch_code_column_decimal__decimal64_arrow:
        _dataframe_serialize_cell_column_decimal__decimal64_arrow(ls_buf, b, col, gs)
    elif dc == col_dispatch_code_t.col_dispatch_code_column_decimal__decimal128_arrow:
        _dataframe_serialize_cell_column_decimal__decimal128_arrow(ls_buf, b, col, gs)
    elif dc == col_dispatch_code_t.col_dispatch_code_column_decimal__decimal256_arrow:
        _dataframe_serialize_cell_column_decimal__decimal256_arrow(ls_buf, b, col, gs)
    elif dc == col_dispatch_code_t.col_dispatch_code_column_ts__dt64ns_tz_arrow:
        _dataframe_serialize_cell_column_ts__dt64ns_tz_arrow(ls_buf, b, col, gs)
    elif dc == col_dispatch_code_t.col_dispatch_code_column_ts__dt64us_tz_arrow:
        _dataframe_serialize_cell_column_ts__dt64us_tz_arrow(ls_buf, b, col, gs)
    elif dc == col_dispatch_code_t.col_dispatch_code_at__dt64ns_numpy:
        _dataframe_serialize_cell_at_dt64ns_numpy(ls_buf, b, col, gs)
    elif dc == col_dispatch_code_t.col_dispatch_code_at__dt64us_numpy:
        _dataframe_serialize_cell_at_dt64us_numpy(ls_buf, b, col, gs)
    elif dc == col_dispatch_code_t.col_dispatch_code_at__dt64ns_tz_arrow:
        _dataframe_serialize_cell_at_dt64ns_tz_arrow(ls_buf, b, col, gs)
    elif dc == col_dispatch_code_t.col_dispatch_code_at__dt64us_tz_arrow:
        _dataframe_serialize_cell_at_dt64us_tz_arrow(ls_buf, b, col, gs)
    else:
        _ensure_has_gil(gs)
        raise RuntimeError(f"Unknown column dispatch code: {dc}")
    # See earlier note about switch statement generation.
    # Don't add complex conditions above!


cdef void _dataframe_col_advance(col_t* col) noexcept nogil:
    cdef col_cursor_t* cursor = &col.cursor
    cursor.offset += 1
    # Note: We get away with accessing `cursor.chunk.offset` past the last
    # chunk because we've allocated one extra blank chunk.
    while ((cursor.chunk_index < col.setup.chunks.n_chunks) and
            (cursor.offset ==
                <size_t>(cursor.chunk.offset + cursor.chunk.length))):
        cursor.chunk_index += 1
        cursor.chunk += 1
        cursor.offset = cursor.chunk.offset


cdef void_int _dataframe_handle_auto_flush(
            const auto_flush_t* af,
            line_sender_buffer* ls_buf,
            PyThreadState** gs) except -1:
    cdef line_sender_error* flush_err = NULL
    cdef line_sender_error* marker_err = NULL
    cdef bint flush_ok
    cdef bint marker_ok
    cdef line_sender* sender = NULL
    # Read now, not when the run started: a `close()` from a cell's own
    # Python nulls the field, and this is the point that would otherwise
    # flush through the pointer it left behind.
    if af.sender_slot != NULL:
        sender = af.sender_slot[0]
    if (sender == NULL) or (not should_auto_flush(&af.mode, ls_buf, af.last_flush_ms[0])):
        return 0

    # Always temporarily release GIL during a flush.
    had_gil = _ensure_doesnt_have_gil(gs)
    flush_ok = line_sender_flush(sender, ls_buf, &flush_err)
    if flush_ok:
        af.last_flush_ms[0] = line_sender_now_micros() // 1000
    else:
        # Cleared for every failure, including a retryable OIDC provider
        # failure. `af.last_flush_ms` is not bumped on a failure, so
        # `should_auto_flush` stays true on a retained buffer and every
        # subsequent row or frame re-attempts the flush; the buffer then grows
        # one row per raise, with the caller unable to see how much is held,
        # until it breaches `max_buf_size` -- at which point the error becomes
        # InvalidApiCall and the whole accumulation is discarded behind a
        # message that says nothing about authentication.
        # To avoid flush reattempt on Sender.__exit__.
        line_sender_buffer_clear(ls_buf)

    # Flushing will have cleared the marker: We need to set it again
    # We need this also on error due to our error handling logic which will
    # try to rewind the buffer on error and fail if the marker is unset.
    marker_ok = line_sender_buffer_set_marker(ls_buf, &marker_err)

    if had_gil or (not flush_ok) or (not marker_ok):
        _ensure_has_gil(gs)

    if not flush_ok:
        if not marker_ok:
            line_sender_error_free(marker_err)
        raise c_err_to_py_fmt(flush_err, _FLUSH_FMT)

    # The flush error takes precedence over the marker error.
    if not marker_ok:
        raise c_err_to_py(marker_err)


# Every how many cells to release and re-acquire the Python GIL.
#
# We've done some perf testing with some mixed column dtypes.
# On a modern CPU we're doing over 8 million pandas cells per second.
# By default, `sys.getswitchinterval()` is 0.005 seconds.
# To accomodate this, we'd need to release the GIL every 40,000 cells.
# This will be divided by the column count to get the row gil blip interval.
cdef size_t _CELL_GIL_BLIP_INTERVAL = 40000


cdef void_int _dataframe(
        Buffer owner,
        auto_flush_t af,
        line_sender_buffer* ls_buf,
        object df,
        object table_name,
        object table_name_col,
        object symbols,
        object at) except -1:
    """Serialize a whole frame into `owner`'s native buffer, row by row.

    `owner` is the `Buffer` whose `ls_buf` and `b` these are. It drives
    the same native buffer `Buffer.row` does -- rewind points included
    -- so it counts into the same `_row_depth`, and everything that
    refuses to clear or flush a buffer part-way through a row refuses
    part-way through a frame too. A cell of Python objects can run
    arbitrary code, so the callers that could come back in are the same
    ones.
    """
    cdef dataframe_plan_t plan = dataframe_plan_blank()
    cdef qdb_pystr_buf* b = NULL
    cdef line_sender_error* err = NULL
    cdef size_t row_index
    cdef size_t col_index
    cdef col_t* col
    cdef size_t row_gil_blip_interval
    cdef PyThreadState* gs = NULL  # GIL state. NULL means we have the GIL.
    cdef bint had_gil
    cdef bint was_serializing_cell = False
    cdef bint was_auto_flush = False
    cdef bint plan_has_content
    cdef bint defer_signals = questdb_thread_ident() == _OIDC_MAIN_THREAD_IDENT
    cdef object signal_region = None

    # Refused, not counted, when a row or another frame is already
    # part-way through this buffer: the plan below clears the marker
    # the outer row rewinds to, and an outer failure would then leave
    # its part-written row in the buffer. This covers every route
    # that arrives here -- `Buffer.dataframe`,
    # `SenderTransaction.dataframe` and `Sender.dataframe` on the ILP
    # protocols. `Sender.dataframe` over QWP/WebSocket takes its own
    # connection and checks there.
    owner._check_not_in_row('dataframe')
    # The run's string storage is its own. The plan's table and column
    # names live in it for the whole frame, and `qdb_pystr_buf_clear`
    # drops every chunk past the first, so a `clear()` re-entered from a
    # cell's own Python would free storage the plan is still reading
    # names out of. Private storage is storage no caller can reach to
    # recycle, which is what keeps that safe without a guard having to
    # name every route a `clear()` can arrive through.
    b = qdb_pystr_buf_new()
    if b == NULL:
        raise MemoryError()
    owner._row_depth += 1
    # Entered only here, with nothing between it and the `try` whose
    # `finally` leaves it: a refusal above that left the region open would
    # defer every parked main-thread signal for the rest of the process.
    if defer_signals:
        signal_region = _oidc_main_region_enter(_OIDC_REGION_DATAFRAME)
    try:
        df = _dataframe_freeze_claim(df)
        # Said before the plan is built, so a frame refused for its
        # shape still hears which of its claims this route would have
        # ignored.
        _dataframe_log_claim_problems(df)
        _dataframe_log_claims_this_route_drops(df)
        _dataframe_plan_build(
            b,
            df,
            table_name,
            table_name_col,
            symbols,
            at,
            &plan,
            _FIELD_TARGETS_ROW)
        if (plan.col_count == 0) or (plan.row_count == 0):
            return 0  # Nothing to do.
        line_sender_buffer_clear_marker(ls_buf)

        # On error, undo all added lines.
        if not line_sender_buffer_set_marker(ls_buf, &err):
            raise c_err_to_py(err)

        row_gil_blip_interval = _CELL_GIL_BLIP_INTERVAL // plan.col_count
        if row_gil_blip_interval < 400:  # ceiling reached at 100 columns
            row_gil_blip_interval = 400
        try:
            # Don't move this logic up! We need the GIL to execute a `try`.
            # Also we can't have any other `try` blocks between here and the
            # `finally` block.
            if not plan.any_cols_need_gil:
                _ensure_doesnt_have_gil(&gs)

            for row_index in range(plan.row_count):
                if (gs == NULL) and (row_index % row_gil_blip_interval == 0):
                    # Release and re-acquire the GIL every so often.
                    # This is to allow other python threads to run.
                    # If we hold the GIL for too long, we can starve other
                    # threads, for example timing out network activity.
                    _ensure_doesnt_have_gil(&gs)
                    _ensure_has_gil(&gs)

                qdb_pystr_buf_truncate(b, plan.str_buf_marker)

                # Table-name from `table_name` arg in Python.
                if plan.c_table_name.buf != NULL:
                    if not line_sender_buffer_table(ls_buf, plan.c_table_name, &err):
                        _ensure_has_gil(&gs)
                        raise c_err_to_py(err)

                # Serialize columns cells.
                # Note: Columns are sorted: table name, symbols, fields, at.
                was_serializing_cell = True
                for col_index in range(plan.col_count):
                    col = &plan.cols.d[col_index]
                    _dataframe_serialize_cell(ls_buf, b, col, &gs)  # may raise
                    _dataframe_col_advance(col)
                was_serializing_cell = False

                # Fixed "at" value (not from a column).
                if plan.at_value == _AT_IS_SERVER_NOW:
                    if not line_sender_buffer_at_now(ls_buf, &err):
                        _ensure_has_gil(&gs)
                        raise c_err_to_py(err)
                elif plan.at_value >= 0:
                    if not line_sender_buffer_at_nanos(ls_buf, plan.at_value, &err):
                        _ensure_has_gil(&gs)
                        raise c_err_to_py(err)

                was_auto_flush = True
                _dataframe_handle_auto_flush(&af, ls_buf, &gs)
                was_auto_flush = False
        except Exception as e:
            # It would be an internal bug for this to raise.
            if not line_sender_buffer_rewind_to_marker(ls_buf, &err):
                raise c_err_to_py(err)

            if (isinstance(e, QuestDBError) and
                    (e.code == QuestDBErrorCode.InvalidApiCall) and not was_auto_flush):
                # TODO: This should be allowed by the database.
                # It currently isn't so we have to raise an error.
                raise QuestDBError(
                    QuestDBErrorCode.BadDataFrame,
                    f'Bad dataframe row at index {row_index}: ' +
                    'All values are nulls. '+
                    'Ensure at least one column is not null.') from e
            elif was_serializing_cell:
                raise QuestDBError(
                    QuestDBErrorCode.BadDataFrame,
                    'Failed to serialize value of column ' +
                    repr(df.columns[col.setup.orig_index]) +
                    f' at row index {row_index} (' +
                    repr(df.iloc[row_index, col.setup.orig_index]) +
                    f'): {e}  [dc={<int>col.dispatch_code}]') from e
            else:
                raise
        except BaseException:
            # Whatever ends the run, the part-written row goes with it:
            # the buffer rewinds here, the `finally` below clears the
            # marker, and `_row_depth` returns to zero behind it, so
            # every guard downstream reads the buffer as idle. Anything
            # that is not an `Exception` -- an interrupt, an exit --
            # then goes on as itself rather than wrapped as a data
            # error. `Buffer._row` holds the same property with a bare
            # `except:`.
            #
            # This is the property held, not a closed list of cases.
            # In particular, an aware datetime object column computes
            # `dt - _EPOCH_AWARE_UTC`, which can call the caller's
            # `tzinfo.utcoffset()` while this row and its rewind marker
            # are live. If that hook raises an interrupt, an exit, or
            # another `BaseException`, this branch restores the buffer
            # before propagating it unchanged. It also keeps that rule
            # true for any future cell serializer that calls Python.
            if not line_sender_buffer_rewind_to_marker(ls_buf, &err):
                raise c_err_to_py(err)
            raise
    except Exception as e:
        # OidcError is a QuestDBError subclass, so it takes the ``else: raise``
        # branch and propagates un-wrapped -- no OIDC special-case needed.
        if not isinstance(e, QuestDBError):
            raise QuestDBError(
                QuestDBErrorCode.InvalidApiCall,
                str(e)) from e
        else:
            raise
    finally:
        _ensure_has_gil(&gs)  # Note: We need the GIL for cleanup.
        if defer_signals:
            _oidc_main_region_exit(_OIDC_REGION_DATAFRAME, signal_region)
        plan_has_content = (plan.col_count != 0) and (plan.row_count != 0)
        if plan_has_content:
            line_sender_buffer_clear_marker(ls_buf)
        dataframe_plan_release(&plan)
        qdb_pystr_buf_free(b)
        owner._leave_row()
