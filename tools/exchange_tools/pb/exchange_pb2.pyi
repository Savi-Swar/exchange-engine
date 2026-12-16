from google.protobuf.internal import containers as _containers
from google.protobuf.internal import enum_type_wrapper as _enum_type_wrapper
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from collections.abc import Iterable as _Iterable, Mapping as _Mapping
from typing import ClassVar as _ClassVar, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class OrderRequest(_message.Message):
    __slots__ = ("kind", "side", "tif", "symbol", "order_id", "orig_order_id", "account", "price", "qty", "client_tag")
    class Kind(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
        __slots__ = ()
        NEW: _ClassVar[OrderRequest.Kind]
        CANCEL: _ClassVar[OrderRequest.Kind]
        REPLACE: _ClassVar[OrderRequest.Kind]
        STATUS: _ClassVar[OrderRequest.Kind]
    NEW: OrderRequest.Kind
    CANCEL: OrderRequest.Kind
    REPLACE: OrderRequest.Kind
    STATUS: OrderRequest.Kind
    class Side(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
        __slots__ = ()
        BUY: _ClassVar[OrderRequest.Side]
        SELL: _ClassVar[OrderRequest.Side]
    BUY: OrderRequest.Side
    SELL: OrderRequest.Side
    class Tif(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
        __slots__ = ()
        GTC: _ClassVar[OrderRequest.Tif]
        IOC: _ClassVar[OrderRequest.Tif]
    GTC: OrderRequest.Tif
    IOC: OrderRequest.Tif
    KIND_FIELD_NUMBER: _ClassVar[int]
    SIDE_FIELD_NUMBER: _ClassVar[int]
    TIF_FIELD_NUMBER: _ClassVar[int]
    SYMBOL_FIELD_NUMBER: _ClassVar[int]
    ORDER_ID_FIELD_NUMBER: _ClassVar[int]
    ORIG_ORDER_ID_FIELD_NUMBER: _ClassVar[int]
    ACCOUNT_FIELD_NUMBER: _ClassVar[int]
    PRICE_FIELD_NUMBER: _ClassVar[int]
    QTY_FIELD_NUMBER: _ClassVar[int]
    CLIENT_TAG_FIELD_NUMBER: _ClassVar[int]
    kind: OrderRequest.Kind
    side: OrderRequest.Side
    tif: OrderRequest.Tif
    symbol: int
    order_id: int
    orig_order_id: int
    account: int
    price: int
    qty: int
    client_tag: int
    def __init__(self, kind: _Optional[_Union[OrderRequest.Kind, str]] = ..., side: _Optional[_Union[OrderRequest.Side, str]] = ..., tif: _Optional[_Union[OrderRequest.Tif, str]] = ..., symbol: _Optional[int] = ..., order_id: _Optional[int] = ..., orig_order_id: _Optional[int] = ..., account: _Optional[int] = ..., price: _Optional[int] = ..., qty: _Optional[int] = ..., client_tag: _Optional[int] = ...) -> None: ...

class Event(_message.Message):
    __slots__ = ("type", "aux", "symbol", "seq", "id1", "id2", "price", "qty")
    TYPE_FIELD_NUMBER: _ClassVar[int]
    AUX_FIELD_NUMBER: _ClassVar[int]
    SYMBOL_FIELD_NUMBER: _ClassVar[int]
    SEQ_FIELD_NUMBER: _ClassVar[int]
    ID1_FIELD_NUMBER: _ClassVar[int]
    ID2_FIELD_NUMBER: _ClassVar[int]
    PRICE_FIELD_NUMBER: _ClassVar[int]
    QTY_FIELD_NUMBER: _ClassVar[int]
    type: int
    aux: int
    symbol: int
    seq: int
    id1: int
    id2: int
    price: int
    qty: int
    def __init__(self, type: _Optional[int] = ..., aux: _Optional[int] = ..., symbol: _Optional[int] = ..., seq: _Optional[int] = ..., id1: _Optional[int] = ..., id2: _Optional[int] = ..., price: _Optional[int] = ..., qty: _Optional[int] = ...) -> None: ...

class OrderResponse(_message.Message):
    __slots__ = ("events", "client_tag")
    EVENTS_FIELD_NUMBER: _ClassVar[int]
    CLIENT_TAG_FIELD_NUMBER: _ClassVar[int]
    events: _containers.RepeatedCompositeFieldContainer[Event]
    client_tag: int
    def __init__(self, events: _Optional[_Iterable[_Union[Event, _Mapping]]] = ..., client_tag: _Optional[int] = ...) -> None: ...

class InfoRequest(_message.Message):
    __slots__ = ()
    def __init__(self) -> None: ...

class InfoResponse(_message.Message):
    __slots__ = ("shard", "shards", "symbols", "messages", "events", "last_seq", "replica", "role", "leader", "term", "commit_index", "snapshot_index", "snapshots_taken", "snapshots_installed", "snapshot_max_us", "snapshot_bytes", "pre_vote_rounds", "pre_votes_refused_leader_alive", "last_fired_timeout_ticks", "effective_timeout_ticks", "dropped_ticks", "resting_orders", "leader_changes", "appends_received", "append_gap_max_us", "append_delay_max_us", "step_failures", "appends_coalesced", "image_loop_max_us", "image_lag_max", "image_on_loop", "image_flush_max_us", "image_compact_max_us", "snapshot_save_max_us", "log_rewrite_max_us", "log_append_max_us", "image_phase", "raft_rename_over", "raft_stages", "appends_built", "entries_built", "appends_sent", "entries_sent", "raft_pipeline", "pipe_opens", "answers_merged", "step_calls", "rewrite_entries", "rewrite_bytes", "rewrite_voluntary_switches", "rewrite_involuntary_switches", "raft_tcp_connects", "raft_tcp_accepted", "raft_send_busy_ms", "raft_log_deque", "raft_log_reserve")
    SHARD_FIELD_NUMBER: _ClassVar[int]
    SHARDS_FIELD_NUMBER: _ClassVar[int]
    SYMBOLS_FIELD_NUMBER: _ClassVar[int]
    MESSAGES_FIELD_NUMBER: _ClassVar[int]
    EVENTS_FIELD_NUMBER: _ClassVar[int]
    LAST_SEQ_FIELD_NUMBER: _ClassVar[int]
    REPLICA_FIELD_NUMBER: _ClassVar[int]
    ROLE_FIELD_NUMBER: _ClassVar[int]
    LEADER_FIELD_NUMBER: _ClassVar[int]
    TERM_FIELD_NUMBER: _ClassVar[int]
    COMMIT_INDEX_FIELD_NUMBER: _ClassVar[int]
    SNAPSHOT_INDEX_FIELD_NUMBER: _ClassVar[int]
    SNAPSHOTS_TAKEN_FIELD_NUMBER: _ClassVar[int]
    SNAPSHOTS_INSTALLED_FIELD_NUMBER: _ClassVar[int]
    SNAPSHOT_MAX_US_FIELD_NUMBER: _ClassVar[int]
    SNAPSHOT_BYTES_FIELD_NUMBER: _ClassVar[int]
    PRE_VOTE_ROUNDS_FIELD_NUMBER: _ClassVar[int]
    PRE_VOTES_REFUSED_LEADER_ALIVE_FIELD_NUMBER: _ClassVar[int]
    LAST_FIRED_TIMEOUT_TICKS_FIELD_NUMBER: _ClassVar[int]
    EFFECTIVE_TIMEOUT_TICKS_FIELD_NUMBER: _ClassVar[int]
    DROPPED_TICKS_FIELD_NUMBER: _ClassVar[int]
    RESTING_ORDERS_FIELD_NUMBER: _ClassVar[int]
    LEADER_CHANGES_FIELD_NUMBER: _ClassVar[int]
    APPENDS_RECEIVED_FIELD_NUMBER: _ClassVar[int]
    APPEND_GAP_MAX_US_FIELD_NUMBER: _ClassVar[int]
    APPEND_DELAY_MAX_US_FIELD_NUMBER: _ClassVar[int]
    STEP_FAILURES_FIELD_NUMBER: _ClassVar[int]
    APPENDS_COALESCED_FIELD_NUMBER: _ClassVar[int]
    IMAGE_LOOP_MAX_US_FIELD_NUMBER: _ClassVar[int]
    IMAGE_LAG_MAX_FIELD_NUMBER: _ClassVar[int]
    IMAGE_ON_LOOP_FIELD_NUMBER: _ClassVar[int]
    IMAGE_FLUSH_MAX_US_FIELD_NUMBER: _ClassVar[int]
    IMAGE_COMPACT_MAX_US_FIELD_NUMBER: _ClassVar[int]
    SNAPSHOT_SAVE_MAX_US_FIELD_NUMBER: _ClassVar[int]
    LOG_REWRITE_MAX_US_FIELD_NUMBER: _ClassVar[int]
    LOG_APPEND_MAX_US_FIELD_NUMBER: _ClassVar[int]
    IMAGE_PHASE_FIELD_NUMBER: _ClassVar[int]
    RAFT_RENAME_OVER_FIELD_NUMBER: _ClassVar[int]
    RAFT_STAGES_FIELD_NUMBER: _ClassVar[int]
    APPENDS_BUILT_FIELD_NUMBER: _ClassVar[int]
    ENTRIES_BUILT_FIELD_NUMBER: _ClassVar[int]
    APPENDS_SENT_FIELD_NUMBER: _ClassVar[int]
    ENTRIES_SENT_FIELD_NUMBER: _ClassVar[int]
    RAFT_PIPELINE_FIELD_NUMBER: _ClassVar[int]
    PIPE_OPENS_FIELD_NUMBER: _ClassVar[int]
    ANSWERS_MERGED_FIELD_NUMBER: _ClassVar[int]
    STEP_CALLS_FIELD_NUMBER: _ClassVar[int]
    REWRITE_ENTRIES_FIELD_NUMBER: _ClassVar[int]
    REWRITE_BYTES_FIELD_NUMBER: _ClassVar[int]
    REWRITE_VOLUNTARY_SWITCHES_FIELD_NUMBER: _ClassVar[int]
    REWRITE_INVOLUNTARY_SWITCHES_FIELD_NUMBER: _ClassVar[int]
    RAFT_TCP_CONNECTS_FIELD_NUMBER: _ClassVar[int]
    RAFT_TCP_ACCEPTED_FIELD_NUMBER: _ClassVar[int]
    RAFT_SEND_BUSY_MS_FIELD_NUMBER: _ClassVar[int]
    RAFT_LOG_DEQUE_FIELD_NUMBER: _ClassVar[int]
    RAFT_LOG_RESERVE_FIELD_NUMBER: _ClassVar[int]
    shard: int
    shards: int
    symbols: int
    messages: int
    events: int
    last_seq: int
    replica: int
    role: str
    leader: str
    term: int
    commit_index: int
    snapshot_index: int
    snapshots_taken: int
    snapshots_installed: int
    snapshot_max_us: int
    snapshot_bytes: int
    pre_vote_rounds: int
    pre_votes_refused_leader_alive: int
    last_fired_timeout_ticks: int
    effective_timeout_ticks: int
    dropped_ticks: int
    resting_orders: int
    leader_changes: int
    appends_received: int
    append_gap_max_us: int
    append_delay_max_us: int
    step_failures: int
    appends_coalesced: int
    image_loop_max_us: int
    image_lag_max: int
    image_on_loop: bool
    image_flush_max_us: int
    image_compact_max_us: int
    snapshot_save_max_us: int
    log_rewrite_max_us: int
    log_append_max_us: int
    image_phase: int
    raft_rename_over: bool
    raft_stages: _containers.RepeatedCompositeFieldContainer[RaftStage]
    appends_built: int
    entries_built: int
    appends_sent: int
    entries_sent: int
    raft_pipeline: bool
    pipe_opens: int
    answers_merged: int
    step_calls: int
    rewrite_entries: int
    rewrite_bytes: int
    rewrite_voluntary_switches: int
    rewrite_involuntary_switches: int
    raft_tcp_connects: int
    raft_tcp_accepted: int
    raft_send_busy_ms: int
    raft_log_deque: bool
    raft_log_reserve: int
    def __init__(self, shard: _Optional[int] = ..., shards: _Optional[int] = ..., symbols: _Optional[int] = ..., messages: _Optional[int] = ..., events: _Optional[int] = ..., last_seq: _Optional[int] = ..., replica: _Optional[int] = ..., role: _Optional[str] = ..., leader: _Optional[str] = ..., term: _Optional[int] = ..., commit_index: _Optional[int] = ..., snapshot_index: _Optional[int] = ..., snapshots_taken: _Optional[int] = ..., snapshots_installed: _Optional[int] = ..., snapshot_max_us: _Optional[int] = ..., snapshot_bytes: _Optional[int] = ..., pre_vote_rounds: _Optional[int] = ..., pre_votes_refused_leader_alive: _Optional[int] = ..., last_fired_timeout_ticks: _Optional[int] = ..., effective_timeout_ticks: _Optional[int] = ..., dropped_ticks: _Optional[int] = ..., resting_orders: _Optional[int] = ..., leader_changes: _Optional[int] = ..., appends_received: _Optional[int] = ..., append_gap_max_us: _Optional[int] = ..., append_delay_max_us: _Optional[int] = ..., step_failures: _Optional[int] = ..., appends_coalesced: _Optional[int] = ..., image_loop_max_us: _Optional[int] = ..., image_lag_max: _Optional[int] = ..., image_on_loop: _Optional[bool] = ..., image_flush_max_us: _Optional[int] = ..., image_compact_max_us: _Optional[int] = ..., snapshot_save_max_us: _Optional[int] = ..., log_rewrite_max_us: _Optional[int] = ..., log_append_max_us: _Optional[int] = ..., image_phase: _Optional[int] = ..., raft_rename_over: _Optional[bool] = ..., raft_stages: _Optional[_Iterable[_Union[RaftStage, _Mapping]]] = ..., appends_built: _Optional[int] = ..., entries_built: _Optional[int] = ..., appends_sent: _Optional[int] = ..., entries_sent: _Optional[int] = ..., raft_pipeline: _Optional[bool] = ..., pipe_opens: _Optional[int] = ..., answers_merged: _Optional[int] = ..., step_calls: _Optional[int] = ..., rewrite_entries: _Optional[int] = ..., rewrite_bytes: _Optional[int] = ..., rewrite_voluntary_switches: _Optional[int] = ..., rewrite_involuntary_switches: _Optional[int] = ..., raft_tcp_connects: _Optional[int] = ..., raft_tcp_accepted: _Optional[int] = ..., raft_send_busy_ms: _Optional[int] = ..., raft_log_deque: _Optional[bool] = ..., raft_log_reserve: _Optional[int] = ...) -> None: ...

class RaftStage(_message.Message):
    __slots__ = ("name", "count", "sum_ns", "hist")
    NAME_FIELD_NUMBER: _ClassVar[int]
    COUNT_FIELD_NUMBER: _ClassVar[int]
    SUM_NS_FIELD_NUMBER: _ClassVar[int]
    HIST_FIELD_NUMBER: _ClassVar[int]
    name: str
    count: int
    sum_ns: int
    hist: _containers.RepeatedScalarFieldContainer[int]
    def __init__(self, name: _Optional[str] = ..., count: _Optional[int] = ..., sum_ns: _Optional[int] = ..., hist: _Optional[_Iterable[int]] = ...) -> None: ...

class MarketDataRequest(_message.Message):
    __slots__ = ("symbols", "depth")
    SYMBOLS_FIELD_NUMBER: _ClassVar[int]
    DEPTH_FIELD_NUMBER: _ClassVar[int]
    symbols: _containers.RepeatedScalarFieldContainer[int]
    depth: int
    def __init__(self, symbols: _Optional[_Iterable[int]] = ..., depth: _Optional[int] = ...) -> None: ...

class MarketDataUpdate(_message.Message):
    __slots__ = ("type", "side", "symbol", "seq", "price", "qty")
    TYPE_FIELD_NUMBER: _ClassVar[int]
    SIDE_FIELD_NUMBER: _ClassVar[int]
    SYMBOL_FIELD_NUMBER: _ClassVar[int]
    SEQ_FIELD_NUMBER: _ClassVar[int]
    PRICE_FIELD_NUMBER: _ClassVar[int]
    QTY_FIELD_NUMBER: _ClassVar[int]
    type: int
    side: int
    symbol: int
    seq: int
    price: int
    qty: int
    def __init__(self, type: _Optional[int] = ..., side: _Optional[int] = ..., symbol: _Optional[int] = ..., seq: _Optional[int] = ..., price: _Optional[int] = ..., qty: _Optional[int] = ...) -> None: ...

class MarketDataBatch(_message.Message):
    __slots__ = ("updates", "flags")
    UPDATES_FIELD_NUMBER: _ClassVar[int]
    FLAGS_FIELD_NUMBER: _ClassVar[int]
    updates: _containers.RepeatedCompositeFieldContainer[MarketDataUpdate]
    flags: int
    def __init__(self, updates: _Optional[_Iterable[_Union[MarketDataUpdate, _Mapping]]] = ..., flags: _Optional[int] = ...) -> None: ...

class ExecutionRequest(_message.Message):
    __slots__ = ("accounts",)
    ACCOUNTS_FIELD_NUMBER: _ClassVar[int]
    accounts: _containers.RepeatedScalarFieldContainer[int]
    def __init__(self, accounts: _Optional[_Iterable[int]] = ...) -> None: ...

class ExecutionBatch(_message.Message):
    __slots__ = ("events", "flags")
    EVENTS_FIELD_NUMBER: _ClassVar[int]
    FLAGS_FIELD_NUMBER: _ClassVar[int]
    events: _containers.RepeatedCompositeFieldContainer[Event]
    flags: int
    def __init__(self, events: _Optional[_Iterable[_Union[Event, _Mapping]]] = ..., flags: _Optional[int] = ...) -> None: ...

class RaftEntry(_message.Message):
    __slots__ = ("term", "index", "payload")
    TERM_FIELD_NUMBER: _ClassVar[int]
    INDEX_FIELD_NUMBER: _ClassVar[int]
    PAYLOAD_FIELD_NUMBER: _ClassVar[int]
    term: int
    index: int
    payload: bytes
    def __init__(self, term: _Optional[int] = ..., index: _Optional[int] = ..., payload: _Optional[bytes] = ...) -> None: ...

class RaftMessage(_message.Message):
    __slots__ = ("type", "to", "term", "last_log_index", "last_log_term", "ok", "prev_log_index", "prev_log_term", "leader_commit", "entries", "match_index", "hint_index", "snapshot", "sent_steady_ns")
    TYPE_FIELD_NUMBER: _ClassVar[int]
    FROM_FIELD_NUMBER: _ClassVar[int]
    TO_FIELD_NUMBER: _ClassVar[int]
    TERM_FIELD_NUMBER: _ClassVar[int]
    LAST_LOG_INDEX_FIELD_NUMBER: _ClassVar[int]
    LAST_LOG_TERM_FIELD_NUMBER: _ClassVar[int]
    OK_FIELD_NUMBER: _ClassVar[int]
    PREV_LOG_INDEX_FIELD_NUMBER: _ClassVar[int]
    PREV_LOG_TERM_FIELD_NUMBER: _ClassVar[int]
    LEADER_COMMIT_FIELD_NUMBER: _ClassVar[int]
    ENTRIES_FIELD_NUMBER: _ClassVar[int]
    MATCH_INDEX_FIELD_NUMBER: _ClassVar[int]
    HINT_INDEX_FIELD_NUMBER: _ClassVar[int]
    SNAPSHOT_FIELD_NUMBER: _ClassVar[int]
    SENT_STEADY_NS_FIELD_NUMBER: _ClassVar[int]
    type: int
    to: int
    term: int
    last_log_index: int
    last_log_term: int
    ok: bool
    prev_log_index: int
    prev_log_term: int
    leader_commit: int
    entries: _containers.RepeatedCompositeFieldContainer[RaftEntry]
    match_index: int
    hint_index: int
    snapshot: bytes
    sent_steady_ns: int
    def __init__(self, type: _Optional[int] = ..., to: _Optional[int] = ..., term: _Optional[int] = ..., last_log_index: _Optional[int] = ..., last_log_term: _Optional[int] = ..., ok: _Optional[bool] = ..., prev_log_index: _Optional[int] = ..., prev_log_term: _Optional[int] = ..., leader_commit: _Optional[int] = ..., entries: _Optional[_Iterable[_Union[RaftEntry, _Mapping]]] = ..., match_index: _Optional[int] = ..., hint_index: _Optional[int] = ..., snapshot: _Optional[bytes] = ..., sent_steady_ns: _Optional[int] = ..., **kwargs) -> None: ...

class RaftAck(_message.Message):
    __slots__ = ()
    def __init__(self) -> None: ...
