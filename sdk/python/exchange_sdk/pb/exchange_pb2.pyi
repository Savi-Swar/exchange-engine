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
    NEW: OrderRequest.Kind
    CANCEL: OrderRequest.Kind
    REPLACE: OrderRequest.Kind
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
    __slots__ = ("shard", "shards", "symbols", "messages", "events", "last_seq")
    SHARD_FIELD_NUMBER: _ClassVar[int]
    SHARDS_FIELD_NUMBER: _ClassVar[int]
    SYMBOLS_FIELD_NUMBER: _ClassVar[int]
    MESSAGES_FIELD_NUMBER: _ClassVar[int]
    EVENTS_FIELD_NUMBER: _ClassVar[int]
    LAST_SEQ_FIELD_NUMBER: _ClassVar[int]
    shard: int
    shards: int
    symbols: int
    messages: int
    events: int
    last_seq: int
    def __init__(self, shard: _Optional[int] = ..., shards: _Optional[int] = ..., symbols: _Optional[int] = ..., messages: _Optional[int] = ..., events: _Optional[int] = ..., last_seq: _Optional[int] = ...) -> None: ...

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
