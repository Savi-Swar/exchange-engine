from google.protobuf.internal import containers as _containers
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from collections.abc import Iterable as _Iterable, Mapping as _Mapping
from typing import ClassVar as _ClassVar, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class Imp(_message.Message):
    __slots__ = ("tagid", "bidfloor_micros", "w", "h")
    TAGID_FIELD_NUMBER: _ClassVar[int]
    BIDFLOOR_MICROS_FIELD_NUMBER: _ClassVar[int]
    W_FIELD_NUMBER: _ClassVar[int]
    H_FIELD_NUMBER: _ClassVar[int]
    tagid: str
    bidfloor_micros: int
    w: int
    h: int
    def __init__(self, tagid: _Optional[str] = ..., bidfloor_micros: _Optional[int] = ..., w: _Optional[int] = ..., h: _Optional[int] = ...) -> None: ...

class AuctionRequest(_message.Message):
    __slots__ = ("id", "imp", "site_domain", "user_id", "tmax_ms", "client_tag")
    ID_FIELD_NUMBER: _ClassVar[int]
    IMP_FIELD_NUMBER: _ClassVar[int]
    SITE_DOMAIN_FIELD_NUMBER: _ClassVar[int]
    USER_ID_FIELD_NUMBER: _ClassVar[int]
    TMAX_MS_FIELD_NUMBER: _ClassVar[int]
    CLIENT_TAG_FIELD_NUMBER: _ClassVar[int]
    id: str
    imp: Imp
    site_domain: str
    user_id: str
    tmax_ms: int
    client_tag: int
    def __init__(self, id: _Optional[str] = ..., imp: _Optional[_Union[Imp, _Mapping]] = ..., site_domain: _Optional[str] = ..., user_id: _Optional[str] = ..., tmax_ms: _Optional[int] = ..., client_tag: _Optional[int] = ...) -> None: ...

class AuctionResponse(_message.Message):
    __slots__ = ("id", "sold", "winner", "clearing_price_micros", "winning_bid_micros", "bidders_asked", "bids_received", "bids_timed_out", "admitted", "seq", "client_tag")
    ID_FIELD_NUMBER: _ClassVar[int]
    SOLD_FIELD_NUMBER: _ClassVar[int]
    WINNER_FIELD_NUMBER: _ClassVar[int]
    CLEARING_PRICE_MICROS_FIELD_NUMBER: _ClassVar[int]
    WINNING_BID_MICROS_FIELD_NUMBER: _ClassVar[int]
    BIDDERS_ASKED_FIELD_NUMBER: _ClassVar[int]
    BIDS_RECEIVED_FIELD_NUMBER: _ClassVar[int]
    BIDS_TIMED_OUT_FIELD_NUMBER: _ClassVar[int]
    ADMITTED_FIELD_NUMBER: _ClassVar[int]
    SEQ_FIELD_NUMBER: _ClassVar[int]
    CLIENT_TAG_FIELD_NUMBER: _ClassVar[int]
    id: str
    sold: bool
    winner: int
    clearing_price_micros: int
    winning_bid_micros: int
    bidders_asked: int
    bids_received: int
    bids_timed_out: int
    admitted: int
    seq: int
    client_tag: int
    def __init__(self, id: _Optional[str] = ..., sold: _Optional[bool] = ..., winner: _Optional[int] = ..., clearing_price_micros: _Optional[int] = ..., winning_bid_micros: _Optional[int] = ..., bidders_asked: _Optional[int] = ..., bids_received: _Optional[int] = ..., bids_timed_out: _Optional[int] = ..., admitted: _Optional[int] = ..., seq: _Optional[int] = ..., client_tag: _Optional[int] = ...) -> None: ...

class BidRequest(_message.Message):
    __slots__ = ("id", "imp", "site_domain", "user_id", "tmax_ms", "advertiser")
    ID_FIELD_NUMBER: _ClassVar[int]
    IMP_FIELD_NUMBER: _ClassVar[int]
    SITE_DOMAIN_FIELD_NUMBER: _ClassVar[int]
    USER_ID_FIELD_NUMBER: _ClassVar[int]
    TMAX_MS_FIELD_NUMBER: _ClassVar[int]
    ADVERTISER_FIELD_NUMBER: _ClassVar[int]
    id: str
    imp: Imp
    site_domain: str
    user_id: str
    tmax_ms: int
    advertiser: int
    def __init__(self, id: _Optional[str] = ..., imp: _Optional[_Union[Imp, _Mapping]] = ..., site_domain: _Optional[str] = ..., user_id: _Optional[str] = ..., tmax_ms: _Optional[int] = ..., advertiser: _Optional[int] = ...) -> None: ...

class BidResponse(_message.Message):
    __slots__ = ("id", "price_micros", "creative_id")
    ID_FIELD_NUMBER: _ClassVar[int]
    PRICE_MICROS_FIELD_NUMBER: _ClassVar[int]
    CREATIVE_ID_FIELD_NUMBER: _ClassVar[int]
    id: str
    price_micros: int
    creative_id: str
    def __init__(self, id: _Optional[str] = ..., price_micros: _Optional[int] = ..., creative_id: _Optional[str] = ...) -> None: ...

class RegisterRequest(_message.Message):
    __slots__ = ("address", "advertiser", "daily_budget_micros")
    ADDRESS_FIELD_NUMBER: _ClassVar[int]
    ADVERTISER_FIELD_NUMBER: _ClassVar[int]
    DAILY_BUDGET_MICROS_FIELD_NUMBER: _ClassVar[int]
    address: str
    advertiser: int
    daily_budget_micros: int
    def __init__(self, address: _Optional[str] = ..., advertiser: _Optional[int] = ..., daily_budget_micros: _Optional[int] = ...) -> None: ...

class RegisterResponse(_message.Message):
    __slots__ = ("advertiser",)
    ADVERTISER_FIELD_NUMBER: _ClassVar[int]
    advertiser: int
    def __init__(self, advertiser: _Optional[int] = ...) -> None: ...

class StatsRequest(_message.Message):
    __slots__ = ()
    def __init__(self) -> None: ...

class BidderStats(_message.Message):
    __slots__ = ("advertiser", "address", "requests", "bids", "timeouts", "errors", "skipped_open", "wins", "spent_micros", "daily_budget_micros", "pacing_bp", "circuit_open")
    ADVERTISER_FIELD_NUMBER: _ClassVar[int]
    ADDRESS_FIELD_NUMBER: _ClassVar[int]
    REQUESTS_FIELD_NUMBER: _ClassVar[int]
    BIDS_FIELD_NUMBER: _ClassVar[int]
    TIMEOUTS_FIELD_NUMBER: _ClassVar[int]
    ERRORS_FIELD_NUMBER: _ClassVar[int]
    SKIPPED_OPEN_FIELD_NUMBER: _ClassVar[int]
    WINS_FIELD_NUMBER: _ClassVar[int]
    SPENT_MICROS_FIELD_NUMBER: _ClassVar[int]
    DAILY_BUDGET_MICROS_FIELD_NUMBER: _ClassVar[int]
    PACING_BP_FIELD_NUMBER: _ClassVar[int]
    CIRCUIT_OPEN_FIELD_NUMBER: _ClassVar[int]
    advertiser: int
    address: str
    requests: int
    bids: int
    timeouts: int
    errors: int
    skipped_open: int
    wins: int
    spent_micros: int
    daily_budget_micros: int
    pacing_bp: int
    circuit_open: bool
    def __init__(self, advertiser: _Optional[int] = ..., address: _Optional[str] = ..., requests: _Optional[int] = ..., bids: _Optional[int] = ..., timeouts: _Optional[int] = ..., errors: _Optional[int] = ..., skipped_open: _Optional[int] = ..., wins: _Optional[int] = ..., spent_micros: _Optional[int] = ..., daily_budget_micros: _Optional[int] = ..., pacing_bp: _Optional[int] = ..., circuit_open: _Optional[bool] = ...) -> None: ...

class StatsResponse(_message.Message):
    __slots__ = ("auctions", "sold", "revenue_micros", "day", "tmax_ms", "bidders")
    AUCTIONS_FIELD_NUMBER: _ClassVar[int]
    SOLD_FIELD_NUMBER: _ClassVar[int]
    REVENUE_MICROS_FIELD_NUMBER: _ClassVar[int]
    DAY_FIELD_NUMBER: _ClassVar[int]
    TMAX_MS_FIELD_NUMBER: _ClassVar[int]
    BIDDERS_FIELD_NUMBER: _ClassVar[int]
    auctions: int
    sold: int
    revenue_micros: int
    day: int
    tmax_ms: int
    bidders: _containers.RepeatedCompositeFieldContainer[BidderStats]
    def __init__(self, auctions: _Optional[int] = ..., sold: _Optional[int] = ..., revenue_micros: _Optional[int] = ..., day: _Optional[int] = ..., tmax_ms: _Optional[int] = ..., bidders: _Optional[_Iterable[_Union[BidderStats, _Mapping]]] = ...) -> None: ...
