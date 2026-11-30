"""Serial-number range protocol shared by the two site instances.

Numbering space
---------------
An operator configures a gross range ``[lo, hi]`` and a contiguous *reserved
prefix* ``[lo, lo + reserve - 1]`` for the legacy (old) database.  The prefix is
issued by the old site only, in ascending order, until that range is sealed.
Everything above the prefix is the *foreign* range and is owned by the new
site; the new site can issue it at any time, including while the two sites are
disconnected.

First-use activation (two-phase enablement)
-------------------------------------------
Configuring the range locally is *not* enough to issue numbers: if the two
sites were allowed to issue from independently entered layouts, a typo in
``reserve`` on one side would make the reserved prefix and the foreign range
overlap, and the same serial would be committed to both databases.  The range
therefore goes through a two-phase enablement before first use::

    unconfigured --POST /api/config--> pending
    pending      --POST /api/range/verify (both ends lock the same layout)--> locked
    locked       --POST /api/range/activate (this site confirms)--> confirmed
    confirmed    --peer also confirms--> active

Only ``active`` ranges can issue or seal.  A failed cross-check lists the
differing fields and leaves the pending config unlocked so the operator can
fix it and retry.  Confirmations carry the content hash of the locked layout,
so a confirmation that arrives *after* either site changed its pending config
during the cross-check is stale and activates nothing.  If the link drops
mid-protocol the unconfirmed side simply stays pending/confirmed and the
operation can be retried after relink.  Once active, the layout is stored in
the local database and the site issues numbers even with the peer down.

Sealing and hand-over
---------------------
When the operator seals the legacy range, the old site computes

    ceiling = max(serial) actually committed in its own database, inside the
              reserved prefix (or ``lo - 1`` if it never issued anything)

and sets a flag that permanently stops it from issuing.  The still-unused tail
``[ceiling + 1, reserve_end]`` is then handed to the new site.  The new site
validates that the tail starts exactly above the old site's committed ceiling,
lies inside the reserved prefix, and does not collide with anything it has
already issued, then records it.  From then on the new site issues the lowest
unused number from ``tail ∪ foreign``.

Why this is safe
----------------
1. Every mutation on a database first takes ``pg_advisory_xact_lock`` on a
   constant key.  Because each site has its own database, this serializes all
   publish/seal/hand-over operations *within* a site, and nothing more.  In
   particular a seal and a legacy publish cannot interleave: either the publish
   commits first and is included in ``ceiling``, or the seal commits first and
   the waiting publish observes ``sealed = 1`` and is rejected.  That is the
   required "numbers committed at seal time prevail; after sealing the old site
   stops issuing" rule.
2. ``releases.serial`` is the primary key in each database, so even a replay
   can never insert the same number twice locally.
3. The two sites issue from disjoint sets of numbers: the old site only from
   ``[lo, ceiling]``, the new site only from ``[ceiling + 1, hi]`` (tail plus
   foreign).  Therefore a number can exist in at most one database.
4. Sealing and tail acceptance are idempotent.  Repeating either after a
   restart/crash returns the same recorded result; a different tail is
   rejected rather than overwriting the first.

All state lives in PostgreSQL, so an instance can be killed at any point and
the operation can be retried after it comes back.
"""
from __future__ import annotations

import json
from dataclasses import asdict, dataclass

from sqlalchemy import text
from sqlalchemy.exc import IntegrityError

from . import db

# One constant key per database.  Advisory locks are scoped to the database, so
# the old and new sites never contend with each other.
MUTATION_LOCK_KEY = 0x47534E53  # "GSNS"

K_LO = "range_lo"
K_HI = "range_hi"
K_RESERVE = "reserve"
K_SEALED = "sealed"
K_CEILING = "ceiling"
K_TAIL = "tail"
K_TAIL_ACK = "tail_ack"
K_CONFIGURED_BY = "configured_by"
K_PEER_SEALED = "peer_sealed"       # new site: legacy peer confirmed sealed
K_NOTICE_DELIVERED = "seal_notice_delivered"  # old site: seal-only notice reached peer

# First-use enablement.  ``pending_config`` is the layout the operator typed
# but which is not issuing yet; ``config_state`` is one of
# pending/locked/confirmed/active (absent = unconfigured); ``locked_hash`` is
# the content hash of the layout both ends agreed on during the cross-check.
K_PENDING = "pending_config"
K_CONFIG_STATE = "config_state"
K_LOCKED_HASH = "locked_hash"


class NumberingError(Exception):
    code = "numbering_error"
    http_status = 409


class NotConfigured(NumberingError):
    code = "not_configured"


class RangeConfig(NumberingError):
    code = "invalid_range"
    http_status = 400


class Conflict(NumberingError):
    code = "conflict"


class NoNumbersAvailable(NumberingError):
    code = "no_numbers_available"


class PeerUnavailable(NumberingError):
    code = "peer_unavailable"
    http_status = 503


class RangeNotActive(NumberingError):
    """Issue/seal attempted before the range was activated on this site."""

    code = "range_not_active"


class NotVerified(NumberingError):
    """Confirmation attempted before a successful cross-check."""

    code = "range_not_verified"


class ConfigMismatch(NumberingError):
    """The two sites hold different layouts; carries both for the diff view."""

    code = "config_mismatch"
    http_status = 409

    def __init__(self, message: str, *, local: dict, peer: dict):
        super().__init__(message)
        self.payload = {"local_config": local, "peer_config": peer}


class StaleConfirmation(NumberingError):
    """A confirmation for a layout that is no longer locked here."""

    code = "stale_confirmation"


@dataclass(frozen=True)
class Config:
    lo: int
    hi: int
    reserve: int

    @property
    def reserve_end(self) -> int:
        return self.lo + self.reserve - 1

    @property
    def foreign_lo(self) -> int:
        return self.reserve_end + 1

    def as_dict(self) -> dict:
        d = asdict(self)
        d["reserve_end"] = self.reserve_end
        d["foreign_lo"] = self.foreign_lo
        return d


def _int(value):
    return None if value is None else int(value)


def _json(value):
    return None if value is None else json.loads(value)


def _lock(conn) -> None:
    """Serialize every numbering mutation on this database."""
    conn.execute(text("SELECT pg_advisory_xact_lock(:k)"), {"k": MUTATION_LOCK_KEY})


def load_config(conn) -> Config | None:
    lo = _int(db.get_state(conn, K_LO))
    hi = _int(db.get_state(conn, K_HI))
    reserve = _int(db.get_state(conn, K_RESERVE))
    if lo is None or hi is None or reserve is None:
        return None
    return Config(lo=lo, hi=hi, reserve=reserve)


def require_config(conn) -> Config:
    cfg = load_config(conn)
    if cfg is None:
        raise NotConfigured("number range is not configured; set it through /docs first")
    return cfg


def require_active_config(conn) -> Config:
    """Config for issuing/sealing: the range must be *active* on this site.

    A pending/locked/confirmed layout is not enough — both sites must have
    locked the same layout and confirmed it before any number is issued or
    the range is sealed.
    """
    state = config_state(conn)
    if state == "active":
        cfg = load_config(conn)
        if cfg is not None:
            return cfg
    if state == "unconfigured":
        raise NotConfigured("number range is not configured; set it through /docs first")
    raise RangeNotActive(
        f"range is '{state}', not active: cross-check it with the peer "
        "(POST /api/range/verify) and confirm it on both sites "
        "(POST /api/range/activate) before issuing numbers or sealing"
    )


# ---------------------------------------------------------------------------
# First-use enablement: pending -> locked -> confirmed -> active
# ---------------------------------------------------------------------------

def config_digest(lo: int, hi: int, reserve: int) -> str:
    """Content hash identifying exactly one range layout.

    Confirmations carry this hash; a confirmation whose hash no longer matches
    the locked layout is stale and must not activate anything.
    """
    import hashlib

    return hashlib.sha256(f"{lo}:{hi}:{reserve}".encode()).hexdigest()[:16]


def config_state(conn) -> str:
    return db.get_state(conn, K_CONFIG_STATE) or "unconfigured"


def pending_config(conn) -> dict | None:
    return _json(db.get_state(conn, K_PENDING))


def locked_hash(conn) -> str | None:
    return db.get_state(conn, K_LOCKED_HASH)


def _layout(cfg: dict) -> dict:
    return {"lo": int(cfg["lo"]), "hi": int(cfg["hi"]), "reserve": int(cfg["reserve"])}


def _validate_layout(lo: int, hi: int, reserve: int) -> None:
    if lo < 0 or hi < lo:
        raise RangeConfig("need 0 <= lo <= hi")
    if reserve < 0 or reserve > hi - lo + 1:
        raise RangeConfig("reserve must fit inside [lo, hi]")


def configure(conn, lo: int, hi: int, reserve: int, *, site: str) -> dict:
    """Record the *pending* range layout (does not enable issuing by itself).

    Caller must hold the mutation lock and a transaction.  Until the range is
    active the pending layout may be corrected freely; every change drops any
    lock/confirmation derived from the previous layout, so a stale
    confirmation can never activate the changed range.  Once active, only an
    identical replay is accepted.
    """
    _validate_layout(lo, hi, reserve)

    state = config_state(conn)
    if state == "active":
        existing = load_config(conn)
        if (existing.lo, existing.hi, existing.reserve) == (lo, hi, reserve):
            return {"state": "active", "config": existing.as_dict(), "already": True}
        raise Conflict(
            f"range is already activated as {existing.lo}..{existing.hi} "
            f"with reserve {existing.reserve}; reset the databases to change it"
        )

    used = conn.execute(text("SELECT count(*) FROM releases")).scalar_one()
    if used:  # defensive: unreachable while not active, kept as a backstop
        raise Conflict("cannot change the pending range after records were published")

    prev = pending_config(conn)
    if prev is not None and _layout(prev) == {"lo": lo, "hi": hi, "reserve": reserve}:
        # Identical re-save: keep the current lock/confirmation state.
        return {"state": state, "pending": prev, "already": True}

    pending = {
        "lo": lo,
        "hi": hi,
        "reserve": reserve,
        "version": 1 if prev is None else int(prev.get("version", 0)) + 1,
    }
    db.put_state(conn, K_PENDING, json.dumps(pending))
    db.put_state(conn, K_CONFIG_STATE, "pending")
    db.put_state(conn, K_LOCKED_HASH, None)
    db.log_event(conn, site, "configure_pending", json.dumps(pending))
    return {"state": "pending", "pending": pending, "already": False}


def begin_verify(conn, *, site: str) -> dict:
    """Local side of the cross-check: the pending layout to compare, or active."""
    state = config_state(conn)
    if state == "active":
        cfg = load_config(conn)
        return {"state": "active", "config": cfg.as_dict(), "already": True}
    pending = pending_config(conn)
    if pending is None:
        raise NotConfigured("no pending range; save lo/hi/reserve on this site first")
    return {
        "state": state,
        "pending": pending,
        "hash": config_digest(pending["lo"], pending["hi"], pending["reserve"]),
    }


def apply_peer_verify(conn, payload: dict, *, site: str) -> dict:
    """``/internal/range/verify``: the peer asks us to lock the same layout.

    On a match the pending layout becomes *locked* (a confirmed site stays
    confirmed).  On a mismatch nothing stays locked — the operator may fix the
    pending config and retry — and the error carries both layouts so the
    caller can list the exact differences.
    """
    want = _layout(payload)
    digest = config_digest(want["lo"], want["hi"], want["reserve"])
    state = config_state(conn)

    if state == "active":
        cfg = load_config(conn)
        mine = {"lo": cfg.lo, "hi": cfg.hi, "reserve": cfg.reserve}
        if mine == want:
            return {"match": True, "state": "active", "already_active": True, "hash": digest}
        raise ConfigMismatch(
            "range mismatch: this site already activated a different layout",
            local=mine, peer=want,
        )

    pending = pending_config(conn)
    if pending is None:
        raise NotConfigured("this site has no pending range to compare")
    mine = _layout(pending)
    if mine != want:
        db.put_state(conn, K_CONFIG_STATE, "pending")
        db.put_state(conn, K_LOCKED_HASH, None)
        db.log_event(conn, site, "verify_mismatch",
                     json.dumps({"local": mine, "peer": want}))
        raise ConfigMismatch(
            "range mismatch: the two sites hold different pending layouts",
            local=mine, peer=want,
        )

    db.put_state(conn, K_LOCKED_HASH, digest)
    if state != "confirmed":
        state = "locked"
        db.put_state(conn, K_CONFIG_STATE, "locked")
    db.log_event(conn, site, "verify_locked", json.dumps({"hash": digest, "config": mine}))
    return {"match": True, "state": state, "hash": digest}


def complete_verify(conn, digest: str, *, site: str) -> dict:
    """Local side, after the peer accepted our cross-check: lock the layout."""
    state = config_state(conn)
    if state == "active":
        cfg = load_config(conn)
        return {"state": "active", "config": cfg.as_dict(), "already": True}
    db.put_state(conn, K_LOCKED_HASH, digest)
    if state != "confirmed":
        state = "locked"
        db.put_state(conn, K_CONFIG_STATE, "locked")
    db.log_event(conn, site, "verify_locked", json.dumps({"hash": digest}))
    return {"state": state, "hash": digest}


def confirm_local(conn, *, site: str) -> dict:
    """``/api/range/activate`` step 1: this site confirms the locked layout."""
    state = config_state(conn)
    if state == "active":
        cfg = load_config(conn)
        return {"state": "active", "config": cfg.as_dict(), "already": True}
    if state not in ("locked", "confirmed"):
        raise NotVerified(
            f"range is '{state}': cross-check it with the peer first "
            "(POST /api/range/verify)"
        )
    digest = locked_hash(conn)
    pending = pending_config(conn)
    if state == "locked":
        db.put_state(conn, K_CONFIG_STATE, "confirmed")
        db.log_event(conn, site, "activate_confirmed", json.dumps({"hash": digest}))
    return {
        "state": "confirmed",
        "hash": digest,
        "config": _layout(pending),
        "already": state == "confirmed",
    }


def apply_peer_activate(conn, payload: dict, *, site: str) -> dict:
    """``/internal/range/activate``: the peer confirmed; activate if we did too.

    A confirmation whose hash does not match the currently locked layout is
    stale — the pending config changed during the cross-check — and activates
    nothing.
    """
    digest = payload.get("hash")
    state = config_state(conn)
    if state == "active":
        cfg = load_config(conn)
        if config_digest(cfg.lo, cfg.hi, cfg.reserve) == digest:
            return {"activated": True, "already": True, "state": "active"}
        raise StaleConfirmation("this site already activated a different range layout")
    if state == "confirmed" and locked_hash(conn) == digest:
        cfg = _activate(conn, site)
        return {"activated": True, "state": "active", "config": cfg.as_dict()}
    if state == "locked" and locked_hash(conn) == digest:
        # Same layout locked, but this site's operator has not confirmed yet.
        return {"activated": False, "reason": "awaiting_local_confirmation",
                "state": "locked"}
    raise StaleConfirmation(
        f"stale confirmation for hash {digest}: this site is '{state}' with no "
        "matching locked range; the pending config may have changed during the "
        "cross-check — re-verify and confirm again"
    )


def complete_activate(conn, *, site: str) -> dict:
    """Local side, after the peer confirmed too: activate the locked layout."""
    if config_state(conn) == "active":
        cfg = load_config(conn)
        return {"state": "active", "config": cfg.as_dict(), "already": True}
    if config_state(conn) != "confirmed":
        raise NotVerified("this site has not confirmed the locked range")
    cfg = _activate(conn, site)
    return {"state": "active", "config": cfg.as_dict()}


def _activate(conn, site: str) -> Config:
    """Commit the locked layout as the issuing configuration (caller holds lock)."""
    pending = pending_config(conn)
    if pending is None:
        raise NotVerified("no pending range to activate")
    cfg = Config(lo=int(pending["lo"]), hi=int(pending["hi"]),
                 reserve=int(pending["reserve"]))
    db.put_state(conn, K_LO, str(cfg.lo))
    db.put_state(conn, K_HI, str(cfg.hi))
    db.put_state(conn, K_RESERVE, str(cfg.reserve))
    db.put_state(conn, K_SEALED, "0")
    # Before a seal the recorded ceiling is "nothing committed yet"; the old
    # site may still issue the whole prefix.  The real ceiling is computed from
    # committed data at seal time.
    db.put_state(conn, K_CEILING, str(cfg.lo - 1))
    db.put_state(conn, K_TAIL, None)
    db.put_state(conn, K_TAIL_ACK, None)
    db.put_state(conn, K_PEER_SEALED, None)
    db.put_state(conn, K_NOTICE_DELIVERED, None)
    db.put_state(conn, K_CONFIGURED_BY, site)
    db.put_state(conn, K_CONFIG_STATE, "active")
    db.log_event(conn, site, "range_activated", json.dumps(cfg.as_dict()))
    return cfg


def reset_to_pending(conn, *, site: str, reason: str) -> None:
    """Drop a lock/confirmation whose cross-check session is no longer valid."""
    if config_state(conn) in ("locked", "confirmed"):
        db.put_state(conn, K_CONFIG_STATE, "pending")
        db.put_state(conn, K_LOCKED_HASH, None)
        db.log_event(conn, site, "activation_reset", reason)


def _lowest_unused(conn, lo: int, hi: int) -> int | None:
    """Lowest number in [lo, hi] absent from this database.

    This database issues from exactly one contiguous active window at a time
    (the open legacy prefix, the handed-over tail, or the foreign range), and
    numbers inside the window are issued in ascending order without gaps.
    Therefore the lowest unused number is simply ``max(serial within the
    window) + 1``, or ``lo`` when the window has not been used yet.  The
    primary key on ``releases.serial`` still guarantees no duplicate, and the
    advisory lock serialises concurrent allocators, so this is exact.  It also
    keeps allocation O(log n) regardless of how large [lo, hi] is.
    """
    if hi < lo:
        return None
    top = conn.execute(
        text("SELECT max(serial) FROM releases WHERE serial BETWEEN :lo AND :hi"),
        {"lo": lo, "hi": hi},
    ).scalar_one()
    if top is None:
        return lo
    nxt = int(top) + 1
    return nxt if nxt <= hi else None


def _tail(conn) -> dict | None:
    return _json(db.get_state(conn, K_TAIL))


def _tail_ack(conn) -> dict | None:
    return _json(db.get_state(conn, K_TAIL_ACK))


def _next_for_control(conn, cfg: Config, sealed: bool) -> int | None:
    if sealed or cfg.reserve == 0:
        return None
    # While open, the legacy site may use the whole reserved prefix.  The
    # recorded ceiling only becomes binding at seal time.
    return _lowest_unused(conn, cfg.lo, cfg.reserve_end)


def _next_for_new(conn, cfg: Config, tail: dict | None) -> int | None:
    if tail is not None:
        n = _lowest_unused(conn, int(tail["lo"]), int(tail["hi"]))
        if n is not None:
            return n
    return _lowest_unused(conn, cfg.foreign_lo, cfg.hi)


@dataclass(frozen=True)
class SealResult:
    already: bool
    ceiling: int
    tail: dict | None

    def as_dict(self) -> dict:
        return asdict(self)


def seal_legacy(conn, cfg: Config, *, site: str, control: bool) -> SealResult:
    """Seal the legacy prefix at what this database has actually committed.

    Caller holds the mutation lock and a transaction.  The ceiling is derived
    from *committed data* (``max(serial)``), never from a client-side counter,
    which is what makes interleaving with legacy inserts well-defined.
    """
    if not control:
        raise Conflict("only the legacy/control site may seal its own range")

    stored_ceiling = _int(db.get_state(conn, K_CEILING))
    if db.get_state(conn, K_SEALED) == "1":
        return SealResult(
            already=True,
            ceiling=stored_ceiling if stored_ceiling is not None else cfg.reserve_end,
            tail=_tail(conn),
        )

    max_committed = conn.execute(
        text("SELECT max(serial) FROM releases WHERE serial BETWEEN :lo AND :hi"),
        {"lo": cfg.lo, "hi": cfg.reserve_end},
    ).scalar_one()

    ceiling = (cfg.lo - 1) if max_committed is None else int(max_committed)
    # Defensive: the ceiling may never move below a previously recorded value
    # (only meaningful for a retried seal; the initial value is lo - 1).
    if stored_ceiling is not None and stored_ceiling > cfg.lo - 1:
        ceiling = max(ceiling, stored_ceiling)

    tail = None
    if cfg.reserve and ceiling < cfg.reserve_end:
        tail = {"lo": ceiling + 1, "hi": cfg.reserve_end, "ceiling": ceiling}

    db.put_state(conn, K_SEALED, "1")
    db.put_state(conn, K_CEILING, str(ceiling))
    db.put_state(conn, K_TAIL, None if tail is None else json.dumps(tail))
    db.log_event(
        conn,
        site,
        "seal_legacy",
        json.dumps(
            {
                "ceiling": ceiling,
                "reserve_end": cfg.reserve_end,
                "tail": tail,
                "max_committed": None if max_committed is None else int(max_committed),
            }
        ),
    )
    return SealResult(already=False, ceiling=ceiling, tail=tail)


def apply_tail(conn, cfg: Config, payload: dict, *, site: str, control: bool) -> dict:
    """Accept the tail handed over by the legacy site (idempotent).

    Validations make a corrupted or stale hand-over a hard error instead of a
    silent overlap:

    * tail is non-empty, inside the reserved prefix, and starts at ceiling + 1;
    * this database has not already issued a number inside the tail;
    * no different tail has been accepted before.
    """
    if control:
        raise Conflict("the legacy/control site does not accept a tail")
    lo = payload.get("lo")
    hi = payload.get("hi")
    ceiling = payload.get("ceiling")
    if not isinstance(lo, int) or not isinstance(hi, int) or not isinstance(ceiling, int):
        raise RangeConfig("tail must be {lo:int, hi:int, ceiling:int}")
    if lo > hi:
        raise RangeConfig("tail needs lo <= hi")
    if ceiling != lo - 1:
        raise RangeConfig("tail must start immediately above the sealed ceiling")
    if lo < cfg.lo or hi > cfg.reserve_end:
        raise RangeConfig(
            f"tail {lo}..{hi} must lie inside the reserved prefix {cfg.lo}..{cfg.reserve_end}"
        )

    peer_cfg = payload.get("config")
    if peer_cfg is not None:
        expected = {"lo": cfg.lo, "hi": cfg.hi, "reserve": cfg.reserve}
        got = {k: peer_cfg.get(k) for k in ("lo", "hi", "reserve")}
        if got != expected:
            raise Conflict(
                f"range mismatch: legacy site is configured {got}, this site is {expected}; "
                "enter the same range at both ends before handing over"
            )

    wanted = {"lo": lo, "hi": hi, "ceiling": ceiling}
    # Receiving a tail is itself proof the legacy site sealed.
    db.put_state(conn, K_PEER_SEALED, "1")
    existing = _tail(conn)
    if existing is not None:
        # Idempotent replay comes *before* the overlap check: after this site
        # has already issued numbers from the tail, a retried hand-over must
        # still succeed as a no-op.
        if existing == wanted:
            return {"accepted": True, "tail": existing, "already": True}
        raise Conflict(f"a different tail {existing} was already accepted")

    overlap = conn.execute(
        text("SELECT count(*) FROM releases WHERE serial BETWEEN :lo AND :hi"),
        {"lo": lo, "hi": hi},
    ).scalar_one()
    if overlap:
        raise Conflict(f"tail {lo}..{hi} overlaps {overlap} serial(s) already issued here")
    db.put_state(conn, K_TAIL, json.dumps(wanted))
    db.log_event(conn, site, "tail_accepted", json.dumps(wanted))
    return {"accepted": True, "tail": wanted, "already": False}


def record_notice_delivered(conn, *, site: str, control: bool) -> dict:
    """Old site records that the no-tail seal notice reached the peer."""
    if not control:
        raise Conflict("only the legacy/control site records the seal notice")
    if db.get_state(conn, K_NOTICE_DELIVERED) == "1":
        return {"delivered": True, "already": True}
    db.put_state(conn, K_NOTICE_DELIVERED, "1")
    db.log_event(conn, site, "seal_notice_delivered", None)
    return {"delivered": True, "already": False}


def record_peer_sealed(conn, payload: dict | None, *, site: str, control: bool) -> dict:
    """New site records that the legacy site is sealed (possibly with no tail).

    Needed for the "every reserved number was used" case: there is no tail to
    hand over, but the new site should still know the old site stopped issuing.
    Idempotent.
    """
    if control:
        raise Conflict("only the receiving site records the peer's seal notice")
    payload = payload or {}
    peer_cfg = payload.get("config")
    if peer_cfg is not None:
        cfg = require_active_config(conn)
        expected = {"lo": cfg.lo, "hi": cfg.hi, "reserve": cfg.reserve}
        got = {k: peer_cfg.get(k) for k in ("lo", "hi", "reserve")}
        if got != expected:
            raise Conflict(
                f"range mismatch: legacy site is configured {got}, this site is {expected}; "
                "enter the same range at both ends before handing over"
            )
    existing = db.get_state(conn, K_PEER_SEALED)
    if existing == "1":
        return {"peer_sealed": True, "already": True}
    db.put_state(conn, K_PEER_SEALED, "1")
    db.log_event(conn, site, "peer_sealed", json.dumps(payload))
    return {"peer_sealed": True, "already": False}


def record_ack(conn, payload: dict, *, site: str, control: bool) -> dict:
    """Legacy site records that the new site confirmed the hand-over (idempotent)."""
    if not control:
        raise Conflict("only the legacy/control site records the acknowledgement")
    existing = _tail_ack(conn)
    if existing is not None:
        if existing == payload:
            return {"ack": existing, "already": True}
        raise Conflict(f"a different tail acknowledgement {existing} is already recorded")
    db.put_state(conn, K_TAIL_ACK, json.dumps(payload))
    db.log_event(conn, site, "tail_acked", json.dumps(payload))
    return {"ack": payload, "already": False}


def publish(conn, cfg: Config, *, site: str, title: str, client_ref: str | None,
            control: bool) -> dict:
    """Allocate and insert exactly one serial (caller holds lock + transaction)."""
    if client_ref:
        existing = conn.execute(
            text("SELECT serial, title FROM releases WHERE client_ref = :ref"),
            {"ref": client_ref},
        ).first()
        if existing is not None:
            return {
                "serial": int(existing[0]),
                "site": site,
                "title": existing[1],
                "client_ref": client_ref,
                "idempotent_replay": True,
            }

    sealed = db.get_state(conn, K_SEALED) == "1"
    if control:
        if sealed:
            raise NoNumbersAvailable("legacy range is sealed; this site issues no more numbers")
        serial = _next_for_control(conn, cfg, sealed)
        if serial is None:
            raise NoNumbersAvailable(
                f"legacy reserved range {cfg.lo}..{cfg.reserve_end} is exhausted"
            )
    else:
        serial = _next_for_new(conn, cfg, _tail(conn))
        if serial is None:
            raise NoNumbersAvailable(f"number range {cfg.lo}..{cfg.hi} is exhausted")

    try:
        db.insert_release(conn, serial, site, title, client_ref)
    except IntegrityError as exc:  # pragma: no cover - PK backstop
        raise Conflict(f"serial {serial} is already committed") from exc
    db.log_event(conn, site, "publish", json.dumps({"serial": serial, "title": title}))
    return {
        "serial": serial,
        "site": site,
        "title": title,
        "client_ref": client_ref,
        "idempotent_replay": False,
    }


def status(conn, *, site: str, control: bool) -> dict:
    cfg = load_config(conn)
    cfg_state = config_state(conn)
    pending = pending_config(conn)
    sealed = db.get_state(conn, K_SEALED) == "1"
    # On the new site the local seal flag is not used; "sealed" there means the
    # legacy site has confirmed it sealed (with or without a tail).
    peer_sealed = db.get_state(conn, K_PEER_SEALED) == "1" or (
        not control and _tail(conn) is not None
    )
    if not control:
        sealed = peer_sealed
    ceiling = _int(db.get_state(conn, K_CEILING))
    tail = _tail(conn)
    ack = _tail_ack(conn)
    count = conn.execute(text("SELECT count(*) FROM releases")).scalar_one()
    max_serial = conn.execute(text("SELECT max(serial) FROM releases")).scalar_one()

    if cfg is None:
        next_serial = None
    elif control:
        next_serial = _next_for_control(conn, cfg, sealed)
    else:
        next_serial = _next_for_new(conn, cfg, tail)

    # Hand-over view.  "sealed" on the new site means the peer sealed its
    # prefix and a tail (possibly empty) has reached us.
    ack_match = None if ack is None or tail is None else all(
        ack.get(k) == tail.get(k) for k in ("lo", "hi", "ceiling")
    )
    if control:
        if not sealed:
            handover = {"sealed": False, "complete": False, "pending": False}
        elif tail is None:
            # Nothing to hand over, but the seal-only notice still has to reach
            # the peer; until it does the hand-over is reported as pending.
            delivered = db.get_state(conn, K_NOTICE_DELIVERED) == "1"
            handover = {
                "sealed": True,
                "complete": delivered,
                "pending": not delivered,
            }
        else:
            handover = {
                "sealed": True,
                "complete": bool(ack_match),
                "pending": not bool(ack_match),
            }
    else:
        handover = {
            "sealed": bool(peer_sealed or tail is not None),
            "complete": bool(peer_sealed or tail is not None),
            "pending": False,
        }

    return {
        "site": site,
        "role": "old" if control else "new",
        "config_state": cfg_state,
        "pending_config": pending,
        "locked_hash": locked_hash(conn),
        "config": cfg.as_dict() if cfg else None,
        "sealed": sealed,
        "ceiling": ceiling,
        "tail": tail,
        "tail_ack": ack,
        "peer_sealed": peer_sealed,
        "handover": handover,
        "count": count,
        "max_serial": None if max_serial is None else int(max_serial),
        "next_serial": next_serial,
    }
