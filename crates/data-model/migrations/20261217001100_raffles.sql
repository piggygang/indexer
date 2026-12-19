-- The PiggyGang Raffles program, read from its transactions (PIG-78).
--
-- `raffle_events` is the program's event log: every event `crates/raffles`
-- decodes, stored once. The raffle tables after it are a fold of that log,
-- and the config and registry mirrors at the end are read from the chain.
-- Nothing here is authoritative: the chain is, and every row below can be
-- rebuilt from it (architecture §9, PIG-159).
--
-- Writer contract (`indexer_data_model::raffles`), stated once:
--
--   * One Postgres transaction per signature. It locks the transaction's raffle
--     addresses (`raffle_addresses`, in address order) and then its signature
--     (an advisory lock, so readings of one transaction take turns even when
--     they share no raffle), inserts its events with `ON CONFLICT DO NOTHING
--     ... RETURNING`, and applies to the projections only the events that came
--     back, so a transaction delivered twice, by either lane, is a no-op the
--     second time. A reading may only add to what the log holds of its
--     signature, at the slot it holds it there: another event at a stored
--     index, or the signature at another slot (another execution, on a fork),
--     writes nothing and is reported, and replacing a signature's events is the
--     signature sweep's (PIG-120).
--   * An event is applied only in order: its address is not waiting for a
--     rebuild, it is no older than the newest slot applied there, and it has a
--     raffle to belong to (its create was applied). Anything else is stored
--     and not applied, and flags the address for a rebuild, which deletes the
--     address's projection rows and folds its events again in one transaction.
--   * Order inside a slot is unknown (the ingest path carries no position in
--     the block), so every step of the fold commutes with the others of its
--     slot: counts that only grow take the greatest, bit sets OR, the state
--     only moves forward, and a claim and the close of its entry accounts
--     write disjoint columns of one row, which keeps the newest close no
--     older than its last claim. The rebuild puts a slot's creates
--     first and its closes last, and sorts the rest by signature and
--     event_index only to be deterministic.
--   * A raffle's address names a new raffle once the old one is closed, so a
--     raffle is identified by the event that created it (signature and event
--     index: one transaction can create several), never by its address alone.
--     The raffles at an address follow one another, so an event belongs to the
--     newest one there if it is open or closed in the event's own slot (the
--     event ran before that close), and is an orphan otherwise; in the newest
--     one's creating slot, while the previous raffle is open, the whole slot
--     decides which raffle each event is. A transaction is one raffle's, except
--     the create's, whose events before the create are the previous raffle's
--     and after it the new one's; the rest is decided by what a raffle cannot
--     do in the slot that created it (request or take a draw, settle, have its
--     draw stuck), the prize mint and the amount a prize goes back with (all
--     its escrow, so never less than its raffle put in), and that a raffle is
--     cancelled, lets its prize go and closes once, and one that settles is
--     never cancelled. Transactions that none of it tells apart are dealt in
--     signature order and mark both raffles `end_ambiguous`. A claim goes by
--     its range (a raffle's claims follow on from its entries, the previous
--     raffle's from its total as the slot began and the new one's from 0, so a
--     raffle takes a claim only at a start its own claims reach, never two of
--     one raffle's ranges at one start, and the previous raffle closes the
--     accounts a claim of its opened before its close, never in the new
--     raffle's transaction), a close of entry accounts by whose accounts it
--     closes (the previous raffle's still open as the slot began, the new
--     raffle's only once it is cancelled, and no raffle closes one account
--     twice, so one closed twice was opened by each; the claims that could have
--     opened an account a raffle closed are its when they are one
--     transaction's, and a guess that leaves it none, or leaves a raffle two
--     ranges at one start, is not taken; two such ranges left anyway mark both
--     raffles), both weighed again once every transaction that ends a raffle is
--     placed, and one either raffle could have made marks both, guessed one at
--     a time with each guess narrowing the rest: a claim going to the new
--     raffle unless that leaves another claim to neither, and a close to the
--     raffle the claims went to, or else the previous one. A transaction that
--     does none of these is the new raffle's. A slot that reused the address
--     twice (a raffle can be cancelled in the slot that created it, give its
--     prize back and close) is placed between its last two raffles and marks
--     all of its raffles `end_ambiguous`. It ends the newest there only when it
--     holds a close for every raffle that lived in it, with its last cancel,
--     prize going back and close (created there, the newest cannot settle);
--     otherwise the newest is kept open, so its later events still count, a
--     raffle created while it is open is marked too, since it may have ended
--     before, and with no close in that later slot it closed in the earlier one
--     and takes nothing of the later, nor holds an entry account open there. A
--     raffle that ended (cancelled, or its prize gone) in an earlier slot takes
--     no claim, draw, cancel or prize event either: that event is an orphan, a
--     later raffle's whose create has not arrived, and so is every event of a
--     later slot than that orphan, until a create is folded. So a close or a
--     create that never arrives takes nothing from the next raffle, but for a
--     close missing from a slot that reused the address twice: the newest kept
--     open there takes the close of the next slot that reuses the address, as
--     the same log read complete has it, until the missing close arrives and
--     the rebuild places it again. A cleanup or a close that a raffle that
--     ended could take is its until an older event of the next raffle's
--     arrives, which flags the address: nothing in either tells the two apart.
--     A create that would change where stored events belong (orphans at its
--     address, or another raffle's events applied in its slot) is left to the
--     rebuild, and so is every event of the slot that reused the address, so
--     the result never depends on the order of arrival.
--   * The config and the two registries are NOT folded: their state moves both
--     ways, and two changes in one slot do not commute. Their events flag the
--     mirror (`raffle_mirror`), and a read of the accounts replaces it.
--
-- Enums are `text + CHECK` in the program's own snake_case names (account
-- model, section 5). A value the program adds later fails a CHECK, so the
-- writer refuses an event that carries one (`crates/raffles` skips and logs
-- it), and the release that names the value comes with a migration.

-- Settled and Cancelled share the top rank: both are terminal, and no raffle
-- reaches both. "Ended" is no state: an Active raffle past its `end_ts`.
CREATE FUNCTION raffle_state_rank(state text) RETURNS integer
    LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE
    RETURN CASE state
        WHEN 'active' THEN 0
        WHEN 'drawing' THEN 1
        WHEN 'drawn' THEN 2
        WHEN 'settled' THEN 3
        WHEN 'cancelled' THEN 3
    END;

-- One row per raffle address the program has emitted an event for: the lock
-- a writer takes (a raffle row may not exist yet when its claim arrives), the
-- newest slot applied there, and the rebuild flag.
CREATE TABLE raffle_addresses (
    address       text COLLATE "C" PRIMARY KEY CHECK (is_pubkey(address)),
    -- The newest slot of an event applied at this address. An event older
    -- than it is stored and not applied.
    applied_slot  bigint CHECK (applied_slot >= 0),
    -- Events are stored that the projections do not show yet; the next
    -- rebuild folds them. Every event of the address waits while it is set.
    dirty         boolean NOT NULL DEFAULT false,
    flagged_at    timestamptz,
    rebuilt_at    timestamptz,
    -- Events the last rebuild found no raffle for: a claim whose create was
    -- never delivered, for one. The sweep (PIG-120) brings the create, and
    -- the rebuild that follows places them.
    orphan_events integer NOT NULL DEFAULT 0 CHECK (orphan_events >= 0),
    -- The slot of the first of them that no raffle created here could take,
    -- after the newest was created: a raffle whose create is not in the log
    -- was live there, so every event of a later slot is an orphan too, until
    -- a create is folded. Set by the rebuild, read by the writer.
    unseen_raffle_slot bigint CHECK (unseen_raffle_slot >= 0),
    CONSTRAINT raffle_addresses_unseen_has_orphans
        CHECK (unseen_raffle_slot IS NULL OR orphan_events > 0)
);
CREATE INDEX raffle_addresses_dirty ON raffle_addresses (address) WHERE dirty;

-- The event log. Append-only: a row is never changed. The one write besides
-- an insert is replacing a whole signature's events once its finalized
-- execution turns out different (PIG-120), which deletes them and inserts
-- the new reading, and then rebuilds.
CREATE TABLE raffle_events (
    signature    text COLLATE "C" NOT NULL CHECK (is_signature(signature)),
    -- The event's place among the program's events in its transaction, from
    -- 0, in the order they ran, inner instructions included, and counting
    -- the events this release cannot decode: so it stays the event's
    -- identity when a later release decodes more.
    event_index  integer NOT NULL CHECK (event_index >= 0),
    slot         bigint NOT NULL CHECK (slot >= 0),
    block_time   timestamptz NOT NULL,
    name         text NOT NULL CHECK (name IN (
                     'ConfigInitialized', 'ConfigUpdated', 'AuthorityProposed',
                     'AuthorityAccepted', 'CreatorAdded', 'CreatorRemoved',
                     'PrizeAllowlisted', 'PrizeDelisted', 'RaffleCreated',
                     'EntriesClaimed', 'DrawRequested', 'WinnerDrawn',
                     'PrizeClaimed', 'PrizeReclaimed', 'RaffleCancelled',
                     'EntryAccountsClosed', 'RaffleClosed')),
    -- The raffle address the event is about; NULL for the config, authority
    -- and registry events, which name none.
    raffle       text COLLATE "C" CHECK (raffle IS NULL OR is_pubkey(raffle)),
    -- The instruction that emitted it, by its IDL name, and that
    -- instruction's accounts by the IDL's names: who signed a registry change,
    -- for the admin change log. NULL when the instruction could not be read.
    instruction  text,
    accounts     jsonb,
    -- The event's fields by the IDL's names (`indexer_data_model::raffles::
    -- Event`): addresses in base58, byte arrays in hex, enums by name. What
    -- the rebuild folds.
    data         jsonb NOT NULL,
    -- The lane or job that delivered it first.
    source       text NOT NULL
                 CHECK (source IN ('backfill', 'live', 'reconcile', 'manual', 'webhook')),
    created_at   timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (signature, event_index),
    CONSTRAINT raffle_events_raffle_shape CHECK ((raffle IS NULL) = (name IN (
        'ConfigInitialized', 'ConfigUpdated', 'AuthorityProposed', 'AuthorityAccepted',
        'CreatorAdded', 'CreatorRemoved', 'PrizeAllowlisted', 'PrizeDelisted')))
);
-- The rebuild's read, in its order.
CREATE INDEX raffle_events_raffle ON raffle_events (raffle, slot, signature, event_index)
    WHERE raffle IS NOT NULL;
-- The admin change log (PIG-151), newest first.
CREATE INDEX raffle_events_admin ON raffle_events (slot DESC, signature, event_index)
    WHERE raffle IS NULL;

CREATE FUNCTION raffle_events_append_only() RETURNS trigger
    LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'raffle_events is append-only: replace a signature''s events by deleting and inserting them';
END $$;
CREATE TRIGGER raffle_events_append_only
    BEFORE UPDATE ON raffle_events
    FOR EACH ROW EXECUTE FUNCTION raffle_events_append_only();

-- One raffle: a `RaffleCreated` and everything after it at its address up to
-- its `RaffleClosed`. Closed raffles keep their rows: the winners page and
-- draw verification read them once the accounts are gone.
--
-- A prize's name and image are the `assets` row whose `address` is
-- `prize_mint`, for a prize of a tracked collection; nothing here copies them.
CREATE TABLE raffles (
    id                   bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    address              text COLLATE "C" NOT NULL REFERENCES raffle_addresses (address),
    -- The `RaffleCreated` event, which tells two raffles at one address apart.
    -- Its index is part of it: one transaction can create several raffles.
    created_signature    text COLLATE "C" NOT NULL CHECK (is_signature(created_signature)),
    created_event_index  integer NOT NULL CHECK (created_event_index >= 0),
    created_slot         bigint NOT NULL CHECK (created_slot >= 0),
    created_block_time   timestamptz NOT NULL,

    -- From `RaffleCreated`, and never changed by anything after it.
    creator              text COLLATE "C" NOT NULL CHECK (is_pubkey(creator)),
    -- u64s the program lets a creator choose: numeric, since bigint stops at
    -- 2^63.
    nonce                numeric(20, 0) NOT NULL
                         CHECK (nonce BETWEEN 0 AND 18446744073709551615),
    created_by_authority boolean NOT NULL,
    escrow_kind          text NOT NULL CHECK (escrow_kind IN ('token', 'core')),
    -- A classic SPL Token mint, or the Core asset itself.
    prize_mint           text COLLATE "C" NOT NULL CHECK (is_pubkey(prize_mint)),
    prize_amount         numeric(20, 0) NOT NULL
                         CHECK (prize_amount BETWEEN 0 AND 18446744073709551615),
    allowlist_kind       text NOT NULL
                         CHECK (allowlist_kind IN ('collection', 'mint', 'core_collection')),
    allowlist_address    text COLLATE "C" NOT NULL CHECK (is_pubkey(allowlist_address)),
    start_ts             timestamptz NOT NULL,
    -- Entries close and the draw opens. It never moves.
    end_ts               timestamptz NOT NULL,
    draw_fee_lamports    bigint NOT NULL CHECK (draw_fee_lamports >= 0),
    -- The config's three rules at create, which claims are checked against:
    -- `[{kind, address, update_authority, symbol}]`, `symbol` as text.
    membership_rules     jsonb NOT NULL,
    entry_cap            smallint NOT NULL CHECK (entry_cap BETWEEN 0 AND 255),
    full_gang_bonus      smallint NOT NULL CHECK (full_gang_bonus BETWEEN 0 AND 255),
    min_duration         bigint NOT NULL CHECK (min_duration BETWEEN 0 AND 4294967295),
    max_duration         bigint NOT NULL CHECK (max_duration BETWEEN 0 AND 4294967295),
    rules_hash           bytea NOT NULL CHECK (octet_length(rules_hash) = 32),
    rules_uri            text NOT NULL,
    title                text NOT NULL,
    -- In the event and the instruction only: no account keeps it.
    description          text NOT NULL,

    -- The lifecycle, folded.
    state                text NOT NULL DEFAULT 'active'
                         CHECK (state IN ('active', 'drawing', 'drawn', 'settled', 'cancelled')),
    -- Entries handed out, bonuses included: the greatest any event states.
    total_entries        bigint NOT NULL DEFAULT 0 CHECK (total_entries BETWEEN 0 AND 4294967295),
    -- The first request's time, the same in every later one.
    draw_requested_at    timestamptz,
    -- The latest randomness request: the one the draw answers.
    vrf_requests         bigint NOT NULL DEFAULT 0 CHECK (vrf_requests BETWEEN 0 AND 4294967295),
    vrf_requested_slot   bigint CHECK (vrf_requested_slot >= 0),
    vrf_seed             bytea CHECK (octet_length(vrf_seed) = 32),
    vrf_request          text COLLATE "C" CHECK (is_pubkey(vrf_request)),
    -- NULL while the raffle is cancelled only by what a reclaim said, before
    -- its `RaffleCancelled` is applied.
    cancel_reason        text CHECK (cancel_reason IN
                         ('prize_defect', 'rules_defect', 'entries_compromised', 'draw_stuck', 'other')),
    cancelled_by         text COLLATE "C" CHECK (is_pubkey(cancelled_by)),
    cancelled_at         timestamptz,
    -- The slots a raffle ended in, by its cancel or by its prize leaving:
    -- after them it takes no claim, draw, cancel or prize event (see the
    -- writer contract above).
    cancelled_slot       bigint CHECK (cancelled_slot >= 0),
    -- How the prize left escrow: `claimed` by the winner, or `reclaimed` by
    -- its creator. Only the events tell the two apart.
    prize_out            text CHECK (prize_out IN ('claimed', 'reclaimed')),
    -- Where it went: the winner, or the creator.
    prize_out_to         text COLLATE "C" CHECK (is_pubkey(prize_out_to)),
    -- What left the escrow, which can be more than `prize_amount`.
    prize_out_amount     numeric(20, 0)
                         CHECK (prize_out_amount BETWEEN 0 AND 18446744073709551615),
    -- Who signed a reclaim, which anyone may.
    prize_reclaimed_by   text COLLATE "C" CHECK (is_pubkey(prize_reclaimed_by)),
    prize_out_signature  text COLLATE "C" CHECK (is_signature(prize_out_signature)),
    prize_out_at         timestamptz,
    prize_out_slot       bigint CHECK (prize_out_slot >= 0),
    closed_signature     text COLLATE "C" CHECK (is_signature(closed_signature)),
    closed_slot          bigint CHECK (closed_slot >= 0),
    closed_at            timestamptz,
    -- Set when an event of the slot that reused this raffle's address (a
    -- cancel, a prize leaving, a close, a claim or a close of entry accounts)
    -- could as well be the other raffle's there: what neither the program's
    -- rules, the entries nor the order inside a transaction tell apart (see
    -- the writer contract above). Also set on every raffle of a slot that
    -- reused its address twice, which the writer places between that slot's
    -- last two raffles, on a raffle created while one that is set is still
    -- open, on both raffles of a reuse slot that leaves one of them two ranges
    -- at one start, and on a raffle with two claims at one start in any slots
    -- (see `entry_ranges`), which only a log missing an event does.
    end_ambiguous        boolean NOT NULL DEFAULT false,
    updated_at           timestamptz NOT NULL DEFAULT now(),

    -- Only shapes that hold whatever order a slot's events arrive in.
    CONSTRAINT raffles_created UNIQUE (created_signature, created_event_index),
    CONSTRAINT raffles_cancel_shape CHECK (cancel_reason IS NULL OR state = 'cancelled'),
    CONSTRAINT raffles_cancelled_by_shape
        CHECK ((cancel_reason IS NULL) = (cancelled_by IS NULL)
           AND (cancel_reason IS NULL) = (cancelled_at IS NULL)
           AND (cancel_reason IS NULL) = (cancelled_slot IS NULL)),
    CONSTRAINT raffles_request_shape
        CHECK ((vrf_requests = 0) = (vrf_requested_slot IS NULL)
           AND (vrf_requests = 0) = (vrf_seed IS NULL)
           AND (vrf_requests = 0) = (vrf_request IS NULL)
           AND (vrf_requests = 0) = (draw_requested_at IS NULL)),
    CONSTRAINT raffles_prize_out_shape
        CHECK ((prize_out IS NULL) = (prize_out_to IS NULL)
           AND (prize_out IS NULL) = (prize_out_amount IS NULL)
           AND (prize_out IS NULL) = (prize_out_signature IS NULL)
           AND (prize_out IS NULL) = (prize_out_at IS NULL)
           AND (prize_out IS NULL) = (prize_out_slot IS NULL)
           AND (prize_reclaimed_by IS NULL OR prize_out = 'reclaimed')),
    -- Settled is reached only by a prize leaving escrow.
    CONSTRAINT raffles_settled_has_prize_out CHECK (state <> 'settled' OR prize_out IS NOT NULL),
    CONSTRAINT raffles_closed_shape
        CHECK ((closed_signature IS NULL) = (closed_slot IS NULL)
           AND (closed_signature IS NULL) = (closed_at IS NULL))
);
-- `/raffles/{address}`: the newest raffle at an address.
CREATE INDEX raffles_address ON raffles (address, created_slot DESC);
-- Browse: active, ending soon, past.
CREATE INDEX raffles_state_end ON raffles (state, end_ts);
CREATE INDEX raffles_creator ON raffles (creator, created_slot DESC);
-- Browse by prize collection, and the join to `assets` for a prize's name
-- and image.
CREATE INDEX raffles_prize_mint ON raffles (prize_mint);
CREATE TRIGGER raffles_updated_at
    BEFORE UPDATE ON raffles
    FOR EACH ROW EXECUTE FUNCTION set_updated_at();

-- One wallet's entries in one raffle (the program's `EntryPosition`). A
-- position the close of its entry accounts reached before any claim of it
-- has only the close.
CREATE TABLE entry_positions (
    raffle_id         bigint NOT NULL REFERENCES raffles (id) ON DELETE CASCADE,
    wallet            text COLLATE "C" NOT NULL CHECK (is_pubkey(wallet)),
    -- The position's after its newest claim. Each only grows, so the fold
    -- keeps the greatest, and the bits of every claim.
    entries_claimed   smallint NOT NULL DEFAULT 0 CHECK (entries_claimed BETWEEN 0 AND 255),
    collections_seen  smallint NOT NULL DEFAULT 0 CHECK (collections_seen BETWEEN 0 AND 255),
    bonus_awarded     boolean NOT NULL DEFAULT false,
    -- The entries it holds: what its ranges count, the bonus included.
    entries           bigint NOT NULL DEFAULT 0 CHECK (entries >= 0),
    first_claim_slot  bigint CHECK (first_claim_slot >= 0),
    last_claim_slot   bigint,
    closed_signature  text COLLATE "C" CHECK (is_signature(closed_signature)),
    closed_slot       bigint CHECK (closed_slot >= 0),
    closed_at         timestamptz,
    PRIMARY KEY (raffle_id, wallet),
    CONSTRAINT entry_positions_claim_shape
        CHECK ((first_claim_slot IS NULL) = (last_claim_slot IS NULL)
           AND last_claim_slot >= first_claim_slot),
    CONSTRAINT entry_positions_closed_shape
        CHECK ((closed_signature IS NULL) = (closed_slot IS NULL)
           AND (closed_signature IS NULL) = (closed_at IS NULL))
);
-- A wallet's entries across raffles.
CREATE INDEX entry_positions_wallet ON entry_positions (wallet);

-- The entry indexes a claim added, `range_count` of them from `range_start`:
-- what the draw reads to find the winner's position. A claim that added no
-- entry (it completed the set at the cap, in a raffle without a bonus) has
-- no range. A claim that finds another claim's range at its start, which
-- only a log missing an event leaves, keeps none: the range there stays, and
-- its raffle is marked `end_ambiguous`, with the raffle before it when either
-- claim is of the slot that reused the address.
CREATE TABLE entry_ranges (
    raffle_id      bigint NOT NULL REFERENCES raffles (id) ON DELETE CASCADE,
    range_start    bigint NOT NULL CHECK (range_start BETWEEN 0 AND 4294967295),
    wallet         text COLLATE "C" NOT NULL,
    range_count    smallint NOT NULL CHECK (range_count BETWEEN 1 AND 255),
    -- How many of them are the Full Gang bonus.
    bonus_entries  smallint NOT NULL,
    signature      text COLLATE "C" NOT NULL CHECK (is_signature(signature)),
    event_index    integer NOT NULL CHECK (event_index >= 0),
    slot           bigint NOT NULL CHECK (slot >= 0),
    PRIMARY KEY (raffle_id, range_start),
    FOREIGN KEY (raffle_id, wallet) REFERENCES entry_positions (raffle_id, wallet) ON DELETE CASCADE,
    CONSTRAINT entry_ranges_bonus_within CHECK (bonus_entries BETWEEN 0 AND range_count)
);
CREATE INDEX entry_ranges_wallet ON entry_ranges (raffle_id, wallet);

-- One NFT entered in one raffle (the program's `EntryReceipt`): a Token
-- Metadata mint or a Core asset. Entered once, whoever holds it after.
CREATE TABLE entry_receipts (
    raffle_id          bigint NOT NULL REFERENCES raffles (id) ON DELETE CASCADE,
    nft                text COLLATE "C" NOT NULL CHECK (is_pubkey(nft)),
    -- From the claim that entered it. NULL only while that claim is not
    -- applied and the close of the receipt is.
    wallet             text COLLATE "C",
    claim_signature    text COLLATE "C" CHECK (is_signature(claim_signature)),
    claim_event_index  integer CHECK (claim_event_index >= 0),
    claim_slot         bigint CHECK (claim_slot >= 0),
    claimed_at         timestamptz,
    closed_signature   text COLLATE "C" CHECK (is_signature(closed_signature)),
    closed_slot        bigint CHECK (closed_slot >= 0),
    closed_at          timestamptz,
    PRIMARY KEY (raffle_id, nft),
    FOREIGN KEY (raffle_id, wallet) REFERENCES entry_positions (raffle_id, wallet) ON DELETE CASCADE,
    CONSTRAINT entry_receipts_claim_shape
        CHECK ((wallet IS NULL) = (claim_signature IS NULL)
           AND (wallet IS NULL) = (claim_event_index IS NULL)
           AND (wallet IS NULL) = (claim_slot IS NULL)
           AND (wallet IS NULL) = (claimed_at IS NULL)),
    CONSTRAINT entry_receipts_closed_shape
        CHECK ((closed_signature IS NULL) = (closed_slot IS NULL)
           AND (closed_signature IS NULL) = (closed_at IS NULL))
);
-- Is this NFT entered, and where.
CREATE INDEX entry_receipts_nft ON entry_receipts (nft);
CREATE INDEX entry_receipts_wallet ON entry_receipts (raffle_id, wallet);

-- A raffle's draw (`WinnerDrawn`): one at the most. Whether the winner took
-- the prize is the raffle's `prize_out`.
CREATE TABLE winners (
    raffle_id       bigint PRIMARY KEY REFERENCES raffles (id) ON DELETE CASCADE,
    winner          text COLLATE "C" NOT NULL CHECK (is_pubkey(winner)),
    winner_index    bigint NOT NULL CHECK (winner_index BETWEEN 0 AND 4294967295),
    total_entries   bigint NOT NULL CHECK (total_entries BETWEEN 1 AND 4294967295),
    drawn_at        timestamptz NOT NULL,
    -- The VRF provider's request account the randomness was read from, and
    -- the randomness: what anyone checks the draw against.
    vrf_request     text COLLATE "C" NOT NULL CHECK (is_pubkey(vrf_request)),
    vrf_randomness  bytea NOT NULL CHECK (octet_length(vrf_randomness) = 64),
    signature       text COLLATE "C" NOT NULL CHECK (is_signature(signature)),
    event_index     integer NOT NULL CHECK (event_index >= 0),
    slot            bigint NOT NULL CHECK (slot >= 0),
    CONSTRAINT winners_index_in_range CHECK (winner_index < total_entries)
);
CREATE INDEX winners_winner ON winners (winner);
-- `/v1/winners`, newest first.
CREATE INDEX winners_drawn ON winners (drawn_at DESC, raffle_id DESC);

-- The mirrors: the program's `Config` (pause included) and its two
-- registries, as last read from the chain.
CREATE TABLE raffle_config (
    singleton          boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    authority          text COLLATE "C" NOT NULL CHECK (is_pubkey(authority)),
    -- NULL when no transfer is pending (the account holds zero).
    pending_authority  text COLLATE "C" CHECK (is_pubkey(pending_authority)),
    paused             boolean NOT NULL,
    membership_rules   jsonb NOT NULL,
    entry_cap          smallint NOT NULL CHECK (entry_cap BETWEEN 0 AND 255),
    full_gang_bonus    smallint NOT NULL CHECK (full_gang_bonus BETWEEN 0 AND 255),
    min_duration       bigint NOT NULL CHECK (min_duration BETWEEN 0 AND 4294967295),
    max_duration       bigint NOT NULL CHECK (max_duration BETWEEN 0 AND 4294967295)
);

-- Wallets that may create raffles (`CreatorEntry`).
CREATE TABLE raffle_creators (
    wallet    text COLLATE "C" PRIMARY KEY CHECK (is_pubkey(wallet)),
    -- The label as text: NULL where its bytes are not text padded with zeros.
    label     text,
    added_at  timestamptz NOT NULL
);

-- What may be a prize (`PrizeEntry`). An address can have an entry of each
-- kind.
CREATE TABLE raffle_prize_allowlist (
    kind      text NOT NULL CHECK (kind IN ('collection', 'mint', 'core_collection')),
    address   text COLLATE "C" NOT NULL CHECK (is_pubkey(address)),
    added_at  timestamptz NOT NULL,
    PRIMARY KEY (kind, address)
);

-- Whether the mirrors are behind the chain. A config or registry event raises
-- `flagged_slot`, and sets `dirty` unless the held read is from its slot or
-- later (a read reflects every transaction up to its slot); a read replaces
-- all three mirrors in one transaction, only from a slot no older than
-- `flagged_slot` (its `minContextSlot`) or the previous read.
CREATE TABLE raffle_mirror (
    singleton     boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    dirty         boolean NOT NULL DEFAULT false,
    flagged_slot  bigint CHECK (flagged_slot >= 0),
    flagged_at    timestamptz,
    read_slot     bigint CHECK (read_slot >= 0),
    read_at       timestamptz
);
INSERT INTO raffle_mirror DEFAULT VALUES;
