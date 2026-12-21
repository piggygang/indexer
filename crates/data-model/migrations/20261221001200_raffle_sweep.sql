-- The raffles signature sweep (PIG-120): where it keeps its checkpoint, and
-- the part of the writer contract `20261217001100_raffles.sql` left to it.
--
-- A delivery reads a transaction once, at `confirmed`, and may only add to
-- what the log holds of its signature. The sweep reads every signature the
-- finalized chain lists for the program, the ones the log already has
-- included, and what it reads is what stands
-- (`indexer_data_model::raffles::settle` and `remove`):
--
--   * One Postgres transaction per signature, under a delivery's locks: the
--     raffle addresses in address order, those of the events stored for the
--     signature as well as those of the finalized reading, and then the
--     signature.
--   * The finalized reading agrees with the log when the log holds the
--     signature at the reading's slot or not at all, every stored event the
--     reading also has is the same event, and no stored event has an index the
--     transaction did not emit. The reading says how many events the program
--     emitted, the ones this release cannot read included: a stored event at
--     an index below that count which the reading lacks is one this release
--     cannot read, and the reading says nothing against it.
--   * A reading that agrees is written as a delivery's is: its new events are
--     inserted and applied in order. One that brings nothing new changes
--     nothing.
--   * A reading that does not agree replaces the signature's events: the
--     stored ones are deleted and the reading's inserted, none of them applied.
--     Every address either reading names is flagged for a rebuild, which is
--     what takes the deleted events out of the projections, and the mirror is
--     flagged when either holds a config or registry event, whatever it was
--     last read at: that read may have been of the fork.
--   * A signature the finalized chain does not have, or has as a failed
--     transaction, emitted nothing: its events are deleted the same way, with
--     nothing in their place. If it runs again later, that execution is listed
--     and read like any other. "Does not have" is about the execution the log
--     held when the chain was asked: where the log holds the signature in
--     another slot by the time its lock is had, nothing is deleted.
--   * The sweep reads a slot once, so nothing the log holds in a slot its
--     checkpoint has passed may go unasked. The checkpoint moves past a slot
--     in one transaction with putting on the cursor's `pending` list every
--     signature the log holds there that the sweep did not just verify; and a
--     delivery (`raffles::record`) that stores an event in a slot the
--     checkpoint has passed puts its own signature there before it commits.
--     The two take turns on an advisory lock (class 120: the move holds it
--     exclusively from before it reads the log, a delivery shared from before
--     it reads the checkpoint), or a delivery could read the old checkpoint
--     and commit after the log was read without its event. A signature
--     leaves the list only in the transaction that settles or removes it,
--     under its own lock, so a delivery that comes after puts it back.

-- The state of the program's periodic jobs: what `backfill_state` is for a
-- collection's. That table is keyed by collection and its schedule waits for
-- every enabled one, and the program is no collection: a cluster that tracks
-- none, as devnet does, would never run the job.
--
-- `kind = 'signature_sweep'`: `cursor` is the checkpoint, `{"signature",
-- "slot"}`. Every signature the finalized chain lists for the program in that
-- slot or an earlier one has been settled, and the next run reads the slots
-- after it; the signature is the newest the listing had there. It moves a
-- whole slot at a time, so a run that stopped inside a slot reads that slot
-- again, and it never moves back. `"pending"`, where there is any, lists the
-- signatures of slots the checkpoint has passed that nothing has held against
-- the finalized chain yet: the ones it passed unverified, the ones a delivery
-- wrote behind it, and of those the ones a run asked after and got no last
-- word on. No run reads their slots again, so every run asks after them by
-- name. `finished_at` is when the last run ended,
-- which is what the schedule reads; NULL while a run is under way or was cut
-- short, which makes the job due at once. `progress` holds the last run's
-- counters, `corrections` among them, the drift metric.
CREATE TABLE raffle_job_state (
    -- The program the job ran for. A cursor is a signature of that program's,
    -- and means nothing to another one.
    program_id   text COLLATE "C" NOT NULL CHECK (is_pubkey(program_id)),
    kind         text NOT NULL CHECK (kind ~ '^[a-z_]+$'),
    status       text NOT NULL DEFAULT 'idle'
                 CHECK (status IN ('idle', 'running', 'done', 'failed')),
    cursor       jsonb NOT NULL DEFAULT '{}'::jsonb,
    progress     jsonb NOT NULL DEFAULT '{}'::jsonb,
    last_error   text,
    started_at   timestamptz,
    finished_at  timestamptz,
    updated_at   timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (program_id, kind)
);

-- The log by slot: after a run the sweep asks which signatures the log holds
-- in the slots it covered, to find the ones the finalized chain did not list.
CREATE INDEX raffle_events_slot ON raffle_events (slot, signature);
