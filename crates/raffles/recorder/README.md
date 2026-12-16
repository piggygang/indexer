# raffles-recorder

Records the PiggyGang Raffles program's transactions on a local
`solana-test-validator` into [`../tests/fixtures`](../tests/fixtures), which
`cargo test -p indexer-raffles` decodes (`tests/fixtures.rs`, PIG-119). Each
file is the node's `getTransaction` answer, verbatim, with
`maxSupportedTransactionVersion: 1` like the indexer asks for. `manifest.json`
says what each one is and what recorded it.

The recorder is a Cargo workspace of its own, on its own toolchain
(`rust-toolchain.toml`, Rust 1.95). It needs the Solana client and Anchor 1.2.2
to build and sign transactions, and the indexer (Rust 1.90) must never link
either. Nothing in the indexer depends on it. CI doesn't build it, and the
Dockerfile never sees it (`.dockerignore`). The fixtures it writes are
committed, so the tests need neither it nor a validator.

## What it records

On one validator, in this order:

- `init_config`, `update_config`, `creator_add`, `creator_remove`,
  `allowlist_add` (a mint and a Core collection) and `allowlist_remove`.
- A token raffle that is drawn: the claims (one wallet with a pig under each of
  the three membership rules, the Full Gang, and one with a single pig),
  `request_draw`, ORAO's answer, `fulfill_draw`, `claim_prize`,
  `close_entry_accounts`, `close_raffle`.
- A Core raffle that the config's authority creates without a creator entry.
  One of its claims is a version-0 transaction that takes its accounts from an
  address lookup table. Then it is drawn, `claim_core_prize`,
  `close_core_raffle`.
- A token raffle that ends without an entry: `reclaim_prize`, `close_raffle`.
- A Core raffle that the authority cancels: `cancel_raffle`, a
  `claim_entries` that fails on it (recorded as a failed transaction),
  `reclaim_core_prize` by a wallet that isn't the creator, `close_core_raffle`.
- `set_authority` to a Squads v4 multisig's vault. The vault then runs
  `accept_authority` and a pausing `update_config` through the multisig's
  execute, so the program runs as an inner instruction.

Three of them are recorded a second time in the index form
(`*.index-form.json`, `"encoding": "json"`): the Full Gang claim, the
version-0 claim and the multisig's `accept_authority`.

A local validator can't wait out some paths: the break-glass cancel (7 days
after the first request), a second request for the randomness (750 slots), and
a reclaim once the winner's claim window has closed (30 days). They are the
recorded instructions with other arguments or in another state, and the unit
tests decode those.

## Running it

You need:

- `solana-test-validator` from Agave 4.x on `PATH`, and nothing answering on
  `127.0.0.1:8899`.
- A clean checkout of [piggygang/raffles-program](https://github.com/piggygang/raffles-program)
  at the commit that the root `Cargo.toml` pins for `raffles-client`, with the
  program built:

  ```sh
  git -C <raffles-program> checkout <rev>
  (cd <raffles-program> && anchor build --ignore-keys)
  ```

  The recorder loads `target/deploy/raffles.so` at the program's own address.
  It also loads the programs and accounts in
  `programs/raffles/tests/fixtures`: Token Metadata, mpl-core, Squads, and
  ORAO with its network state, whose fulfillment authorities it replaces with
  keys of its own. Before it starts, it checks that the checkout is clean and
  that its `idls/raffles.json` is byte for byte the one `raffles-client` pins.

Then:

```sh
cd crates/raffles/recorder
cargo run -- --program-repo <raffles-program>
cd ../../..
cargo test -p indexer-raffles
```

A run takes two to three minutes, most of it waiting for the raffles' end
times. It replaces the recordings in `tests/fixtures`: the files that its
`manifest.json` lists, and the manifest. Nothing else there is touched.
`--out <dir>` records elsewhere, into a new or empty directory or one the
recorder wrote. A directory with any other JSON is refused before the
validator starts, and so is a `manifest.json` that isn't the recorder's: the
recorder knows its own by the `about` line it writes, so changing that line
means removing the old recordings by hand once.

The recordings are written to a new directory under the system's temporary
one, which only you can enter, and are put in place once the run has them all.
Until the new set is in, the old one is only set aside, and an error puts it
back, so a run that fails leaves `tests/fixtures` as it was. Putting them in
place never replaces a file: one that turns up where a recording goes, while
the recorder runs, is such an error. The validator works in a directory of the
same kind as the recordings. Both go when the run ends.

While it puts them in place, a recording is `<name>.json.incoming` and an
old one set aside is `<name>.json.earlier`. If a run leaves one behind (it
couldn't remove it, and says so, or it was stopped halfway), the next run
refuses the directory before the validator starts, and so does the test that
every file is listed. Check that the rest of the directory is as it should be
(for `tests/fixtures`, `git status`), then remove them.

Every key in the recordings except the programs' is new on each run, so a rerun
changes every file. The tests name no address and don't care. Don't edit a
recording by hand: rerun the recorder.

## When the pin moves

A new release of the program means new fixtures. Move `rev` (or the tag) in
both the root `Cargo.toml` and this one, check out and build that commit, rerun
the recorder, then run the tests. A release that changes the interface fails
the crate's conformance tests before it gets that far, until the typed model
follows the IDL.

## Addresses

The recordings are the one place outside `config/` where this repository holds
on-chain addresses (CLAUDE.md, "Data model rules"). Most are the recorder's
throwaway keys or addresses derived from them. The rest are programs and
sysvars: the raffles program's `declare_id!`, ORAO, Squads, Metaplex and SPL.
The tests read the program's address from `manifest.json` and nothing else.
The decoder itself takes the address as an argument, which at run time comes
from `config/<cluster>/raffles.toml`.
