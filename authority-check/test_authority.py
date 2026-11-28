"""Tests for authority.py. Every key in here is synthetic: the hash of a label.

    python3 -I -m unittest discover -s authority-check

No network: the RPC tests talk to a server on loopback that this file starts.
"""

from __future__ import annotations

import base64
import contextlib
import hashlib
import os
import io
import json
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from unittest import mock

import authority as a


def key(label: str) -> bytes:
    return hashlib.sha256(label.encode()).digest()


def address(label: str) -> str:
    return a.b58encode(key(label))


PROGRAMS = {"token_metadata": address("token metadata program"), "spl_token": address("token program")}
AUTHORITY = address("the expected update authority")
STRANGER = address("somebody else")
CORE_PROGRAM = address("core program")
COLLECTION = address("core collection")


def u32(value: int) -> bytes:
    return value.to_bytes(4, "little")


def u64(value: int) -> bytes:
    return value.to_bytes(8, "little")


def text(value: str, width: int = 0) -> bytes:
    raw = value.encode().ljust(width, b"\0")
    return u32(len(raw)) + raw


def mint_account(supply: int = 1, decimals: int = 0, owner: str = None) -> dict:
    data = u32(1) + key("mint authority") + u64(supply) + bytes([decimals, 1]) + u32(0) + bytes(32)
    return {"owner": owner or PROGRAMS["spl_token"], "data": data}


def metadata_account(mint: str, authority: str = AUTHORITY, mutable: int = 1,
                     uri: str = "https://example.invalid/1.json", tail: bytes = None,
                     owner: str = None) -> dict:
    data = bytes([4]) + a.b58decode(authority) + a.b58decode(mint)
    # Padded to fixed widths, as every 2021 metadata account is.
    data += text("#1", 32) + text("SYN", 10) + text(uri, 200) + (500).to_bytes(2, "little")
    data += bytes([1]) + u32(2) + key("creator one") + bytes([1, 0]) + key("creator two") + bytes([0, 100])
    data += bytes([1, mutable])
    # edition nonce Some(254), then no token standard, collection or uses
    data += (bytes([1, 254, 0, 0, 0]) if tail is None else tail)
    return {"owner": owner or PROGRAMS["token_metadata"], "data": data.ljust(679, b"\0")}


def core_plugins(base_length: int, plugins: list) -> bytes:
    """Header, plugin bodies and registry, laid out the way the program does."""
    at = base_length + 9
    bodies = records = b""
    for kind, authority, body in plugins:
        records += bytes([kind]) + authority + u64(at)
        bodies += bytes([kind]) + body
        at += 1 + len(body)
    return bytes([3]) + u64(at) + bodies + bytes([4]) + u32(len(plugins)) + records + u32(0)


def core_collection(authority: str = AUTHORITY, plugins: list = None, size: int = 2,
                    uri: str = "https://example.invalid/c.json", name: str = "Synthetic") -> dict:
    data = bytes([5]) + a.b58decode(authority) + text(name) + text(uri) + u32(size + 1) + u32(size)
    if plugins:
        data += core_plugins(len(data), plugins)
    return {"owner": CORE_PROGRAM, "data": data}


def core_asset(label: str, plugins: list = None, collection: str = COLLECTION) -> dict:
    data = bytes([1]) + key(label + " owner") + bytes([2]) + a.b58decode(collection)
    data += text("#" + label) + text(f"https://example.invalid/{label}.json") + bytes([0])
    if plugins:
        data += core_plugins(len(data), plugins)
    return {"owner": CORE_PROGRAM, "data": data}


ROYALTIES = (0, bytes([2]), (500).to_bytes(2, "little") + u32(1) + key("royalty wallet") + bytes([100, 0]))
ORACLE, APP_DATA = 1, 2  # external plugin adapter types
UPDATE, TRANSFER = 3, 1  # lifecycle events


def with_adapters(account: dict, adapters: list) -> dict:
    """The account with external plugin adapters behind its own fields, and no plugins.

    Each adapter is `(type, checks, config, data)`: its lifecycle checks as
    `(event, flags)` pairs or None, the bytes of the adapter itself, and the
    bytes of its data section or None.
    """
    base = account["data"]
    at = len(base) + 9
    bodies = records = b""
    for kind, checks, config, data in adapters:
        record = bytes([kind, 2])  # managed by the update authority
        if checks is None:
            record += bytes([0])
        else:
            record += bytes([1]) + u32(len(checks)) + b"".join(bytes([e]) + u32(f) for e, f in checks)
        record += u64(at)
        if data is None:
            record += bytes([0, 0])
        else:
            record += bytes([1]) + u64(at + len(config)) + bytes([1]) + u64(len(data))
        bodies += config + (data or b"")
        at += len(config) + len(data or b"")
        records += record
    registry = bytes([4]) + u32(0) + u32(len(adapters)) + records
    return dict(account, data=base + bytes([3]) + u64(at) + bodies + registry)


class FakeRpc:
    """Answers from a dictionary of accounts, and remembers what it was asked."""

    def __init__(self, chain: dict, genesis: str = a.GENESIS["devnet"]):
        self.chain = chain
        self.genesis = genesis
        self.calls = 0
        self.first_slot = self.last_slot = 1000
        self.asked = []
        self.filters = None

    def call(self, method: str, params: list):
        assert method == "getGenesisHash"
        return self.genesis

    def accounts(self, keys: list) -> list:
        assert len(keys) <= 100
        self.asked.append(list(keys))
        return [self.chain.get(k) for k in keys]

    def program_accounts(self, program: str, filters: list, data_slice: tuple = None) -> list:
        self.filters = filters
        out = []
        for addr, account in self.chain.items():
            if not account or account["owner"] != program:
                continue
            data = account["data"]
            if all(
                data[f["memcmp"]["offset"] :].startswith(a.b58decode(f["memcmp"]["bytes"]))
                for f in filters
            ):
                if data_slice is not None:
                    data = data[data_slice[0] : data_slice[0] + data_slice[1]]
                out.append((addr, {"owner": program, "data": data}))
        return out


class Registry:
    """A registry directory on disk, written the way config/<cluster>/ is."""

    def __init__(self, mints: list, declared: int = None, cluster: str = "devnet", extra: str = "",
                 second: list = None):
        self.dir = tempfile.TemporaryDirectory()
        root = Path(self.dir.name)
        (root / "seeds").mkdir()
        (root / "seeds" / "syn.mints.json").write_text(json.dumps(mints))
        count = len(mints) if declared is None else declared
        if second is not None:
            # A sibling collection under the same update authority.
            (root / "seeds" / "two.mints.json").write_text(json.dumps(second))
            extra += (
                '\n[[collections]]\nslug = "syn-two"\nname = "Second"\nstandard = "token_metadata"\n'
                f'enabled = true\nupdate_authority = "{AUTHORITY}"\n'
                'mints = { file = "seeds/two.mints.json" }\n'
            )
        (root / "collections.toml").write_text(
            f'version = 1\ncluster = "{cluster}"\n\n'
            "[[collections]]\n"
            'slug = "syn"\nname = "Synthetic"\nstandard = "token_metadata"\nenabled = true\n'
            f'update_authority = "{AUTHORITY}"\n'
            f'mints = {{ file = "seeds/syn.mints.json", count = {count} }}  # the closed list\n'
            'facet_exclude = ["Name"]\n\n'
            "[[collections]]\n"
            'slug = "syn-core"\nname = "Synthetic Core"\nstandard = "core"\nenabled = true\n'
            f'address = "{COLLECTION}"\nprogram = "{CORE_PROGRAM}"\n\n'
            "[[collections]]\n"
            'slug = "off"\nname = "Disabled"\nenabled = false\n' + extra
        )
        (root / "programs.toml").write_text(
            "version = 1\n\n[programs]\n"
            f'token_metadata = "{PROGRAMS["token_metadata"]}"\nspl_token = "{PROGRAMS["spl_token"]}"\n'
        )
        self.path = root / "collections.toml"
        self.programs = root / "programs.toml"

    def load(self, cluster: str = "devnet") -> dict:
        return a.load_registry(self.path, cluster)

    def close(self) -> None:
        self.dir.cleanup()


def chain_for(mints: list) -> dict:
    """Every mint live, mutable and under the expected authority."""
    chain = {}
    program = a.b58decode(PROGRAMS["token_metadata"])
    for mint in mints:
        chain[mint] = mint_account()
        chain[a.b58encode(a.metadata_address(a.b58decode(mint), program))] = metadata_account(mint)
    return chain


def metadata_of(mint: str) -> str:
    return a.b58encode(a.metadata_address(a.b58decode(mint), a.b58decode(PROGRAMS["token_metadata"])))


def delegate_record(mint: str, delegate: str, authority: str = AUTHORITY) -> dict:
    data = bytes([12, 255]) + a.b58decode(mint) + a.b58decode(delegate) + a.b58decode(authority)
    return {"owner": PROGRAMS["token_metadata"], "data": data}


def record_address(mint: str, role: str, delegate: str, authority: str = AUTHORITY) -> str:
    """Where the program keeps a delegate record: the role is one of the seeds."""
    program = a.b58decode(PROGRAMS["token_metadata"])
    seeds = [b"metadata", program, a.b58decode(mint), role.encode(),
             a.b58decode(authority), a.b58decode(delegate)]
    return a.b58encode(a.find_program_address(seeds, program)[0])


class Toml(unittest.TestCase):
    def test_it_reads_what_the_registry_is_written_in(self):
        doc = a.read_toml(
            "# a comment\n"
            "version = 1\n"
            'cluster = "devnet"  # trailing\n'
            "\n"
            "[[collections]]\n"
            'slug = "one"\n'
            "enabled = true\n"
            'template = "https://example.invalid/{mint}.json#frag"\n'
            'mints = { file = "seeds/one.json", count = 10000 }\n'
            'facet_exclude = ["Name", "Number"]\n'
            "[[collections]]\n"
            'slug = "two"\n'
            "enabled = false\n"
            "empty = []\n"
            "[programs]\n"
            'spl_token = "x"\n',
            "test",
        )
        self.assertEqual(doc["version"], 1)
        self.assertEqual(doc["cluster"], "devnet")
        self.assertEqual([c["slug"] for c in doc["collections"]], ["one", "two"])
        one = doc["collections"][0]
        # `#` and braces inside a string are the string's, not syntax.
        self.assertEqual(one["template"], "https://example.invalid/{mint}.json#frag")
        self.assertEqual(one["mints"], {"file": "seeds/one.json", "count": 10000})
        self.assertEqual(one["facet_exclude"], ["Name", "Number"])
        self.assertIs(one["enabled"], True)
        self.assertEqual(doc["collections"][1]["empty"], [])
        self.assertEqual(doc["programs"], {"spl_token": "x"})

    def test_what_it_does_not_read_is_an_error_and_never_a_skipped_line(self):
        for line in (
            'a = "an \\"escape\\""',
            "a = 'literal'",
            'a = """multi',
            "a = [",
            "a = 1.5",
            "a = 01",
            "a = -1",
            "a = 2026-11-28",
            'a.b = "dotted"',
            '"quoted" = 1',
            "[a.b]",
            "[[a]] trailing",
            'a = "x" trailing',
            "a = { b = 1",
            "a = [1 2]",
            "just a word",
            "a =",
        ):
            with self.subTest(line=line), self.assertRaises(a.ConfigError) as raised:
                a.read_toml("ok = 1\n" + line + "\n", "test")
            self.assertIn("test:2:", str(raised.exception))

    def test_a_key_or_a_table_set_twice_is_refused(self):
        for doc in ("a = 1\na = 2\n", "[t]\n[t]\n", "t = 1\n[[t]]\n", "a = { b = 1, b = 2 }\n"):
            with self.subTest(doc=doc), self.assertRaises(a.ConfigError):
                a.read_toml(doc, "test")

    def test_the_committed_files_read_the_way_a_real_toml_parser_reads_them(self):
        try:
            import tomllib
        except ImportError:  # Python < 3.11: the reader is all there is
            self.skipTest("no tomllib on this Python")
        files = sorted(a.CONFIG.glob("*/collections.toml")) + [a.CONFIG / "programs.toml"]
        self.assertGreaterEqual(len(files), 3)
        for path in files:
            with self.subTest(path=path.name):
                source = path.read_text(encoding="utf-8")
                self.assertEqual(a.read_toml(source, path.name), tomllib.loads(source))


class Keys(unittest.TestCase):
    def test_base58_round_trips_including_leading_zeros(self):
        for raw in (key("a"), bytes(32), bytes(3) + key("b")[:29], bytes([255]) * 32):
            self.assertEqual(a.b58decode(a.b58encode(raw)), raw)
        self.assertEqual(a.b58encode(bytes(32)), "1" * 32)

    def test_only_a_canonical_32_byte_address_is_a_pubkey(self):
        self.assertEqual(a.pubkey(address("a"), "x"), key("a"))
        for bad in ("", "0OIl", a.b58encode(key("a")[:31]), a.b58encode(key("a") + b"\1"), None, 7,
                    "1" + address("a")):
            with self.subTest(bad=bad), self.assertRaises(a.ConfigError):
                a.pubkey(bad, "x")

    def test_program_derived_addresses_match_the_solana_cli(self):
        # `solana find-program-derived-address <program> string:metadata
        # pubkey:<program> pubkey:<seed>` for program = sha256("synthetic
        # program N") and seed = sha256("synthetic seed N"). Three bumps, so
        # the loop past an on-curve candidate is exercised, not just entered.
        for n, expected, bump in (
            (2, "HfeJLSerfszyQHJAM3gqAZNCyZW6NKjMgkEoeQMGRyMd", 255),
            (1, "8RQHcnHXEnAywQS798WT8avhd1M3wfVSiQPKABZ41SQt", 254),
            (3, "6pFfEY4TfemQyXeEFQxL9DeGmj92w1mVgddrbkpkvHPr", 252),
        ):
            program = hashlib.sha256(b"synthetic program %d" % n).digest()
            seed = hashlib.sha256(b"synthetic seed %d" % n).digest()
            found, found_bump = a.find_program_address([b"metadata", program, seed], program)
            self.assertEqual((a.b58encode(found), found_bump), (expected, bump))
            self.assertEqual(a.metadata_address(seed, program), found)
            self.assertFalse(a.on_curve(found))

    def test_the_curve_check_knows_points_from_non_points(self):
        self.assertTrue(a.on_curve(bytes.fromhex("58" + "66" * 31)))  # the base point
        self.assertTrue(a.on_curve(bytes([1]) + bytes(31)))  # the identity, x = 0
        # The candidate a bump of 254 skipped was on the curve.
        program = hashlib.sha256(b"synthetic program 1").digest()
        seed = hashlib.sha256(b"synthetic seed 1").digest()
        skipped = hashlib.sha256(
            b"metadata" + program + seed + bytes([255]) + program + b"ProgramDerivedAddress"
        ).digest()
        self.assertTrue(a.on_curve(skipped))


class Layouts(unittest.TestCase):
    def test_a_padded_2021_metadata_account_decodes(self):
        mint = address("mint")
        decoded = a.decode_metadata(metadata_account(mint)["data"])
        self.assertEqual(decoded["update_authority"], AUTHORITY)
        self.assertEqual(decoded["mint"], mint)
        self.assertEqual((decoded["name"], decoded["symbol"]), ("#1", "SYN"))
        self.assertEqual(decoded["uri"], "https://example.invalid/1.json")
        self.assertEqual(decoded["seller_fee_basis_points"], 500)
        self.assertEqual(
            decoded["creators"],
            [
                {"address": address("creator one"), "verified": True, "share": 0},
                {"address": address("creator two"), "verified": False, "share": 100},
            ],
        )
        self.assertIs(decoded["is_mutable"], True)
        self.assertIsNone(decoded["token_standard"])
        self.assertIsNone(decoded["collection"])

    def test_the_later_fields_are_read_when_they_are_there(self):
        tail = bytes([1, 254, 1, 4, 1, 1]) + key("certified collection") + bytes([0])
        decoded = a.decode_metadata(metadata_account(address("mint"), tail=tail)["data"])
        self.assertEqual(decoded["token_standard"], "ProgrammableNonFungible")
        self.assertEqual(decoded["collection"], {"verified": True, "key": address("certified collection")})

    def test_a_garbage_tail_costs_the_later_fields_and_nothing_else(self):
        decoded = a.decode_metadata(metadata_account(address("mint"), mutable=0, tail=bytes([1, 254, 1, 0, 7]))["data"])
        self.assertIs(decoded["is_mutable"], False)
        self.assertEqual(decoded["update_authority"], AUTHORITY)
        # The token standard parsed, but the collection flag after it is not a
        # flag — and the program reads those fields together or not at all.
        self.assertIsNone(decoded["token_standard"])
        self.assertIsNone(decoded["collection"])

    def test_an_unknown_use_method_costs_the_later_fields_too(self):
        tail = bytes([1, 254, 1, 0, 0, 1, 9]) + bytes(16)
        decoded = a.decode_metadata(metadata_account(address("mint"), tail=tail)["data"])
        self.assertIsNone(decoded["token_standard"])
        good = bytes([1, 254, 1, 0, 0, 1, 2]) + bytes(16)
        decoded = a.decode_metadata(metadata_account(address("mint"), tail=good)["data"])
        self.assertEqual(decoded["token_standard"], "NonFungible")

    def test_is_mutable_and_the_edition_nonce_must_decode(self):
        # The program fails on these as well, so nobody could update the account.
        with self.assertRaises(a.DecodeError):
            a.decode_metadata(metadata_account(address("mint"), mutable=2)["data"])
        with self.assertRaises(a.DecodeError):
            a.decode_metadata(metadata_account(address("mint"), tail=bytes([5]))["data"])

    def test_what_is_not_a_metadata_account_is_refused(self):
        whole = metadata_account(address("mint"))["data"]
        for data in (bytes([6]) + whole[1:], whole[:300], b"", bytes([4])):
            with self.subTest(length=len(data)), self.assertRaises(a.DecodeError):
                a.decode_metadata(data)

    def test_a_mint_account_gives_up_its_supply(self):
        self.assertEqual(
            a.decode_mint(mint_account(supply=1)["data"]),
            {"supply": 1, "decimals": 0, "initialized": True},
        )
        self.assertEqual(a.decode_mint(mint_account(supply=0)["data"])["supply"], 0)
        with self.assertRaises(a.DecodeError):
            a.decode_mint(bytes(81))

    def test_a_core_collection_decodes_with_its_plugins(self):
        delegate, extra = address("delegate"), address("additional delegate")
        account = core_collection(plugins=[
            ROYALTIES,
            (4, bytes([3]) + a.b58decode(delegate), u32(1) + a.b58decode(extra)),
            (6, bytes([2]), u32(0)),  # Attributes: named, bytes kept in hex
            (12, bytes([0]), b""),  # ImmutableMetadata: no body at all
        ])
        decoded = a.decode_core_collection(account["data"])
        self.assertEqual(decoded["update_authority"], AUTHORITY)
        self.assertEqual((decoded["name"], decoded["num_minted"], decoded["current_size"]), ("Synthetic", 3, 2))
        self.assertEqual(decoded["plugins"], [
            {"type": "Royalties", "authority": "UpdateAuthority", "basis_points": 500,
             "creators": [{"address": address("royalty wallet"), "percentage": 100}], "rule_set": "None"},
            {"type": "UpdateDelegate", "authority": delegate, "additional_delegates": [extra]},
            {"type": "Attributes", "authority": "UpdateAuthority", "data": "00000000"},
            {"type": "ImmutableMetadata", "authority": "None"},
        ])
        self.assertEqual(decoded["external_plugins"], [])

    def test_a_core_account_without_plugins_ends_where_its_fields_end(self):
        self.assertEqual(a.decode_core_collection(core_collection()["data"])["plugins"], [])
        asset = a.decode_core_asset(core_asset("7")["data"])
        self.assertEqual((asset["update_authority_type"], asset["update_authority"]), ("Collection", COLLECTION))
        self.assertEqual((asset["name"], asset["plugins"]), ("#7", []))

    def test_an_external_plugin_is_named_and_bounds_the_plugin_before_it(self):
        base = core_asset("7")["data"]
        freeze_at = len(base) + 9
        external_at = freeze_at + 2
        registry_at = external_at + 4
        data = base + bytes([3]) + u64(registry_at) + bytes([1, 1]) + b"\xaa\xbb\xcc\xdd"
        data += bytes([4]) + u32(1) + bytes([1, 1]) + u64(freeze_at)
        # one external record: Oracle, authority UpdateAuthority, no lifecycle
        # checks, its offset, no data offset, no data length
        data += u32(1) + bytes([1, 2, 0]) + u64(external_at) + bytes([0, 0])
        asset = a.decode_core_asset(data)
        self.assertEqual(asset["plugins"], [{"type": "FreezeDelegate", "authority": "Owner", "data": "01"}])
        self.assertEqual(asset["external_plugins"],
                         [{"type": "Oracle", "authority": "UpdateAuthority", "config": "aabbccdd"}])

    def test_an_adapter_keeps_what_it_is_consulted_on_and_its_own_configuration(self):
        account = with_adapters(core_collection(), [
            (ORACLE, [(TRANSFER, 4), (UPDATE, 4), (9, 1)], b"oracle-account-A", None),
            (APP_DATA, None, b"app-data-header", b"whatever the application wrote"),
        ])
        decoded = a.decode_core_collection(account["data"])
        self.assertEqual(decoded["plugins"], [])
        self.assertEqual(decoded["external_plugins"], [
            {"type": "Oracle", "authority": "UpdateAuthority",
             "lifecycle_checks": {"Transfer": 4, "Update": 4, "event 9": 1},
             "config": b"oracle-account-A".hex()},
            # The data section is the application's, and is not the adapter.
            {"type": "AppData", "authority": "UpdateAuthority", "config": b"app-data-header".hex()},
        ])

    def test_an_empty_data_section_and_the_plugin_behind_it_share_an_offset(self):
        # AppData with nothing in it yet: its data offset is the very byte the
        # next plugin starts on. Both are in the registry, and neither is an end.
        base = core_collection()["data"]
        at = len(base) + 9
        data = base + bytes([3]) + u64(at + 4) + b"hdr" + bytes([12])
        data += bytes([4]) + u32(1) + bytes([12, 0]) + u64(at + 3)
        data += u32(1) + bytes([APP_DATA, 2, 0]) + u64(at) + bytes([1]) + u64(at + 3) + bytes([1]) + u64(0)
        decoded = a.decode_core_collection(data)
        self.assertEqual(decoded["plugins"], [{"type": "ImmutableMetadata", "authority": "None"}])
        self.assertEqual(decoded["external_plugins"],
                         [{"type": "AppData", "authority": "UpdateAuthority", "config": b"hdr".hex()}])

    def facts_of(self, adapters: list) -> dict:
        collection = a.decode_core_collection(with_adapters(core_collection(), adapters)["data"])
        return {"collections": {"syn-core": dict(collection, standard="core", exceptions=[])}}

    def test_a_change_in_an_adapter_alone_is_a_change(self):
        recorded = self.facts_of([(ORACLE, [(TRANSFER, 4)], b"oracle-account-A", None)])
        same = self.facts_of([(ORACLE, [(TRANSFER, 4)], b"oracle-account-A", None)])
        self.assertEqual(a.differences(recorded, same), [])
        for label, adapters, expected in (
            ("it starts weighing in on updates",
             [(ORACLE, [(TRANSFER, 4), (UPDATE, 4)], b"oracle-account-A", None)], '"Update": 4'),
            ("it reads another account",
             [(ORACLE, [(TRANSFER, 4)], b"oracle-account-B", None)], b"oracle-account-B".hex()),
        ):
            with self.subTest(change=label):
                changed = a.differences(recorded, self.facts_of(adapters))
                self.assertEqual(len(changed), 1)
                self.assertIn("syn-core: external plugin 0 Oracle", changed[0])
                self.assertIn(expected, changed[0])
        # What an application writes into its data section is not a change.
        app = [(APP_DATA, None, b"header", b"one")]
        rewritten = self.facts_of([(APP_DATA, None, b"header", b"two!")])
        self.assertEqual(a.differences(self.facts_of(app), rewritten), [])
        # Two adapters of one type are two facts, not one overwriting the other.
        two = self.facts_of([(ORACLE, None, b"A", None), (ORACLE, None, b"B", None)])
        self.assertEqual(len([k for k in a.facts(two) if "external plugin" in k]), 2)

    def test_a_core_account_that_lies_about_its_plugins_is_refused(self):
        base = core_collection()["data"]
        at = len(base) + 9
        cases = {
            "not a header": base + bytes([9]) + u64(at),
            "header points nowhere": base + bytes([3]) + u64(10_000),
            "header points at a non-registry": base + bytes([3]) + u64(0),
            # The registry says ImmutableMetadata where an AddBlocker lies.
            # Neither has a body, so nothing but the type check can tell.
            "type mismatch": base + bytes([3]) + u64(at + 1) + bytes([11])
            + bytes([4]) + u32(1) + bytes([12, 0]) + u64(at) + u32(0),
            "plugin behind the registry": base + bytes([3]) + u64(at)
            + bytes([4]) + u32(1) + bytes([12, 0]) + u64(at + 30) + u32(0),
            "wrong key": bytes([1]) + base[1:],
        }
        # The honest version of the mismatch case does decode.
        honest = base + bytes([3]) + u64(at + 1) + bytes([12]) + bytes([4]) + u32(1) + bytes([12, 0]) + u64(at) + u32(0)
        self.assertEqual(
            a.decode_core_collection(honest)["plugins"],
            [{"type": "ImmutableMetadata", "authority": "None"}],
        )
        for name, data in cases.items():
            with self.subTest(case=name), self.assertRaises(a.DecodeError):
                a.decode_core_collection(data)


class Verdicts(unittest.TestCase):
    def verdict(self, mint_acc, metadata_acc):
        return a.classify(address("mint"), AUTHORITY, PROGRAMS, mint_acc, metadata_acc)

    def test_a_live_mint_under_the_expected_authority_is_clean(self):
        verdict = self.verdict(mint_account(), metadata_account(address("mint")))
        self.assertEqual((verdict["state"], verdict["problems"]), ("live", []))

    def test_a_live_mint_somebody_else_controls_is_an_exception(self):
        verdict = self.verdict(mint_account(), metadata_account(address("mint"), authority=STRANGER))
        self.assertEqual(verdict["problems"], ["update authority is not the registry's"])

    def test_a_live_immutable_mint_is_an_exception_and_both_can_be_true(self):
        verdict = self.verdict(mint_account(), metadata_account(address("mint"), mutable=0))
        self.assertEqual(verdict["problems"], ["immutable"])
        verdict = self.verdict(mint_account(), metadata_account(address("mint"), authority=STRANGER, mutable=0))
        self.assertEqual(verdict["problems"], ["update authority is not the registry's", "immutable"])

    def test_a_burned_mint_is_never_an_exception_whatever_it_left_behind(self):
        for label, leftover in (
            ("closed", None),
            ("one-byte shell", {"owner": PROGRAMS["token_metadata"], "data": b"\0"}),
            ("left open, another authority, immutable",
             metadata_account(address("mint"), authority=STRANGER, mutable=0)),
            ("left open, garbage", {"owner": PROGRAMS["token_metadata"], "data": bytes(40)}),
            ("left open, another program's", metadata_account(address("mint"), owner=STRANGER)),
        ):
            with self.subTest(case=label):
                verdict = self.verdict(mint_account(supply=0), leftover)
                self.assertEqual((verdict["state"], verdict["problems"]), ("burned", []))
                self.assertEqual(verdict["metadata_account"], label.startswith("left open"))

    def test_a_live_mint_without_usable_metadata_is_an_exception(self):
        cases = {
            "live, but it has no metadata account": None,
            "metadata account: it names another mint": metadata_account(address("another mint")),
            "metadata account: account key 0 is not a MetadataV1": {
                "owner": PROGRAMS["token_metadata"], "data": bytes(40)},
            f"metadata account owned by {STRANGER}": metadata_account(address("mint"), owner=STRANGER),
        }
        for problem, metadata_acc in cases.items():
            with self.subTest(problem=problem):
                verdict = self.verdict(mint_account(), metadata_acc)
                self.assertEqual((verdict["state"], verdict["problems"]), ("live", [problem]))

    def test_what_is_not_an_nft_mint_is_unknown_and_an_exception(self):
        cases = {
            "no mint account": None,
            f"mint account owned by {STRANGER}": mint_account(owner=STRANGER),
            "mint account: too short for a token mint": {"owner": PROGRAMS["spl_token"], "data": bytes(40)},
            "not an NFT mint (supply 2, decimals 0)": mint_account(supply=2),
            "not an NFT mint (supply 1, decimals 9)": mint_account(decimals=9),
        }
        for problem, mint_acc in cases.items():
            with self.subTest(problem=problem):
                verdict = self.verdict(mint_acc, metadata_account(address("mint")))
                self.assertEqual((verdict["state"], verdict["problems"]), ("unknown", [problem]))


class Collections(unittest.TestCase):
    def setUp(self):
        self.mints = [address(f"mint {n}") for n in range(120)]
        self.registry = Registry(self.mints)
        self.addCleanup(self.registry.close)
        self.loaded = self.registry.load()
        self.syn = self.loaded["collections"][0]
        self.core = self.loaded["collections"][1]
        self.listed = a.load_mints(self.loaded, self.syn)

    def test_every_mint_is_read_with_its_metadata_account_in_the_same_call(self):
        rpc = FakeRpc(chain_for(self.mints))
        with contextlib.redirect_stderr(io.StringIO()):
            report = a.check_token_metadata(rpc, self.syn, self.listed, PROGRAMS)
        self.assertEqual([len(keys) for keys in rpc.asked], [100, 100, 40])
        for keys in rpc.asked:
            half = len(keys) // 2
            self.assertEqual(keys[half:], [metadata_of(mint) for mint in keys[:half]])
        self.assertEqual((report["live"], report["burned"], report["unknown"]), (120, 0, 0))
        self.assertEqual(report["live_update_authorities"], {AUTHORITY: 120})
        self.assertEqual((report["live_mutable"], report["live_immutable"]), (120, 0))
        self.assertEqual(report["exceptions"], [])
        self.assertEqual(report["mints"]["count"], 120)
        self.assertEqual(report["metadata_under_expected_authority"], 120)
        self.assertEqual(report["context"]["uri_hosts"], {"example.invalid": 120})
        self.assertEqual(report["context"]["token_standards"], {"(not set)": 120})

    def test_exceptions_are_listed_and_burned_mints_are_only_counted(self):
        chain = chain_for(self.mints)
        chain[self.mints[0]] = mint_account(supply=0)  # burned, metadata left open
        chain[self.mints[1]] = mint_account(supply=0)  # burned, metadata closed
        chain[metadata_of(self.mints[1])] = None
        chain[metadata_of(self.mints[2])] = metadata_account(self.mints[2], authority=STRANGER)
        chain[metadata_of(self.mints[3])] = metadata_account(self.mints[3], mutable=0)
        chain[self.mints[4]] = None
        with contextlib.redirect_stderr(io.StringIO()):
            report = a.check_token_metadata(FakeRpc(chain), self.syn, self.listed, PROGRAMS)
        self.assertEqual((report["live"], report["burned"], report["unknown"]), (117, 2, 1))
        # 120 listed, less: one closed, one under a stranger, one never read
        # because its mint account is gone. The burned one left open counts.
        self.assertEqual(report["metadata_under_expected_authority"], 117)
        self.assertEqual((report["burned_metadata_left_open"], report["burned_metadata_closed"]), (1, 1))
        self.assertEqual(report["live_update_authorities"], {AUTHORITY: 116, STRANGER: 1})
        self.assertEqual((report["live_mutable"], report["live_immutable"]), (116, 1))
        by_mint = {e["mint"]: e for e in report["exceptions"]}
        self.assertEqual(set(by_mint), {self.mints[2], self.mints[3], self.mints[4]})
        self.assertEqual(by_mint[self.mints[2]]["update_authority"], STRANGER)
        self.assertEqual(by_mint[self.mints[3]]["problems"], ["immutable"])
        self.assertEqual(by_mint[self.mints[4]]["problems"], ["no mint account"])
        self.assertEqual([e["mint"] for e in report["exceptions"]], sorted(by_mint))

    def test_a_mint_list_that_is_not_what_the_registry_says_is_refused(self):
        for label, mints, declared in (
            ("count", self.mints, 119),
            ("duplicate", self.mints + self.mints[:1], None),
            ("not an address", self.mints + ["nope"], None),
        ):
            with self.subTest(case=label):
                registry = Registry(mints, declared)
                self.addCleanup(registry.close)
                loaded = registry.load()
                with self.assertRaises(a.ConfigError):
                    a.load_mints(loaded, loaded["collections"][0])

    def test_a_registry_is_read_only_for_the_cluster_it_names(self):
        with self.assertRaises(a.ConfigError) as raised:
            self.registry.load("mainnet-beta")
        self.assertIn("devnet", str(raised.exception))

    def test_the_registry_is_hashed_from_the_bytes_that_were_parsed(self):
        reads = []
        read_bytes = Path.read_bytes

        def counting(path):
            reads.append(path.name)
            return read_bytes(path)

        with mock.patch.object(Path, "read_bytes", counting), \
                mock.patch.object(Path, "read_text", side_effect=AssertionError("a second read")):
            loaded = self.registry.load()
        self.assertEqual(reads, ["collections.toml"])
        self.assertEqual(loaded["sha256"], hashlib.sha256(self.registry.path.read_bytes()).hexdigest())

        self.registry.path.write_bytes(b'cluster = "devnet"\nname = "\xff"\n')
        with self.assertRaises(a.ConfigError) as raised:
            self.registry.load()
        self.assertIn("not UTF-8", str(raised.exception))

    def test_a_listed_mint_is_listed_whether_or_not_its_collection_can_be_checked(self):
        # A sibling with a mint list and no update_authority cannot be checked
        # itself. Its mints are still in the registry, and are not strays.
        sibling = [address(f"sibling {n}") for n in range(10)]
        registry = Registry(self.mints, extra=(
            '\n[[collections]]\nslug = "no-authority"\nname = "x"\nstandard = "token_metadata"\n'
            'enabled = true\nmints = { file = "seeds/sibling.json" }\n'
        ))
        self.addCleanup(registry.close)
        (registry.path.parent / "seeds" / "sibling.json").write_text(json.dumps(sibling))
        chain = dict(chain_for(self.mints + sibling), **self.core_chain())
        for only in (None, "syn"):
            with self.subTest(only=only):
                entry = self.reach(chain, registry, only)["update_authorities"][AUTHORITY]
                self.assertEqual((entry["metadata_accounts"], entry["in_the_mint_lists"]), (130, 130))
                self.assertEqual(entry["unlisted"], [])

    def reach(self, chain: dict, registry: Registry = None, only: str = None) -> dict:
        loaded = (registry or self.registry).load()
        with contextlib.redirect_stderr(io.StringIO()):
            report = a.run_check(FakeRpc(chain), "devnet", loaded, PROGRAMS, only)
        return report

    def test_the_key_is_asked_what_it_controls_and_must_name_the_same_accounts(self):
        chain = dict(chain_for(self.mints), **self.core_chain())
        chain[self.mints[0]] = mint_account(supply=0)  # burned, metadata left open: still the key's
        chain[metadata_of(self.mints[1])] = metadata_account(self.mints[1], authority=STRANGER)
        report = self.reach(chain)
        entry = report["update_authorities"][AUTHORITY]
        self.assertEqual(entry, {
            "collections": ["syn"], "metadata_accounts": 119, "in_the_mint_lists": 119,
            "unlisted": [], "delegate_records": [], "exceptions": [],
        })
        # A report is read top-down: what was found, then what is wrong with it.
        self.assertEqual(list(entry)[-1], "exceptions")
        self.assertEqual(list(report["collections"]["syn-core"])[-1], "exceptions")
        self.assertEqual(report["collections"]["syn"]["metadata_under_expected_authority"], 119)
        # The stranger's mint is an exception of the collection, not of the key.
        self.assertEqual(len(a.unclean(report)), 1)

    def test_what_the_key_controls_beyond_the_lists_is_recorded_but_is_no_exception(self):
        chain = dict(chain_for(self.mints), **self.core_chain())
        stray = address("a mint no list names")
        chain[metadata_of(stray)] = metadata_account(stray)
        report = self.reach(chain)
        entry = report["update_authorities"][AUTHORITY]
        self.assertEqual((entry["metadata_accounts"], entry["in_the_mint_lists"]), (121, 120))
        self.assertEqual(entry["unlisted"], [stray])
        self.assertEqual(a.unclean(report), [])
        self.assertIn(stray, a.render(report))
        # ...and it is a change against a report that did not have it.
        before = self.reach(dict(chain_for(self.mints), **self.core_chain()))
        self.assertEqual(a.differences(before, report),
                         [f"{AUTHORITY}: metadata account outside the mint lists, {stray}: new — present"])

    def test_a_delegate_record_is_a_second_key_that_can_sign(self):
        chain = dict(chain_for(self.mints), **self.core_chain())
        delegate = address("a delegate")
        record = record_address(self.mints[7], "data_item_delegate", delegate)
        chain[record] = delegate_record(self.mints[7], delegate)
        # Somebody else's record, for somebody else's authority: not ours to report.
        chain[address("foreign record")] = delegate_record(address("other mint"), delegate, STRANGER)
        report = self.reach(chain)
        entry = report["update_authorities"][AUTHORITY]
        self.assertEqual(entry["delegate_records"], [{
            "record": record, "mint": self.mints[7], "delegate": delegate,
            "role": "data_item_delegate", "active": True}])
        reasons = a.unclean(report)
        self.assertEqual(len(reasons), 1)
        self.assertIn(f"data_item_delegate record: {delegate} can sign for {self.mints[7]} too", reasons[0])

    def test_a_record_for_one_mint_counts_only_while_that_mint_answers_to_the_key(self):
        chain = dict(chain_for(self.mints), **self.core_chain())
        delegate = address("a delegate")
        gone = address("a mint that left for another authority")
        chain[metadata_of(gone)] = metadata_account(gone, authority=STRANGER)
        chain[record_address(gone, "authority_item_delegate", delegate)] = delegate_record(gone, delegate)
        closed = address("a mint whose metadata is gone")
        chain[record_address(closed, "data_item_delegate", delegate)] = delegate_record(closed, delegate)
        report = self.reach(chain)
        entry = report["update_authorities"][AUTHORITY]
        self.assertEqual(sorted((r["role"], r["active"]) for r in entry["delegate_records"]),
                         [("authority_item_delegate", False), ("data_item_delegate", False)])
        self.assertEqual(a.unclean(report), [])
        self.assertIn("2, 0 of them still in force", a.render(report))
        # The day the mint answers to the key again, the record counts again.
        chain[metadata_of(gone)] = metadata_account(gone)
        again = self.reach(chain)["update_authorities"][AUTHORITY]
        self.assertEqual(sorted(r["active"] for r in again["delegate_records"]), [False, True])
        self.assertEqual(len(again["exceptions"]), 1)

    def test_a_record_for_one_mint_is_judged_from_one_read_of_both(self):
        delegate, stray = address("a delegate"), address("a mint outside the lists")
        record = record_address(stray, "data_item_delegate", delegate)
        before = dict(chain_for(self.mints), **self.core_chain())
        before[metadata_of(stray)] = metadata_account(stray)
        before[record] = delegate_record(stray, delegate)

        class Racing(FakeRpc):
            """The chain moves on between the query for the records and the read that judges them."""

            def __init__(self, chain, after):
                super().__init__(chain)
                self.after = after

            def program_accounts(self, program, filters, data_slice=None):
                found = super().program_accounts(program, filters, data_slice)
                if filters[0]["memcmp"]["bytes"] == a.b58encode(bytes([12])):
                    self.chain = self.after
                return found

        def judged(after: dict) -> list:
            with contextlib.redirect_stderr(io.StringIO()):
                report = a.run_check(Racing(before, after), "devnet", self.loaded, PROGRAMS, "syn")
            return [(r["record"], r["active"]) for r in report["update_authorities"][AUTHORITY]["delegate_records"]]

        self.assertEqual(judged(before), [(record, True)])
        # The mint was still the key's when the key was asked what it controls,
        # and has left by the time the record is read: the record lets nobody sign.
        left = dict(before, **{metadata_of(stray): metadata_account(stray, authority=STRANGER)})
        self.assertEqual(judged(left), [(record, False)])
        # The other way round: it was not the key's then, and is now.
        earlier = dict(before, **{metadata_of(stray): metadata_account(stray, authority=STRANGER)})
        with contextlib.redirect_stderr(io.StringIO()):
            report = a.run_check(Racing(earlier, before), "devnet", self.loaded, PROGRAMS, "syn")
        self.assertEqual([r["active"] for r in report["update_authorities"][AUTHORITY]["delegate_records"]], [True])
        # Revoked in between, it is no longer a record at all. Nor is what is
        # left when its closed address is sent lamports.
        revoked = dict(before)
        del revoked[record]
        self.assertEqual(judged(revoked), [])
        self.assertEqual(judged(dict(before, **{record: {"owner": a.SYSTEM_PROGRAM, "data": b""}})), [])
        # Still there with other bytes, it is not the record that was found:
        # that is neither a revocation nor a no.
        other = delegate_record(stray, address("somebody else entirely"))
        with contextlib.redirect_stderr(io.StringIO()):
            report = a.run_check(
                Racing(before, dict(before, **{record: other})), "devnet", self.loaded, PROGRAMS, "syn")
        entry = report["update_authorities"][AUTHORITY]
        self.assertEqual([(r["record"], r["active"]) for r in entry["delegate_records"]], [(record, None)])
        self.assertIn("the record changed between the two reads", a.unclean(report)[0])
        # The pair travels in one call, like an NFT's mint and metadata do.
        rpc = FakeRpc(before)
        with contextlib.redirect_stderr(io.StringIO()):
            a.run_check(rpc, "devnet", self.loaded, PROGRAMS, "syn")
        self.assertIn([record, metadata_of(stray)], rpc.asked)

    def test_a_record_whose_mint_cannot_be_read_is_not_passed_off_as_harmless(self):
        delegate = address("a delegate")
        chain = dict(chain_for(self.mints), **self.core_chain())
        cases = {
            # Whole as far as the mint, so the reverse query still finds it, and cut off after.
            "truncated": ({"owner": PROGRAMS["token_metadata"], "data": metadata_account(address("m"))["data"][:70]},
                          "does not decode"),
            "another mint's": (metadata_account(address("some other mint")), "names another mint"),
            "another program's": (metadata_account(address("m"), owner=STRANGER), f"owned by {STRANGER}"),
            # Short, and not one of the three shapes a closed account has.
            "one byte that is not the burn's": (
                {"owner": PROGRAMS["token_metadata"], "data": b"\x07"}, "does not decode"),
            "empty, under the program": ({"owner": PROGRAMS["token_metadata"], "data": b""}, "does not decode"),
            "empty, under a stranger": ({"owner": STRANGER, "data": b""}, f"owned by {STRANGER}"),
            "the burn's byte, under a stranger": ({"owner": STRANGER, "data": b"\0"}, f"owned by {STRANGER}"),
        }
        for label, (metadata, said) in cases.items():
            with self.subTest(metadata=label):
                mint = address("m")
                record = record_address(mint, "data_item_delegate", delegate)
                report = self.reach(dict(chain, **{
                    metadata_of(mint): metadata, record: delegate_record(mint, delegate)}))
                entry = report["update_authorities"][AUTHORITY]
                self.assertEqual([r["active"] for r in entry["delegate_records"]], [None])
                reasons = a.unclean(report)
                self.assertEqual(len(reasons), 1)
                self.assertIn(f"whether {delegate} can sign for {mint} could not be established", reasons[0])
                self.assertIn(said, reasons[0])
                self.assertIn("NOT ESTABLISHED", a.render(report))
        # A confirmed no: no metadata account, the shell a burn leaves, or a
        # sound account under another key.
        for label, metadata in (
            ("gone", None),
            ("closed, then sent lamports", {"owner": a.SYSTEM_PROGRAM, "data": b""}),
            ("a burn's shell", {"owner": PROGRAMS["token_metadata"], "data": b"\0"}),
            ("another authority", metadata_account(address("m"), authority=STRANGER)),
        ):
            with self.subTest(metadata=label):
                mint = address("m")
                record = record_address(mint, "data_item_delegate", delegate)
                report = self.reach(dict(chain, **{
                    metadata_of(mint): metadata, record: delegate_record(mint, delegate)}))
                entry = report["update_authorities"][AUTHORITY]
                self.assertEqual([r["active"] for r in entry["delegate_records"]], [False])
                self.assertEqual(a.unclean(report), [])

    def test_a_record_for_a_collection_counts_wherever_the_collection_nft_has_gone(self):
        # The program looks a collection-level record up with the collection's
        # mint and the update authority of the ITEM being updated. So when the
        # collection NFT moves to another authority, its delegate can still
        # sign for the members that stayed.
        chain = dict(chain_for(self.mints), **self.core_chain())
        delegate, collection = address("a delegate"), address("the collection nft")
        chain[metadata_of(collection)] = metadata_account(collection, authority=STRANGER)
        for role in ("data_delegate", "collection_delegate", "programmable_config_delegate"):
            with self.subTest(role=role):
                record = record_address(collection, role, delegate)
                report = self.reach(dict(chain, **{record: delegate_record(collection, delegate)}))
                entry = report["update_authorities"][AUTHORITY]
                self.assertEqual(entry["delegate_records"], [{
                    "record": record, "mint": collection, "delegate": delegate, "role": role, "active": True}])
                self.assertEqual(len(a.unclean(report)), 1)
                self.assertIn(f"{role} record: {delegate} can sign, through collection {collection}",
                              a.unclean(report)[0])
        # A record whose role cannot be told from its address is never waved through.
        chain[address("somewhere else")] = delegate_record(address("no such mint"), delegate)
        entry = self.reach(chain)["update_authorities"][AUTHORITY]
        self.assertEqual([(r["role"], r["active"]) for r in entry["delegate_records"]], [("unknown", True)])

    def test_an_endpoint_that_ignores_its_filters_is_not_believed(self):
        chain = dict(chain_for(self.mints), **self.core_chain())

        class Unfiltered(FakeRpc):
            def program_accounts(self, program, filters, data_slice=None):
                return super().program_accounts(program, filters[:1], data_slice)

        # Without the second filter the Core query returns another collection's
        # asset, and the delegate query somebody else's record.
        with self.assertRaises(a.RpcError), contextlib.redirect_stderr(io.StringIO()):
            a.check_core(Unfiltered(chain), self.core)
        # `Address(collection)` spells the same address as `Collection(collection)`
        # and is not a member: the filter asks for the variant too.
        impostor = core_asset("8")
        impostor["data"] = impostor["data"][:33] + bytes([1]) + impostor["data"][34:]
        self.assertEqual(a.decode_core_asset(impostor["data"])["update_authority"], COLLECTION)

        class Loose(FakeRpc):
            def program_accounts(self, program, filters, data_slice=None):
                return super().program_accounts(program, filters, data_slice) + [(address("asset 8"), impostor)]

        with self.assertRaises(a.RpcError), contextlib.redirect_stderr(io.StringIO()):
            a.check_core(Loose(self.core_chain(size=3)), self.core)
        chain[address("foreign record")] = delegate_record(self.mints[0], address("d"), STRANGER)
        with self.assertRaises(a.RpcError), contextlib.redirect_stderr(io.StringIO()):
            a.run_check(Unfiltered(chain), "devnet", self.loaded, PROGRAMS, "syn")

        class Unsliced(FakeRpc):
            def program_accounts(self, program, filters, data_slice=None):
                return super().program_accounts(program, filters, None)

        with self.assertRaises(a.RpcError), contextlib.redirect_stderr(io.StringIO()):
            a.run_check(Unsliced(chain), "devnet", self.loaded, PROGRAMS, "syn")

    def test_the_two_directions_disagreeing_is_an_exception(self):
        chain = dict(chain_for(self.mints), **self.core_chain())

        class Racing(FakeRpc):
            """A metadata account closes between the per-mint read and the reverse query."""

            def program_accounts(self, program, filters, data_slice=None):
                self.chain = dict(self.chain)
                self.chain.pop(metadata_of(mints[3]), None)
                return super().program_accounts(program, filters, data_slice)

        mints = self.mints
        with contextlib.redirect_stderr(io.StringIO()):
            report = a.run_check(Racing(chain), "devnet", self.loaded, PROGRAMS, "syn")
        reasons = a.unclean(report)
        self.assertEqual(len(reasons), 1)
        self.assertIn("syn: read one by one, 120 metadata accounts answer to it", reasons[0])
        self.assertIn("the program returns 119", reasons[0])

    def test_one_collection_asked_about_does_not_make_its_siblings_strays(self):
        second = [address(f"second {n}") for n in range(30)]
        registry = Registry(self.mints, second=second)
        self.addCleanup(registry.close)
        chain = dict(chain_for(self.mints + second), **self.core_chain())
        whole = self.reach(chain, registry)
        entry = whole["update_authorities"][AUTHORITY]
        self.assertEqual((entry["collections"], entry["metadata_accounts"]), (["syn", "syn-two"], 150))
        one = self.reach(chain, registry, "syn-two")
        entry = one["update_authorities"][AUTHORITY]
        self.assertEqual((entry["collections"], entry["metadata_accounts"], entry["unlisted"]), (["syn-two"], 150, []))
        self.assertEqual(a.unclean(one), [])
        # A Core collection answers to no Token Metadata authority at all.
        self.assertEqual(self.reach(chain, registry, "syn-core")["update_authorities"], {})

    def core_chain(self, **collection) -> dict:
        chain = {COLLECTION: core_collection(plugins=[ROYALTIES], **collection)}
        chain[address("asset 1")] = core_asset("1")
        chain[address("asset 2")] = core_asset("2", plugins=[(1, bytes([1]), bytes([0]))])
        # Same program, another collection: must not be counted.
        chain[address("foreign asset")] = core_asset("9", collection=address("another collection"))
        return chain

    def test_a_core_collection_reports_its_root_authority_plugins_and_assets(self):
        rpc = FakeRpc(self.core_chain())
        with contextlib.redirect_stderr(io.StringIO()):
            report = a.check_core(rpc, self.core)
        self.assertEqual(report["update_authority"], AUTHORITY)
        self.assertEqual((report["num_minted"], report["current_size"]), (3, 2))
        self.assertEqual([p["type"] for p in report["plugins"]], ["Royalties"])
        self.assertEqual(report["assets"], {
            "found": 2, "plugins": {"FreezeDelegate": 1}, "external_plugins": {},
            "uri_hosts": {"example.invalid": 2},
        })
        self.assertEqual(report["exceptions"], [])
        # The assets are found by the two fields that make them members.
        self.assertEqual(rpc.filters, [
            {"memcmp": {"offset": 0, "bytes": a.b58encode(bytes([1]))}},
            {"memcmp": {"offset": 33, "bytes": a.b58encode(bytes([2]) + a.b58decode(COLLECTION))}},
        ])

    def test_what_stands_between_the_root_authority_and_an_update_is_an_exception(self):
        chain = self.core_chain(size=6)  # one more than will be found
        delegate = address("asset delegate")
        chain[address("asset 3")] = core_asset("3", plugins=[(12, bytes([0]), b"")])
        chain[address("asset 4")] = core_asset("4", plugins=[(4, bytes([3]) + a.b58decode(delegate), u32(0))])
        chain[address("asset 5")] = {"owner": CORE_PROGRAM, "data": core_asset("5")["data"][:70]}
        with contextlib.redirect_stderr(io.StringIO()):
            report = a.check_core(FakeRpc(chain), self.core)
        problems = {e["address"]: e["problems"] for e in report["exceptions"]}
        self.assertEqual(problems[COLLECTION], ["5 assets name the collection, but its current_size is 6"])
        self.assertIn("ImmutableMetadata", problems[address("asset 3")][0])
        self.assertIn(delegate, problems[address("asset 4")][0])
        self.assertIn("asset account", problems[address("asset 5")][0])
        self.assertEqual(report["exceptions"][0]["address"], COLLECTION)

    def test_a_collection_delegate_is_an_exception_only_when_it_lets_somebody_else_sign(self):
        app, extra = address("app key"), address("another delegate")
        cases = {
            "managed by the update authority, nobody added": ((4, bytes([2]), u32(0)), None),
            "an additional delegate": ((4, bytes([2]), u32(1) + a.b58decode(app)), [app]),
            "its own authority is an address": ((4, bytes([3]) + a.b58decode(app), u32(0)), [app]),
            "both": ((4, bytes([3]) + a.b58decode(app), u32(1) + a.b58decode(extra)), [app, extra]),
        }
        for label, (plugin, signers) in cases.items():
            with self.subTest(case=label):
                chain = self.core_chain()
                chain[COLLECTION] = core_collection(plugins=[ROYALTIES, plugin])
                with contextlib.redirect_stderr(io.StringIO()):
                    report = a.check_core(FakeRpc(chain), self.core)
                self.assertEqual([p["type"] for p in report["plugins"]], ["Royalties", "UpdateDelegate"])
                if signers is None:
                    self.assertEqual(report["exceptions"], [])
                else:
                    self.assertEqual(report["exceptions"], [{"address": COLLECTION, "problems": [
                        "UpdateDelegate plugin: " + ", ".join(signers) + " can sign for the collection too"]}])
        # On an asset the same rule holds, and its owner is somebody else too.
        chain = self.core_chain()
        chain[address("asset 3")] = core_asset("3", plugins=[(4, bytes([2]), u32(0))])
        chain[address("asset 4")] = core_asset("4", plugins=[(4, bytes([1]), u32(0))])
        chain[COLLECTION] = core_collection(plugins=[ROYALTIES], size=4)
        with contextlib.redirect_stderr(io.StringIO()):
            report = a.check_core(FakeRpc(chain), self.core)
        self.assertEqual(report["exceptions"], [{"address": address("asset 4"), "problems": [
            "UpdateDelegate plugin of its own: the owner can update it"]}])

    def test_a_root_authority_the_registry_states_is_checked_and_not_carried_along(self):
        for stated, problems in ((AUTHORITY, []), (STRANGER, ["root update authority is not the registry's"])):
            with self.subTest(stated=stated):
                with contextlib.redirect_stderr(io.StringIO()):
                    report = a.check_core(FakeRpc(self.core_chain()), dict(self.core, update_authority=stated))
                self.assertEqual(report["expected_update_authority"], stated)
                self.assertEqual([e["problems"] for e in report["exceptions"]], [problems] if problems else [])
                self.assertIn(f"registry expects       {stated}", a.render({
                    "cluster": "devnet", "commitment": "finalized", "generated_at": "now",
                    "slots": {"first": 1, "last": 1},
                    "inputs": {"registry": {"file": "x", "sha256": "0" * 64}},
                    "collections": {"syn-core": report}}))
        # Without one, the root is reported and nothing is expected of it.
        with contextlib.redirect_stderr(io.StringIO()):
            self.assertNotIn("expected_update_authority", a.check_core(FakeRpc(self.core_chain()), self.core))

    def test_an_adapter_that_is_consulted_on_updates_is_an_exception_and_is_kept_by_address(self):
        def run(asset_checks, collection_checks=None):
            chain = self.core_chain()
            chain[address("asset 1")] = with_adapters(core_asset("1"), [(ORACLE, asset_checks, b"oracle-A", None)])
            if collection_checks is not None:
                chain[COLLECTION] = with_adapters(
                    core_collection(), [(ORACLE, collection_checks, b"oracle-C", None)])
            with contextlib.redirect_stderr(io.StringIO()):
                return a.check_core(FakeRpc(chain), self.core)

        quiet = run([(TRANSFER, 4)])
        self.assertEqual(quiet["exceptions"], [])
        self.assertEqual(quiet["assets"]["external_plugins"], {address("asset 1"): [{
            "type": "Oracle", "authority": "UpdateAuthority",
            "lifecycle_checks": {"Transfer": 4}, "config": b"oracle-A".hex()}]})
        self.assertEqual(quiet["assets"]["plugins"], {"FreezeDelegate": 1, "Oracle": 1})

        asked = run([(TRANSFER, 4), (UPDATE, 4)])
        self.assertEqual(asked["exceptions"], [{"address": address("asset 1"), "problems": [
            "Oracle adapter is consulted on its updates (flags 4)"]}])
        # Nothing else about the collection moved, and it is still a change.
        as_report = lambda c: {"collections": {"syn-core": c}}
        changed = a.differences(as_report(quiet), as_report(asked))
        self.assertEqual(len(changed), 2)
        self.assertIn(f"syn-core: asset {address('asset 1')} external plugin 0 Oracle", changed[0])
        self.assertIn(f"syn-core: exception {address('asset 1')}: new", changed[1])

        whole = run([(TRANSFER, 4)], collection_checks=[(UPDATE, 2)])
        self.assertEqual(whole["exceptions"], [{"address": COLLECTION, "problems": [
            "Oracle adapter is consulted on every update in the collection (flags 2)"]}])

    def test_a_collection_account_that_is_not_the_registrys_is_an_exception(self):
        for label, account in (
            ("missing", None),
            ("another program's", dict(core_collection(), owner=STRANGER)),
            ("not a collection", {"owner": CORE_PROGRAM, "data": core_asset("1")["data"]}),
        ):
            with self.subTest(case=label):
                report = a.check_core(FakeRpc({COLLECTION: account}), self.core)
                self.assertEqual(len(report["exceptions"]), 1)
                self.assertNotIn("update_authority", report)

    def test_the_whole_run_covers_enabled_collections_and_refuses_another_chain(self):
        chain = dict(chain_for(self.mints), **self.core_chain())
        with contextlib.redirect_stderr(io.StringIO()):
            report = a.run_check(FakeRpc(chain), "devnet", self.loaded, PROGRAMS)
            only = a.run_check(FakeRpc(chain), "devnet", self.loaded, PROGRAMS, "syn-core")
        self.assertEqual(list(report["collections"]), ["syn", "syn-core"])  # "off" is disabled
        self.assertEqual(list(only["collections"]), ["syn-core"])
        self.assertEqual(a.unclean(report), [])
        self.assertEqual(report["slots"], {"first": 1000, "last": 1000})
        with self.assertRaises(a.RpcError):
            a.run_check(FakeRpc(chain, a.GENESIS["mainnet-beta"]), "devnet", self.loaded, PROGRAMS)
        for slug in ("off", "nope"):
            with self.subTest(slug=slug), self.assertRaises(a.ConfigError):
                a.run_check(FakeRpc(chain), "devnet", self.loaded, PROGRAMS, slug)

    def test_a_collection_the_check_cannot_make_is_never_a_clean_yes(self):
        registry = Registry(self.mints, extra=(
            '\n[[collections]]\nslug = "no-list"\nname = "x"\nstandard = "token_metadata"\nenabled = true\n'
            '\n[[collections]]\nslug = "no-program"\nname = "x"\nstandard = "core"\nenabled = true\n'
            f'address = "{COLLECTION}"\n'
        ))
        self.addCleanup(registry.close)
        chain = dict(chain_for(self.mints), **self.core_chain())
        with contextlib.redirect_stderr(io.StringIO()):
            report = a.run_check(FakeRpc(chain), "devnet", registry.load(), PROGRAMS)
        reasons = a.unclean(report)
        self.assertEqual(len(reasons), 2)
        self.assertTrue(all("not checked" in reason for reason in reasons))
        self.assertIn("NOT CHECKED", a.render(report))


class Recorded(unittest.TestCase):
    def setUp(self):
        self.mints = [address(f"mint {n}") for n in range(60)]
        registry = Registry(self.mints)
        self.addCleanup(registry.close)
        self.loaded = registry.load()
        self.chain = dict(chain_for(self.mints))
        self.chain[COLLECTION] = core_collection(plugins=[ROYALTIES])
        self.chain[address("asset 1")] = core_asset("1")
        self.chain[address("asset 2")] = core_asset("2")
        self.recorded = self.run_on(self.chain)

    def run_on(self, chain: dict) -> dict:
        with contextlib.redirect_stderr(io.StringIO()):
            return a.run_check(FakeRpc(chain), "devnet", self.loaded, PROGRAMS)

    def test_burns_and_new_uris_do_not_change_who_can_sign(self):
        chain = dict(self.chain)
        chain[self.mints[0]] = mint_account(supply=0)
        chain[metadata_of(self.mints[1])] = metadata_account(self.mints[1], uri="https://elsewhere.invalid/1.json")
        observed = self.run_on(chain)
        self.assertEqual(a.differences(self.recorded, observed), [])
        self.assertEqual(a.drift(self.recorded, observed), ["syn: live 60 -> 59", "syn: burned 0 -> 1"])

    def test_every_way_the_answer_can_change_is_a_difference(self):
        delegate = address("app key")
        changes = {
            "a mint moved to another authority": {
                metadata_of(self.mints[5]): metadata_account(self.mints[5], authority=STRANGER)},
            "a mint was frozen": {metadata_of(self.mints[5]): metadata_account(self.mints[5], mutable=0)},
            "the core root authority moved": {COLLECTION: core_collection(authority=STRANGER, plugins=[ROYALTIES])},
            "an update delegate was added": {COLLECTION: core_collection(plugins=[
                ROYALTIES, (4, bytes([2]), u32(1) + a.b58decode(delegate))])},
            "the collection uri changed": {
                COLLECTION: core_collection(plugins=[ROYALTIES], uri="https://new.invalid/c.json")},
        }
        for label, change in changes.items():
            with self.subTest(change=label):
                lines = a.differences(self.recorded, self.run_on(dict(self.chain, **change)))
                self.assertTrue(lines, "the change went unnoticed")
        observed = self.run_on(dict(self.chain, **changes["an update delegate was added"]))
        added = a.differences(self.recorded, observed)
        self.assertEqual(len(added), 2)
        self.assertIn(f"exception {COLLECTION}: new", added[0])
        self.assertIn("plugin UpdateDelegate: new", added[1])
        self.assertTrue(all(delegate in line for line in added))
        # ...and the plain check no longer calls it clean.
        self.assertEqual(len(a.unclean(observed)), 1)

    def test_a_report_survives_json_and_renders(self):
        again = json.loads(json.dumps(self.recorded))
        self.assertEqual(a.differences(self.recorded, again), [])
        rendered = a.render(again)
        self.assertIn(AUTHORITY, rendered)
        self.assertIn("no UpdateDelegate", rendered)
        self.assertIn("60 listed — 60 live, 0 burned", rendered)


class Endpoint(unittest.TestCase):
    def test_a_bare_https_endpoint_is_accepted_and_its_origin_is_all_that_shows(self):
        self.assertEqual(a.parse_endpoint("https://rpc.example.invalid"), ("https://rpc.example.invalid",) * 2)
        self.assertEqual(
            a.parse_endpoint(" https://rpc.example.invalid:8899/token-in-the-path/ "),
            ("https://rpc.example.invalid:8899/token-in-the-path", "https://rpc.example.invalid:8899"),
        )
        self.assertEqual(a.parse_endpoint("http://127.0.0.1:8899")[1], "http://127.0.0.1:8899")
        self.assertEqual(a.parse_endpoint("http://[::1]:8899")[1], "http://[::1]:8899")

    def test_a_rejected_endpoint_is_never_repeated_in_the_error(self):
        secret = "s3cr3t-k3y"
        for bad in (
            f"https://rpc.example.invalid/?api-key={secret}",
            f"https://user:{secret}@rpc.example.invalid",
            f"https://rpc.example.invalid/#{secret}",
            f"http://rpc.example.invalid/{secret}",
            f"wss://rpc.example.invalid/{secret}",
            f"{secret}",
            f"https://rpc.example.invalid:port/{secret}",
            "https://rpc.example.invalid/?",
        ):
            with self.subTest(bad=bad), self.assertRaises(a.ConfigError) as raised:
                a.parse_endpoint(bad)
            self.assertNotIn(secret, str(raised.exception))


class Server:
    """A JSON-RPC endpoint on loopback, scripted by a function."""

    def __init__(self, respond):
        outer = self
        self.requests = []

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                outer.requests.append((self.path, body))
                status, payload, *headers = respond(len(outer.requests), self.path, body)
                raw = payload if isinstance(payload, bytes) else json.dumps(payload).encode()
                self.send_response(status)
                self.send_header("Content-Length", str(len(raw)))
                for name, value in headers:
                    self.send_header(name, value)
                self.end_headers()
                self.wfile.write(raw)

            def do_GET(self):
                # Nothing here ever asks with GET; a followed redirect would.
                outer.requests.append((self.path, None))
                self.send_response(200)
                self.send_header("Content-Length", "2")
                self.end_headers()
                self.wfile.write(b"{}")

            def log_message(self, *args):
                pass

        self.http = HTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.http.server_address[1]}"
        self.thread = threading.Thread(target=self.http.serve_forever, daemon=True)
        self.thread.start()

    def close(self) -> None:
        self.http.shutdown()
        self.http.server_close()
        self.thread.join()


def result(value, slot: int = 77) -> dict:
    return {"jsonrpc": "2.0", "id": 1, "result": {"context": {"slot": slot}, "value": value}}


class Wire(unittest.TestCase):
    def serve(self, respond) -> Server:
        server = Server(respond)
        self.addCleanup(server.close)
        sleeper = mock.patch.object(a.time, "sleep")
        self.slept = sleeper.start()
        self.addCleanup(sleeper.stop)
        return server

    def test_a_rate_limit_a_bad_gateway_and_a_lagging_node_are_asked_again(self):
        script = [
            (429, {"error": "slow down"}),
            (502, b"<html>bad gateway</html>"),
            (200, b"not json"),
            (200, {"jsonrpc": "2.0", "id": 1, "error": {
                "code": -32016, "message": "Minimum context slot has not been reached"}}),
            (200, result([None])),
        ]
        server = self.serve(lambda n, path, body: script[n - 1])
        rpc = a.Rpc(server.url, rps=1000)
        self.assertEqual(rpc.accounts([address("x")]), [None])
        self.assertEqual((rpc.calls, len(server.requests)), (5, 5))

    def test_it_gives_up_without_ever_naming_the_url_or_the_key(self):
        secret = "s3cr3t-k3y"
        server = self.serve(lambda n, path, body: (429, {}))
        rpc = a.Rpc(server.url, secret, rps=1000, attempts=3)
        with self.assertRaises(a.RpcError) as raised:
            rpc.call("getSlot", [])
        self.assertEqual(str(raised.exception), "getSlot: gave up after 3 attempts (HTTP 429)")
        # The key rides in the query string, as it does for the indexer's own clients.
        self.assertEqual({path for path, _ in server.requests}, {f"/?api-key={secret}"})

        server = self.serve(lambda n, path, body: (
            200, {"jsonrpc": "2.0", "id": 1, "error": {"code": -32602, "message": f"bad request to {path}"}}))
        with self.assertRaises(a.RpcError) as raised:
            a.Rpc(server.url, secret, rps=1000).call("getSlot", [])
        self.assertNotIn(secret, str(raised.exception))
        self.assertIn("error -32602", str(raised.exception))
        self.assertEqual(len(server.requests), 1, "an error that is an answer is not retried")

    def test_a_key_is_masked_before_the_text_is_cut_and_in_the_code_too(self):
        secret = "s3cr3t-k3y-that-is-long-enough-to-straddle"
        straddling = "x" * 290 + secret  # the cut at 300 falls inside the key
        server = self.serve(lambda n, path, body: (
            200, {"jsonrpc": "2.0", "id": 1, "error": {"code": secret, "message": straddling}}))
        with self.assertRaises(a.RpcError) as raised:
            a.Rpc(server.url, secret, rps=1000).call("getSlot", [])
        said = str(raised.exception)
        self.assertNotIn(secret[:6], said)
        self.assertIn("error ?: " + "x" * 290 + "***", said)

    def test_a_key_made_of_digits_is_masked_in_an_integer_code_too(self):
        secret = "4815162342"
        server = self.serve(lambda n, path, body: (
            200, {"jsonrpc": "2.0", "id": 1, "error": {"code": int(secret), "message": "no"}}))
        with self.assertRaises(a.RpcError) as raised:
            a.Rpc(server.url, secret, rps=1000).call("getSlot", [])
        self.assertEqual(str(raised.exception), "getSlot: error ***: no")
        # An ordinary code is still shown.
        server = self.serve(lambda n, path, body: (
            200, {"jsonrpc": "2.0", "id": 1, "error": {"code": -32602, "message": "no"}}))
        with self.assertRaises(a.RpcError) as raised:
            a.Rpc(server.url, secret, rps=1000).call("getSlot", [])
        self.assertEqual(str(raised.exception), "getSlot: error -32602: no")

    def test_what_is_not_text_is_never_turned_into_text_to_be_repeated(self):
        # `str()` of a list escapes the backslash, and the key would slip past the mask.
        secret = "s3cr3t\\k3y"
        for label, error in (
            ("the code", {"code": [secret], "message": "plain"}),
            ("the message", {"code": -32602, "message": [secret]}),
            ("both", {"code": {"k": secret}, "message": {"k": secret}}),
            ("the error itself", [secret]),
        ):
            with self.subTest(carried_in=label):
                server = self.serve(lambda n, path, body: (200, {"jsonrpc": "2.0", "id": 1, "error": error}))
                with self.assertRaises(a.RpcError) as raised:
                    a.Rpc(server.url, secret, rps=1000).call("getSlot", [])
                self.assertNotIn("s3cr3t", str(raised.exception))
        server = self.serve(lambda n, path, body: (403, {"error": {"message": [secret]}}))
        with self.assertRaises(a.RpcError) as raised:
            a.Rpc(server.url, secret, rps=1000).call("getSlot", [])
        self.assertEqual(str(raised.exception), "getSlot: HTTP 403 — (not text)")

    def test_a_reply_without_a_context_or_from_before_the_floor_is_refused(self):
        for label, context in (("null", None), ("a list", []), ("no slot", {}), ("a string slot", {"slot": "7"}),
                               ("a boolean slot", {"slot": True})):
            with self.subTest(context=label):
                server = self.serve(lambda n, path, body: (
                    200, {"jsonrpc": "2.0", "id": 1, "result": {"context": context, "value": [None]}}))
                with self.assertRaises(a.RpcError):
                    a.Rpc(server.url, rps=1000).accounts([address("x")])
        slots = iter([500, 499])
        server = self.serve(lambda n, path, body: (200, result([None], next(slots))))
        rpc = a.Rpc(server.url, rps=1000)
        rpc.accounts([address("x")])
        with self.assertRaises(a.RpcError) as raised:
            rpc.accounts([address("x")])
        self.assertIn("before the slot", str(raised.exception))
        self.assertEqual((rpc.first_slot, rpc.last_slot), (500, 500))

    def test_no_proxy_stands_between_the_check_and_a_loopback_endpoint(self):
        server = self.serve(lambda n, path, body: (200, result([None])))
        dead = "http://127.0.0.1:1"
        with mock.patch.dict(os.environ, {"http_proxy": dead, "HTTP_PROXY": dead, "all_proxy": dead},
                             clear=True):
            self.assertEqual(a.Rpc(server.url, "s3cr3t-k3y", rps=1000, attempts=1).accounts([address("x")]), [None])
        self.assertEqual(len(server.requests), 1)

    def test_a_refusal_keeps_the_reason_the_endpoint_gave(self):
        secret = "s3cr3t-k3y"
        server = self.serve(lambda n, path, body: (
            403, {"jsonrpc": "2.0", "error": {
                "code": -32602, "message": f"A maximum of 10 accounts is allowed ({path})"}}))
        with self.assertRaises(a.RpcError) as raised:
            a.Rpc(server.url, secret, rps=1000).accounts([address("x")])
        self.assertIn("getMultipleAccounts: HTTP 403 — A maximum of 10 accounts is allowed", str(raised.exception))
        self.assertNotIn(secret, str(raised.exception))
        self.assertEqual(len(server.requests), 1)

        server = self.serve(lambda n, path, body: (403, b"<html>forbidden</html>"))
        with self.assertRaises(a.RpcError) as raised:
            a.Rpc(server.url, rps=1000).call("getSlot", [])
        self.assertEqual(str(raised.exception), "getSlot: HTTP 403")

    def test_a_redirect_is_an_error_and_is_never_followed(self):
        elsewhere = self.serve(lambda n, path, body: (200, result([None])))
        # 302 is the one urllib would follow for a POST, by asking again with GET.
        for status in (302, 307):
            with self.subTest(status=status):
                server = self.serve(
                    lambda n, path, body: (status, b"", ("Location", elsewhere.url + "/")))
                with self.assertRaises(a.RpcError) as raised:
                    a.Rpc(server.url, "s3cr3t-k3y", rps=1000).accounts([address("x")])
                self.assertEqual(str(raised.exception), f"getMultipleAccounts: HTTP {status}")
                self.assertEqual(len(server.requests), 1)
                self.assertEqual(elsewhere.requests, [], "the redirect was followed")

    def test_an_unreachable_endpoint_is_an_rpc_error(self):
        self.serve(lambda n, path, body: (200, {}))
        with self.assertRaises(a.RpcError) as raised:
            a.Rpc("http://127.0.0.1:1", rps=1000, attempts=2, timeout=2).call("getSlot", [])
        self.assertIn("gave up after 2 attempts", str(raised.exception))

    def test_no_read_is_answered_from_before_an_earlier_one(self):
        slots = iter([500, 510, 510, 505])
        server = self.serve(lambda n, path, body: (200, result([None], next(slots))))
        rpc = a.Rpc(server.url, rps=1000)
        for _ in range(3):
            rpc.accounts([address("x")])
        # The floor is the newest slot seen so far, not the first: what the
        # second read found, the third cannot be answered from before.
        with self.assertRaises(a.RpcError) as raised:
            rpc.program_accounts("p", [])
        self.assertIn("before the slot", str(raised.exception))
        configs = [body["params"][1] for _, body in server.requests]
        self.assertNotIn("minContextSlot", configs[0])
        self.assertEqual([c["minContextSlot"] for c in configs[1:]], [500, 510, 510])
        self.assertEqual({c["commitment"] for c in configs}, {"finalized"})
        self.assertEqual((rpc.first_slot, rpc.last_slot), (500, 510))

    def test_a_node_that_is_a_slot_short_is_asked_again_soon(self):
        behind = {"jsonrpc": "2.0", "id": 1, "error": {
            "code": -32016, "message": "Minimum context slot has not been reached"}}
        script = iter([(200, result([None], 500)), (200, behind), (200, behind), (200, result([None], 501))])
        server = self.serve(lambda n, path, body: next(script))
        rpc = a.Rpc(server.url, rps=1000)
        rpc.accounts([address("x")])
        self.slept.reset_mock()
        self.assertEqual(rpc.accounts([address("x")]), [None])
        # Half a second each time, not the backoff an overloaded endpoint gets.
        self.assertEqual([call.args[0] for call in self.slept.call_args_list if call.args[0] >= 0.5], [0.5, 0.5])

        # A node that stays behind is not given up on within four seconds:
        # after three quick tries the ordinary backoff takes over.
        script = iter([(200, result([None], 500))] + [(200, behind)] * 6 + [(200, result([None], 501))])
        server = self.serve(lambda n, path, body: next(script))
        rpc = a.Rpc(server.url, rps=1000)
        rpc.accounts([address("x")])
        self.slept.reset_mock()
        self.assertEqual(rpc.accounts([address("x")]), [None])
        waits = [call.args[0] for call in self.slept.call_args_list if call.args[0] >= 0.5]
        self.assertEqual(waits[:3], [0.5, 0.5, 0.5])
        self.assertEqual(len(waits), 6)
        self.assertTrue(all(wait > 1.5**4 for wait in waits[3:]), waits)
        self.assertEqual(server.requests[-1][1]["params"][1]["minContextSlot"], 500)

    def test_an_answer_of_the_wrong_shape_is_refused(self):
        server = self.serve(lambda n, path, body: (200, result([None, None])))
        with self.assertRaises(a.RpcError):
            a.Rpc(server.url, rps=1000).accounts([address("x")])
        good = {"owner": "p", "data": ["", "base64"]}
        cases = (
            ("no data", "accounts", [{"owner": "p"}]),
            # An owner or an address that is not a string would otherwise travel
            # on as one, into a comparison, a dictionary key or a message.
            ("an owner that is a list", "accounts", [{"owner": ["p"], "data": ["", "base64"]}]),
            ("an address that is a list", "program_accounts", [{"pubkey": ["x"], "account": good}]),
            ("an address that is a number", "program_accounts", [{"pubkey": 7, "account": good}]),
            ("no account behind an address", "program_accounts", [{"pubkey": "x", "account": None}]),
            ("an entry that is not an object", "program_accounts", ["x"]),
            # b64decode drops what it does not know unless told otherwise, and
            # "!!!!" would come out as no data at all: a closed account.
            ("data that is not base64", "accounts", [{"owner": "p", "data": ["!!!!", "base64"]}]),
            ("data cut short", "accounts", [{"owner": "p", "data": ["QUJD=", "base64"]}]),
            ("another encoding", "accounts", [{"owner": "p", "data": ["", "base58"]}]),
            ("a bare string", "accounts", [{"owner": "p", "data": "QUJD"}]),
            ("three parts", "accounts", [{"owner": "p", "data": ["QUJD", "base64", "x"]}]),
            ("data that is a number", "accounts", [{"owner": "p", "data": [7, "base64"]}]),
            # getProgramAccounts answers with accounts the program owns, or it has not answered.
            ("an account of another program", "program_accounts",
             [{"pubkey": "x", "account": {"owner": "q", "data": ["", "base64"]}}]),
        )
        for label, method, value in cases:
            with self.subTest(case=label):
                server = self.serve(lambda n, path, body: (200, result(value)))
                rpc = a.Rpc(server.url, rps=1000)
                with self.assertRaises(a.RpcError):
                    rpc.accounts([address("x")]) if method == "accounts" else rpc.program_accounts("p", [])
        server = self.serve(lambda n, path, body: (200, result([
            {"pubkey": "x", "account": good}, {"pubkey": "y", "account": dict(good, data=["QUJD", "base64"])}])))
        self.assertEqual(a.Rpc(server.url, rps=1000).program_accounts("p", []),
                         [("x", {"owner": "p", "data": b""}), ("y", {"owner": "p", "data": b"ABC"})])


class EndToEnd(unittest.TestCase):
    """`check` as it is run: arguments in, table and exit status out."""

    def setUp(self):
        self.mints = [address(f"mint {n}") for n in range(70)]
        self.registry = Registry(self.mints)
        self.addCleanup(self.registry.close)
        self.chain = dict(chain_for(self.mints))
        self.chain[COLLECTION] = core_collection(plugins=[ROYALTIES])
        self.chain[address("asset 1")] = core_asset("1")
        self.chain[address("asset 2")] = core_asset("2")
        self.genesis = a.GENESIS["devnet"]
        self.server = Server(self.respond)
        self.addCleanup(self.server.close)
        reports = tempfile.TemporaryDirectory()
        self.addCleanup(reports.cleanup)
        self.reports = Path(reports.name)
        patch = mock.patch.object(a, "REPORTS", self.reports)
        patch.start()
        self.addCleanup(patch.stop)

    def respond(self, n: int, path: str, body: dict):
        method, params = body["method"], body["params"]

        def wire(account):
            if account is None:
                return None
            return {"owner": account["owner"], "data": [base64.b64encode(account["data"]).decode(), "base64"],
                    "lamports": 1, "executable": False}

        if method == "getGenesisHash":
            return 200, {"jsonrpc": "2.0", "id": 1, "result": self.genesis}
        # Every reply is one slot on from the last, as a live chain's are.
        self.slot = getattr(self, "slot", 1000) + 1
        self.floors = getattr(self, "floors", []) + [(method, params[1].get("minContextSlot"), self.slot)]
        if method == "getMultipleAccounts":
            return 200, result([wire(self.chain.get(k)) for k in params[0]], self.slot)
        if method == "getProgramAccounts":
            piece = params[1].get("dataSlice")
            found = FakeRpc(self.chain).program_accounts(
                params[0], params[1]["filters"], (piece["offset"], piece["length"]) if piece else None)
            return 200, result([{"pubkey": k, "account": wire(v)} for k, v in found], self.slot)
        return 200, {"jsonrpc": "2.0", "id": 1, "error": {"code": -32601, "message": "Method not found"}}

    def check(self, *extra: str, env: dict = None) -> tuple:
        out, err = io.StringIO(), io.StringIO()
        quiet = mock.patch.dict(a.os.environ, env or {}, clear=True)
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err), quiet:
            status = a.main([
                "check", "--cluster", "devnet", "--rpc", self.server.url, "--rps", "1000",
                "--registry", str(self.registry.path), "--programs", str(self.registry.programs), *extra,
            ])
        return status, out.getvalue(), err.getvalue()

    def test_clean_then_recorded_then_unchanged(self):
        status, out, _ = self.check()
        self.assertEqual(status, 0)
        self.assertIn("clean: every live mint and asset", out)
        self.assertFalse((self.reports / "devnet.json").exists(), "nothing is written unless asked")

        status, out, _ = self.check("--write")
        self.assertEqual(status, 0)
        written = json.loads((self.reports / "devnet.json").read_text())
        self.assertEqual(written["collections"]["syn"]["live"], 70)
        self.assertEqual(written["collections"]["syn-core"]["update_authority"], AUTHORITY)
        self.assertEqual(written["update_authorities"][AUTHORITY]["metadata_accounts"], 70)
        self.assertIn("asked from the other side", out)

        self.chain[self.mints[0]] = mint_account(supply=0)  # a pig is burned: not news
        self.chain[metadata_of(self.mints[0])] = None
        status, out, _ = self.check("--expect-unchanged")
        self.assertEqual(status, 0)
        self.assertIn("syn: live 70 -> 69", out)
        self.assertIn(f"{AUTHORITY}: metadata accounts 70 -> 69", out)
        self.assertIn("who can sign is unchanged", out)

        # A delegate appears: that is news, for the collection it belongs to.
        self.chain[address("record")] = delegate_record(self.mints[5], address("a delegate"))
        self.assertEqual(self.check("--expect-unchanged")[0], 1)
        self.assertEqual(self.check("--expect-unchanged", "--slug", "syn")[0], 1)
        self.assertEqual(self.check("--expect-unchanged", "--slug", "syn-core")[0], 0)

    def test_an_exception_fails_the_check_and_a_recorded_one_is_no_longer_news(self):
        self.chain[metadata_of(self.mints[3])] = metadata_account(self.mints[3], authority=STRANGER)
        status, out, _ = self.check()
        self.assertEqual(status, 1)
        self.assertIn("NOT CLEAN: 1 exception(s)", out)
        self.assertIn(self.mints[3], out)

        self.assertEqual(self.check("--write")[0], 1)
        self.assertEqual(self.check("--expect-unchanged")[0], 0)

        self.chain[COLLECTION] = core_collection(authority=STRANGER, plugins=[ROYALTIES])
        status, out, _ = self.check("--expect-unchanged")
        self.assertEqual(status, 1)
        self.assertIn("CHANGED since", out)
        self.assertIn(f"syn-core: update_authority: was {AUTHORITY}, is {STRANGER}", out)
        # Asked about one collection, it answers about that one.
        self.assertEqual(self.check("--expect-unchanged", "--slug", "syn")[0], 0)
        self.assertEqual(self.check("--expect-unchanged", "--slug", "syn-core")[0], 1)

    def test_what_cannot_be_checked_exits_2_and_says_why(self):
        self.genesis = a.GENESIS["mainnet-beta"]
        status, out, err = self.check()
        self.assertEqual((status, out), (2, ""))
        self.assertIn("does not serve devnet", err)
        self.genesis = a.GENESIS["devnet"]

        for extra, said in (
            (("--expect-unchanged",), "nothing recorded to compare with"),
            (("--write", "--slug", "syn"), "cannot be combined with --slug"),
            (("--write", "--expect-unchanged"), "use one or the other"),
            (("--api-key-env", "NO_SUCH_VARIABLE"), "which is not set"),
            (("--slug", "nope"), "no collection with slug nope"),
            (("--rps", "0"), "--rps must be positive"),
        ):
            with self.subTest(extra=extra):
                status, _, err = self.check(*extra)
                self.assertEqual(status, 2)
                self.assertIn(said, err)

    def test_every_read_asks_for_the_newest_slot_an_earlier_one_saw(self):
        delegate = address("a delegate")
        record = record_address(self.mints[5], "data_item_delegate", delegate)
        self.chain[record] = delegate_record(self.mints[5], delegate)
        status, out, _ = self.check()
        self.assertEqual(status, 1)
        self.assertIn(f"data_item_delegate record: {delegate} can sign for {self.mints[5]} too", out)
        asked = [floor for _, floor, _ in self.floors]
        seen = [slot for _, _, slot in self.floors]
        self.assertIsNone(asked[0])
        self.assertEqual(asked[1:], seen[:-1])
        # In particular the read that judges a delegate record is at or after
        # the query that found it: an older node could not have the record
        # yet, and its absence would read as a revocation.
        methods = [method for method, _, _ in self.floors]
        found_at = len(methods) - 1 - methods[::-1].index("getProgramAccounts")
        self.assertEqual(methods[found_at + 1], "getMultipleAccounts")
        self.assertEqual(asked[found_at + 1], seen[found_at])
        self.assertIn("slots 1001..%d" % seen[-1], out)

    def test_the_recorded_report_survives_being_asked_for_both_at_once(self):
        self.assertEqual(self.check("--write")[0], 0)
        before = (self.reports / "devnet.json").read_bytes()
        self.chain[COLLECTION] = core_collection(authority=STRANGER, plugins=[ROYALTIES])
        self.assertEqual(self.check("--write", "--expect-unchanged")[0], 2)
        self.assertEqual((self.reports / "devnet.json").read_bytes(), before)
        # So the change is still a change the second time it is asked about.
        self.assertEqual(self.check("--expect-unchanged")[0], 1)
        self.assertEqual(self.check("--expect-unchanged")[0], 1)

    def test_a_recorded_report_that_cannot_be_read_is_a_check_not_made_and_never_a_change(self):
        self.assertEqual(self.check("--write")[0], 0)
        path = self.reports / "devnet.json"
        whole = path.read_text()
        good = json.loads(whole)
        broken = {
            "cut short": whole[: len(whole) // 2],
            "empty": "",
            "not an object": "[]",
            "another version": json.dumps(dict(good, version=2)),
            "no collections": json.dumps({k: v for k, v in good.items() if k != "collections"}),
            # Read as empty by the comparison, which a clean run would then equal.
            "no update authorities": json.dumps({k: v for k, v in good.items() if k != "update_authorities"}),
            "update authorities that are not a table": json.dumps(dict(good, update_authorities=[])),
            "collections that are not a table": json.dumps(dict(good, collections=[1, 2])),
            "exceptions that are not a list": json.dumps(dict(good, collections={
                "syn": dict(good["collections"]["syn"], exceptions=7)})),
            "an authority entry that is a string": json.dumps(dict(good, update_authorities={AUTHORITY: "x"})),
            "no timestamp": json.dumps({k: v for k, v in good.items() if k != "generated_at"}),
        }
        for label, text in broken.items():
            for extra in ((), ("--slug", "syn")):
                with self.subTest(report=label, extra=extra):
                    path.write_text(text)
                    requests = len(self.server.requests)
                    status, out, err = self.check("--expect-unchanged", *extra)
                    self.assertEqual((status, out), (2, ""))
                    self.assertIn("not a report this version can compare with", err)
                    self.assertEqual(len(self.server.requests), requests, "refused before anything is read")
        # Whole, and with nothing recorded under any authority, is still a report.
        path.write_text(json.dumps(dict(good, update_authorities={})))
        self.assertEqual(self.check("--expect-unchanged")[0], 0)
        path.write_text(whole)
        self.assertEqual(self.check("--expect-unchanged")[0], 0)

    def test_an_interrupted_write_leaves_the_recorded_report_as_it_was(self):
        self.assertEqual(self.check("--write")[0], 0)
        path = self.reports / "devnet.json"
        before = path.read_bytes()
        self.chain[COLLECTION] = core_collection(authority=STRANGER, plugins=[ROYALTIES])
        for label, target in (("the rename fails", "replace"), ("the disk fills", "fdopen")):
            with self.subTest(failure=label):
                with mock.patch.object(a.os, target, side_effect=OSError("no space left on device")):
                    status, _, err = self.check("--write")
                self.assertEqual(status, 2)
                self.assertIn("could not be written (OSError)", err)
                self.assertEqual(path.read_bytes(), before)
                self.assertEqual(sorted(f.name for f in self.reports.iterdir()), ["devnet.json"])
        # And when it does go through, the whole new report is there.
        self.assertEqual(self.check("--write")[0], 0)
        self.assertEqual(json.loads(path.read_text())["collections"]["syn-core"]["update_authority"], STRANGER)
        self.assertEqual(sorted(f.name for f in self.reports.iterdir()), ["devnet.json"])

    def test_a_key_is_never_sent_over_plain_http(self):
        status, out, err = self.check("--api-key-env", "A_KEY", env={"A_KEY": "s3cr3t-k3y"})
        self.assertEqual((status, out), (2, ""))
        self.assertIn("only ever sent over https", err)
        self.assertNotIn("s3cr3t-k3y", err)
        self.assertEqual(self.server.requests, [])

    def test_text_off_the_wire_cannot_redraw_the_table(self):
        self.chain[COLLECTION] = core_collection(
            plugins=[ROYALTIES], name="Piggy\x1b[2J\x1b[HGang\u202e", uri="https://example.invalid/c\r.json")
        self.chain[self.mints[0]] = mint_account(owner="evil\x1b]0;owned\x07")
        status, out, _ = self.check()
        self.assertEqual(status, 1)
        for raw in ("\x1b", "\x07", "\r", "\u202e"):
            self.assertNotIn(raw, out)
        self.assertIn("Piggy\\x1b[2J\\x1b[HGang\\u202e", out)
        self.assertIn("mint account owned by evil\\x1b]0;owned\\x07", out)
        # A value cannot bring a line of its own either: no forged row, no forged verdict.
        forged = "Piggy Gang\n  exceptions             none\n\nclean: every live mint and asset answers"
        self.chain[COLLECTION] = core_collection(plugins=[ROYALTIES], name=forged, uri="https://x.invalid/\n  y")
        self.chain[self.mints[0]] = mint_account()
        clean_status, clean_out, _ = self.check()
        self.assertEqual(clean_status, 0)
        self.assertEqual(self.check("--write")[0], 0)
        self.chain[COLLECTION] = core_collection(plugins=[ROYALTIES], name="x\nwho can sign is unchanged since")
        status, changed_out, _ = self.check("--expect-unchanged")
        self.assertEqual(status, 1)
        for text in (clean_out, changed_out):
            lines = text.split("\n")
            self.assertEqual(sum(line.startswith("clean:") for line in lines), text is clean_out)
            self.assertEqual(sum(line.startswith("who can sign is unchanged") for line in lines), 0)
            self.assertEqual(sum(line.lstrip().startswith("exceptions") for line in lines), 3)
        self.assertIn("Piggy Gang\\n  exceptions             none\\n\\nclean:", clean_out)
        self.assertIn("x\\nwho can sign is unchanged since", changed_out)
        self.chain[COLLECTION] = core_collection(
            plugins=[ROYALTIES], name="Piggy\x1b[2J\x1b[HGang\u202e", uri="https://example.invalid/c\r.json")
        self.chain[self.mints[0]] = mint_account(owner="evil\x1b]0;owned\x07")
        # The report keeps the bytes as they are; JSON escapes them on its own.
        self.assertEqual(self.check("--write")[0], 1)
        written = (self.reports / "devnet.json").read_text()
        self.assertNotIn("\x1b", written)
        self.assertEqual(json.loads(written)["collections"]["syn-core"]["name"], "Piggy\x1b[2J\x1b[HGang\u202e")

    def test_the_cluster_and_the_endpoint_are_never_assumed(self):
        err = io.StringIO()
        with contextlib.redirect_stderr(err), mock.patch.dict(a.os.environ, clear=True):
            self.assertEqual(a.main(["check"]), 2)
            self.assertEqual(a.main(["check", "--cluster", "mainnet"]), 2)
            self.assertEqual(a.main(["check", "--cluster", "devnet"]), 2)
        self.assertIn("SOLANA_CLUSTER", err.getvalue())
        self.assertIn("SOLANA_RPC_URL", err.getvalue())


if __name__ == "__main__":
    unittest.main()
