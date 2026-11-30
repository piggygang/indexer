#!/usr/bin/env python3
"""Who can sign metadata updates for each collection (PIG-182).

Every metadata update the migration plan makes needs one signature, and whose
it is was an assumption: the registry *states* an `update_authority` per Token
Metadata collection, and nothing ever compared that with the chain. This does,
for every collection in a cluster's registry:

    token_metadata   every mint in the collection's mint list: its mint account
                     (is the NFT still live?) and its metadata account (update
                     authority, isMutable). A live mint whose update authority
                     is not the registry's, or whose metadata is immutable, is
                     an exception.
    core             the collection account (root update authority, plugins,
                     URI) and every asset that names it as its update authority.

Then it asks the same question from the other side, once per update authority
the registry names: which metadata accounts on the whole chain answer to this
key, and has it handed any of them to a delegate? The first must come back as
exactly the accounts the mint lists led to — anything more is something the key
controls and the registry does not list — and a delegate record is a second key
that can sign.

    check                      read the chain, print the table; exit 1 on any exception
    check --write              ... and write reports/<cluster>.json
    check --expect-unchanged   ... and compare with reports/<cluster>.json instead:
                               exit 1 when who-can-sign differs from what is recorded

It reads the accounts themselves, at `finalized`, and not DAS. DAS is an index
of these accounts that trails them, and "who can sign" is a claim about the
accounts. It also means no API key: `getMultipleAccounts` and a few filtered
`getProgramAccounts` calls are all it makes, and the public RPC serves both.

Three things keep a wrong answer from looking like a right one. An NFT's mint
and metadata accounts are read in the same call, so both are seen at one slot.
Nothing is trusted because of where it was found: a metadata account must be
owned by the Token Metadata program and name the mint it was derived from, a
mint account must be owned by the token program, the collection by the Core
program the registry names. And the two directions must agree to the account:
the metadata accounts the mint lists lead to, and the ones the program returns
when asked for everything under the key.

Standard library only, Python 3.9+. Run it with `python3 -I` so Python imports
nothing out of the working directory.
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import http.client
import json
import os
import random
import sys
import tempfile
import time
import urllib.error
import urllib.request
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlsplit

HERE = Path(__file__).resolve().parent
REPO = HERE.parent
CONFIG = REPO / "config"
REPORTS = HERE / "reports"

# Cluster identity, the same two values as `Cluster::genesis_hash()` in
# crates/config: what the word `devnet` means, not an address anything lives at.
# An RPC that answers with another hash is serving another chain, where every
# mint in the registry is simply missing — which would read as "all burned".
GENESIS = {
    "mainnet-beta": "5eykt4UsFv8P8NJdTREpY1vzqKqZKvdpKuc147dw2N9d",
    "devnet": "EtWTRABZaYq6iMfeYKouRu166VU2xqa1wcaWoxPkrZBG",
}

COMMITMENT = "finalized"
# The System program owns what is left of a closed account that was sent
# lamports afterwards. Its address is thirty-two zero bytes, by definition.
SYSTEM_PROGRAM = "1" * 32
# The only hosts plain http is allowed to, and the only ones no proxy is used for.
LOOPBACK = ("localhost", "127.0.0.1", "::1")
# getMultipleAccounts takes 100 keys; an NFT is two of them.
NFTS_PER_CALL = 50
USER_AGENT = "authority-check/1 (python urllib)"


class ConfigError(Exception):
    """A config file or argument this tool will not guess its way around."""


class RpcError(Exception):
    """The endpoint did not give an answer that can be used."""


class DecodeError(Exception):
    """Account data that is not what its owner and address say it should be."""


def now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def visible(text: object) -> str:
    """Text fit for one line of a terminal: every control character spelled out.

    A name, a URI, an owner and an error message all come off the wire.
    Printed raw, an escape sequence in one of them could redraw the very table
    that is being read, and a newline could add a row to it. So a value never
    brings a line break of its own: the only line breaks in this tool's output
    are the ones it puts between lines it has already made safe.
    """
    return "".join(
        char if char.isprintable() else char.encode("unicode_escape").decode("ascii")
        for char in str(text)
    )


def emit(line: object = "", stream=None) -> None:
    """One line of output. Everything this tool prints goes through here."""
    print(visible(line), file=stream or sys.stdout, flush=True)


def progress(message: str) -> None:
    # stderr, so that stdout is the table and nothing else.
    emit(f"{now()} {message}", sys.stderr)


def sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


# --- base58 ----------------------------------------------------------------

_B58 = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
_B58_INDEX = {char: index for index, char in enumerate(_B58)}


def b58encode(data: bytes) -> str:
    number = int.from_bytes(data, "big")
    out = ""
    while number:
        number, digit = divmod(number, 58)
        out = _B58[digit] + out
    return "1" * (len(data) - len(data.lstrip(b"\0"))) + out


def b58decode(text: str) -> bytes:
    number = 0
    for char in text:
        if char not in _B58_INDEX:
            raise ValueError("not base58")
        number = number * 58 + _B58_INDEX[char]
    body = number.to_bytes((number.bit_length() + 7) // 8, "big")
    return b"\0" * (len(text) - len(text.lstrip("1"))) + body


def pubkey(text: object, what: str) -> bytes:
    """A base58 address as its 32 bytes; anything else is a config error."""
    if isinstance(text, str):
        try:
            raw = b58decode(text)
        except ValueError:
            raw = b""
        if len(raw) == 32 and b58encode(raw) == text:
            return raw
    raise ConfigError(f"{what} is not a base58 address of 32 bytes")


# --- program derived addresses ---------------------------------------------

_P = 2**255 - 19
_D = (-121665 * pow(121666, _P - 2, _P)) % _P


def on_curve(point: bytes) -> bool:
    """Whether 32 bytes are a compressed ed25519 point.

    A program derived address is by definition a hash that is *not* one, so
    this is the test `find_program_address` loops on. It is the decompression
    check and nothing more: with y the encoded coordinate, x² = (y² − 1) /
    (d·y² + 1) must have a square root. The sign bit plays no part.
    """
    y = (int.from_bytes(point, "little") & ((1 << 255) - 1)) % _P
    y2 = y * y % _P
    x2 = (y2 - 1) * pow(_D * y2 + 1, _P - 2, _P) % _P
    return x2 == 0 or pow(x2, (_P - 1) // 2, _P) == 1


def find_program_address(seeds: list, program: bytes) -> tuple:
    for bump in range(255, -1, -1):
        candidate = hashlib.sha256(
            b"".join(seeds) + bytes([bump]) + program + b"ProgramDerivedAddress"
        ).digest()
        if not on_curve(candidate):
            return candidate, bump
    raise ValueError("no program derived address for these seeds")


def metadata_address(mint: bytes, token_metadata: bytes) -> bytes:
    return find_program_address([b"metadata", token_metadata, mint], token_metadata)[0]


# --- the registry ----------------------------------------------------------


def read_toml(text: str, where: str) -> dict:
    """The part of TOML the files under config/ are written in, and no more.

    Python 3.9 — what macOS ships — has no `tomllib`, and a tool that decides
    who can sign should run on the machine that holds the key without a
    package install. So this reads comments, `[table]` and `[[array of
    tables]]` headers with a bare name, and `key = value` where a value is a
    basic string without escapes, a decimal integer, a boolean, a one-line
    array or an inline table. Anything else is an error naming the line, never
    a line skipped: a registry that is half understood is worse than one that
    is refused. (The tests hold it to `tomllib`'s reading of the committed
    files wherever `tomllib` exists.)
    """
    root: dict = {}
    table = root
    for number, raw in enumerate(text.splitlines(), 1):

        def fail(problem: str):
            raise ConfigError(f"{where}:{number}: {problem}")

        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("["):
            double = line.startswith("[[")
            opener, closer = ("[[", "]]") if double else ("[", "]")
            end = line.find(closer)
            if end < 0:
                fail("unterminated table header")
            name = line[len(opener) : end].strip()
            if not _bare(name):
                fail("only bare table names are supported")
            if _after(line, end + len(closer)):
                fail("unexpected text after the table header")
            if double:
                tables = root.setdefault(name, [])
                if not isinstance(tables, list):
                    fail(f"{name} is already defined as something else")
                table = {}
                tables.append(table)
            else:
                if name in root:
                    fail(f"{name} is defined twice")
                table = root[name] = {}
            continue
        key, at = _key(line, 0, fail)
        at = _skip(line, at)
        if at >= len(line) or line[at] != "=":
            fail("expected `key = value`")
        value, at = _value(line, _skip(line, at + 1), fail)
        if _after(line, at):
            fail("unexpected text after the value")
        if key in table:
            fail(f"{key} is set twice")
        table[key] = value
    return root


def _bare(name: str) -> bool:
    return bool(name) and all(c.isascii() and (c.isalnum() or c in "_-") for c in name)


def _skip(line: str, at: int) -> int:
    while at < len(line) and line[at] in " \t":
        at += 1
    return at


def _after(line: str, at: int) -> bool:
    """Whether anything but whitespace or a comment follows."""
    at = _skip(line, at)
    return at < len(line) and line[at] != "#"


def _key(line: str, at: int, fail) -> tuple:
    end = at
    while end < len(line) and line[end] not in " \t=":
        end += 1
    if not _bare(line[at:end]):
        fail("only bare keys are supported")
    return line[at:end], end


def _value(line: str, at: int, fail) -> tuple:
    if at >= len(line):
        fail("missing value")
    char = line[at]
    if char == '"':
        end = line.find('"', at + 1)
        if end < 0:
            fail("unterminated string")
        body = line[at + 1 : end]
        if "\\" in body:
            fail("string escapes are not supported")
        return body, end + 1
    if char == "[":
        items = []
        at = _skip(line, at + 1)
        while True:
            if at >= len(line):
                fail("an array must close on the line it opens on")
            if line[at] == "]":
                return items, at + 1
            item, at = _value(line, at, fail)
            items.append(item)
            at = _skip(line, at)
            if at < len(line) and line[at] == ",":
                at = _skip(line, at + 1)
            elif at >= len(line) or line[at] != "]":
                fail("expected `,` or `]` in the array")
    if char == "{":
        table: dict = {}
        at = _skip(line, at + 1)
        if at < len(line) and line[at] == "}":
            return table, at + 1
        while True:
            key, at = _key(line, at, fail)
            at = _skip(line, at)
            if at >= len(line) or line[at] != "=":
                fail("expected `key = value` in the inline table")
            value, at = _value(line, _skip(line, at + 1), fail)
            if key in table:
                fail(f"{key} is set twice")
            table[key] = value
            at = _skip(line, at)
            if at < len(line) and line[at] == ",":
                at = _skip(line, at + 1)
            elif at < len(line) and line[at] == "}":
                return table, at + 1
            else:
                fail("expected `,` or `}` in the inline table")
    end = at
    while end < len(line) and line[end] not in " \t,]}#":
        end += 1
    word = line[at:end]
    if word == "true":
        return True, end
    if word == "false":
        return False, end
    if word.isascii() and word.isdigit() and word == str(int(word)):
        return int(word), end
    fail("unsupported value (a string, an integer, a boolean, an array or an inline table)")
    raise AssertionError("unreachable")


def load_programs(path: Path) -> dict:
    """config/programs.toml: the two programs whose accounts are decoded here."""
    name = _relative(path)
    doc = read_toml(_text(_read(path), name), name)
    programs = doc.get("programs")
    if doc.get("version") != 1 or not isinstance(programs, dict):
        raise ConfigError(f"{name}: expected `version = 1` and a [programs] table")
    out = {}
    for key in ("token_metadata", "spl_token"):
        pubkey(programs.get(key), f"{name}: programs.{key}")
        out[key] = programs[key]
    return out


def load_registry(path: Path, cluster: str) -> dict:
    """The cluster's registry, as far as this check reads it.

    Refuses a file that names another cluster, like `seed::load` does and for
    the same reason: its addresses do not exist on this chain, and every one
    of them would be reported as burned.
    """
    name = _relative(path)
    raw = _read(path)
    doc = read_toml(_text(raw, name), name)
    if doc.get("cluster") != cluster:
        raise ConfigError(
            f"{name} is the registry of {doc.get('cluster')!r}, not of {cluster}"
        )
    collections = []
    seen = set()
    for entry in doc.get("collections", []):
        slug = entry.get("slug")
        if not isinstance(slug, str) or not slug or slug in seen:
            raise ConfigError(f"{name}: every collection needs a slug of its own")
        seen.add(slug)
        collection = {
            "slug": slug,
            "enabled": entry.get("enabled", False) is True,
            "standard": entry.get("standard"),
        }
        for key in ("address", "program", "update_authority"):
            if key in entry:
                pubkey(entry[key], f"{name}: {slug}.{key}")
                collection[key] = entry[key]
        mints = entry.get("mints")
        if mints is not None:
            if not isinstance(mints, dict) or not isinstance(mints.get("file"), str):
                raise ConfigError(f"{name}: {slug}.mints needs a `file`")
            collection["mints"] = {"file": mints["file"], "count": mints.get("count")}
        collections.append(collection)
    return {
        "file": name,
        "sha256": sha256_hex(raw),
        "base": path.parent,
        "collections": collections,
    }


def load_mints(registry: dict, collection: dict) -> dict:
    """A collection's mint list, validated the way the seed validates it."""
    declared = collection["mints"]
    path = registry["base"] / declared["file"]
    name = _relative(path)
    raw = path.read_bytes() if path.is_file() else None
    if raw is None:
        raise ConfigError(f"{name}: no such mint list")
    try:
        mints = json.loads(raw)
    except ValueError:
        raise ConfigError(f"{name}: not JSON") from None
    if not isinstance(mints, list):
        raise ConfigError(f"{name}: expected a JSON array of mints")
    for index, mint in enumerate(mints):
        pubkey(mint, f"{name}: entry {index}")
    if len(set(mints)) != len(mints):
        raise ConfigError(f"{name}: a mint is listed twice")
    if declared["count"] is not None and declared["count"] != len(mints):
        raise ConfigError(
            f"{name}: {len(mints)} mints, but the registry says {declared['count']}"
        )
    return {"file": name, "sha256": sha256_hex(raw), "mints": mints}


def _read(path: Path) -> bytes:
    """A config file's bytes, read once: what is parsed is what is hashed."""
    if not path.is_file():
        raise ConfigError(f"{_relative(path)}: no such file")
    return path.read_bytes()


def _text(raw: bytes, name: str) -> str:
    try:
        return raw.decode("utf-8")
    except UnicodeDecodeError:
        raise ConfigError(f"{name}: not UTF-8") from None


def _relative(path: Path) -> str:
    try:
        return path.resolve().relative_to(REPO).as_posix()
    except ValueError:
        return path.as_posix()


# --- the endpoint ----------------------------------------------------------


def parse_endpoint(raw: str) -> tuple:
    """The bare endpoint and its origin, by the rules of `indexer-config`.

    A URL is where a pasted key ends up, so nothing here ever repeats the value
    it rejects, and the origin is the only part that is ever printed.
    """
    try:
        parts = urlsplit(raw.strip())
        host, port = parts.hostname, parts.port
    except ValueError:
        raise ConfigError("the RPC endpoint is not a URL") from None
    if parts.scheme not in ("https", "http") or not host:
        raise ConfigError("the RPC endpoint must be an https:// URL")
    if parts.scheme == "http" and host not in LOOPBACK:
        raise ConfigError("the RPC endpoint must be https (plain http only to loopback)")
    if parts.username or parts.password:
        raise ConfigError("the RPC endpoint must not carry credentials")
    if parts.query or parts.fragment or "?" in raw or "#" in raw:
        raise ConfigError(
            "the RPC endpoint must be bare: no query string and no fragment "
            "(a key goes in an environment variable, named with --api-key-env)"
        )
    shown = f"[{host}]" if ":" in host else host
    origin = f"{parts.scheme}://{shown}" + (f":{port}" if port else "")
    return origin + parts.path.rstrip("/"), origin


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    """A `Location` is a host nobody wrote down; it is not followed.

    The same rule the indexer's credentialed clients keep. Followed, the
    answer to "who can sign" would come from wherever the endpoint pointed,
    and be believed. The 3xx surfaces as an HTTP error instead.
    """

    def redirect_request(self, *args, **kwargs):
        return None


class Rpc:
    """JSON-RPC over urllib: paced, retried, and never a URL in an error.

    The key, when there is one, is appended as `/?api-key=` the way the
    indexer's own clients do it. It then lives in `self._url` and nowhere else:
    every error is built from the method name and the status, and remote text
    is masked before it is repeated.
    """

    RETRY_HTTP = (408, 425, 429, 500, 502, 503, 504)
    # Rate limited, node behind, minimum context slot not reached yet,
    # internal error: all of them "ask again", none of them an answer.
    RETRY_RPC = (429, -32005, -32016, -32603)

    def __init__(self, endpoint: str, api_key: str = "", rps: float = 3.0,
                 attempts: int = 8, timeout: float = 60.0):
        self._url = endpoint + ("/?api-key=" + api_key if api_key else "")
        self._key = api_key
        self._interval = 1.0 / rps
        self._attempts = attempts
        self._timeout = timeout
        self._last = 0.0
        handlers = [_NoRedirect]
        if urlsplit(endpoint).hostname in LOOPBACK:
            # A proxy has no business between this process and its own machine.
            # An ambient `http_proxy` would otherwise be handed the request,
            # in the clear, on the one kind of endpoint plain http is allowed to.
            handlers.append(urllib.request.ProxyHandler({}))
        self._opener = urllib.request.build_opener(*handlers)
        self.calls = 0
        # Every read asks for at least the newest slot any earlier read saw, so
        # the run never steps back in time: what one call found, the next one
        # cannot be answered from before. A node that is a slot or two short
        # says so, and is asked again.
        self.first_slot = None
        self.last_slot = None

    def _mask(self, text: object) -> str:
        """Remote text, fit to repeat: the key taken out first, then cut short.

        In that order: cut first, a key that straddles the cut leaves its first
        half behind. And only ever a string. Anything else would have to be
        turned into one first, and `str()` of a list escapes what is inside it,
        so a key with a backslash in it would no longer be found.
        """
        if not isinstance(text, str):
            return "(not text)"
        if self._key:
            text = text.replace(self._key, "***")
        return text[:300]

    def _said(self, error: urllib.error.HTTPError) -> str:
        """What a refusing endpoint said, when it said it as JSON-RPC.

        A free tier that caps `getMultipleAccounts` at ten keys answers 403
        with the reason in the body, and "HTTP 403" alone reads like a bad key.
        """
        try:
            return " — " + self._mask(json.loads(error.read(4096))["error"]["message"])
        except (OSError, ValueError, KeyError, TypeError):
            return ""

    def call(self, method: str, params: list):
        body = json.dumps(
            {"jsonrpc": "2.0", "id": 1, "method": method, "params": params}
        ).encode()
        problem = "no attempt made"
        pause, behind = None, 0
        for attempt in range(self._attempts):
            if attempt:
                time.sleep(pause if pause is not None else min(30.0, 1.5**attempt) + random.random())
            pause = None
            wait = self._last + self._interval - time.monotonic()
            if wait > 0:
                time.sleep(wait)
            self._last = time.monotonic()
            self.calls += 1
            request = urllib.request.Request(
                self._url,
                data=body,
                headers={"Content-Type": "application/json", "User-Agent": USER_AGENT},
            )
            try:
                with self._opener.open(request, timeout=self._timeout) as response:
                    payload = json.loads(response.read())
            except urllib.error.HTTPError as error:
                problem = f"HTTP {error.code}"
                if error.code in self.RETRY_HTTP:
                    continue
                raise RpcError(f"{method}: {problem}{self._said(error)}") from None
            except (OSError, http.client.HTTPException, ValueError) as error:
                # A refused connection, a timeout, a body cut short, a reply
                # that is not JSON. Only the kind of failure is kept: the text
                # of some of these names the host, and none of it is needed.
                reason = getattr(error, "reason", None)
                problem = type(reason if isinstance(reason, Exception) else error).__name__
                continue
            if not isinstance(payload, dict):
                problem = "a response that is not a JSON-RPC object"
                continue
            error = payload.get("error")
            if error is not None:
                code = error.get("code") if isinstance(error, dict) else None
                text = error.get("message") if isinstance(error, dict) else error
                # Digits only, so `str()` is exact and a key made of digits is still found.
                number = self._mask(str(code)) if isinstance(code, int) and not isinstance(code, bool) else "?"
                problem = f"error {number}: {self._mask(text)}"
                if code in self.RETRY_RPC:
                    if code == -32016:
                        # Not overloaded, only a slot or two short of one this
                        # run has already seen, and usually there within a
                        # second. Three quick tries; a node that is still
                        # behind after that gets the ordinary backoff, or the
                        # attempts would all be spent before it catches up.
                        behind += 1
                        pause = 0.5 if behind <= 3 else None
                    continue
                raise RpcError(f"{method}: {problem}")
            if "result" not in payload:
                problem = "a response without a result"
                continue
            return payload["result"]
        raise RpcError(f"{method}: gave up after {self._attempts} attempts ({problem})")

    def _read_config(self) -> dict:
        config = {"encoding": "base64", "commitment": COMMITMENT}
        if self.last_slot is not None:
            config["minContextSlot"] = self.last_slot
        return config

    def _note(self, result, floor) -> list:
        """The value of a reply, once its slot is known to be no older than `floor`."""
        if not isinstance(result, dict) or not isinstance(result.get("value"), list):
            raise RpcError("the endpoint answered without a context and a value")
        context = result.get("context")
        slot = context.get("slot") if isinstance(context, dict) else None
        if not isinstance(slot, int) or isinstance(slot, bool):
            raise RpcError("the endpoint answered without a context slot")
        if floor is not None and slot < floor:
            # It was sent `minContextSlot`. An endpoint that answers from before
            # it is not honouring the request, and the answer could be from
            # before something an earlier read already found.
            raise RpcError("the endpoint answered from before the slot it was asked not to go below")
        if self.first_slot is None:
            self.first_slot = slot
        self.last_slot = max(self.last_slot or slot, slot)
        return result["value"]

    def accounts(self, keys: list) -> list:
        """`getMultipleAccounts`: one entry per key, `None` where nothing is."""
        config = self._read_config()
        value = self._note(self.call("getMultipleAccounts", [keys, config]), config.get("minContextSlot"))
        if len(value) != len(keys):
            raise RpcError("getMultipleAccounts answered for a different number of keys")
        return [_account(entry) for entry in value]

    def program_accounts(self, program: str, filters: list, data_slice: tuple = None) -> list:
        """`getProgramAccounts` with filters: `(address, account)` pairs.

        `data_slice` is `(offset, length)`: only those bytes of each account
        come back, which is what keeps fifteen thousand of them one response.
        """
        config = dict(self._read_config(), withContext=True, filters=filters)
        if data_slice is not None:
            config["dataSlice"] = {"offset": data_slice[0], "length": data_slice[1]}
        value = self._note(self.call("getProgramAccounts", [program, config]), config.get("minContextSlot"))
        try:
            pairs = [(entry["pubkey"], _account(entry["account"])) for entry in value]
        except (KeyError, TypeError):
            raise RpcError("getProgramAccounts answered in an unexpected shape") from None
        if not all(isinstance(address, str) and account is not None for address, account in pairs):
            raise RpcError("getProgramAccounts answered in an unexpected shape")
        if any(account["owner"] != program for _, account in pairs):
            # The method returns accounts the program owns. One that it does
            # not own is not an answer to the question that was asked.
            raise RpcError("getProgramAccounts returned an account the program does not own")
        return pairs


def _account(entry) -> dict:
    """An account as the endpoint returned it, or `None` where there is none.

    Strict about the shape, because a lenient reading turns a broken reply
    into a plausible account: `base64.b64decode` drops characters it does not
    know unless told otherwise, so `"!!!!"` would decode to no data at all,
    which is what a closed account looks like.
    """
    if entry is None:
        return None
    try:
        owner, data = entry["owner"], entry["data"]
        if not isinstance(owner, str) or not isinstance(data, list) or len(data) != 2 or data[1] != "base64":
            raise ValueError("not an owner and base64 data")
        decoded = base64.b64decode(data[0], validate=True)
        if base64.b64encode(decoded).decode("ascii") != data[0]:
            # `validate` checks the alphabet and nothing more: stray padding
            # and loose ends still decode. Only the one canonical spelling of
            # the bytes is taken.
            raise ValueError("not canonical base64")
        return {"owner": owner, "data": decoded}
    except (KeyError, TypeError, ValueError):
        raise RpcError("the endpoint returned an account in an unexpected shape") from None


# --- account layouts -------------------------------------------------------


class Reader:
    """A cursor over account data that refuses to read past the end."""

    def __init__(self, data: bytes, at: int = 0):
        self.data = data
        self.at = at

    def take(self, length: int) -> bytes:
        if length < 0 or self.at + length > len(self.data):
            raise DecodeError("truncated")
        out = self.data[self.at : self.at + length]
        self.at += length
        return out

    def u8(self) -> int:
        return self.take(1)[0]

    def u16(self) -> int:
        return int.from_bytes(self.take(2), "little")

    def u32(self) -> int:
        return int.from_bytes(self.take(4), "little")

    def u64(self) -> int:
        return int.from_bytes(self.take(8), "little")

    def flag(self) -> bool:
        """A borsh bool or Option tag: 0 or 1, and anything else is not one."""
        value = self.u8()
        if value > 1:
            raise DecodeError(f"byte {value} where a 0/1 flag belongs")
        return bool(value)

    def key(self) -> str:
        return b58encode(self.take(32))

    def string(self) -> str:
        return self.take(self.u32()).decode("utf-8", "replace")


# Token Metadata's account keys (`Key` in its state/mod.rs), the two read here.
METADATA_V1 = 4
METADATA_DELEGATE = 12
# A delegate record does not store its role: the role is one of the seeds of
# the record's address. These are the roles as that seed spells them
# (`MetadataDelegateRole`), the first four scoped to the one mint they name.
ITEM_DELEGATE_ROLES = (
    "authority_item_delegate",
    "data_item_delegate",
    "collection_item_delegate",
    "prog_config_item_delegate",
)
COLLECTION_DELEGATE_ROLES = (
    "collection_delegate",
    "data_delegate",
    "programmable_config_delegate",
    "use_delegate",
)
TOKEN_STANDARDS = (
    "NonFungible",
    "FungibleAsset",
    "Fungible",
    "NonFungibleEdition",
    "ProgrammableNonFungible",
    "ProgrammableNonFungibleEdition",
)


def decode_metadata(data: bytes) -> dict:
    """A Token Metadata `Metadata` account, as far as an update is concerned.

    Read the way the program's own `meta_deser_unchecked` reads it, because
    an account the program cannot deserialize is one nobody can update:
    everything through the edition nonce must decode, and `token_standard`,
    `collection` and `uses` — added later, over whatever bytes were there —
    count together or not at all.
    """
    reader = Reader(data)
    key = reader.u8()
    if key != METADATA_V1:
        raise DecodeError(f"account key {key} is not a MetadataV1")
    out = {"update_authority": reader.key(), "mint": reader.key()}
    # 2021-era accounts pad name, symbol and uri with NULs to a fixed width.
    for field in ("name", "symbol", "uri"):
        out[field] = reader.string().rstrip("\0")
    out["seller_fee_basis_points"] = reader.u16()
    out["creators"] = None
    if reader.flag():
        count = reader.u32()
        if count > 5:
            raise DecodeError(f"{count} creators (the program allows 5)")
        out["creators"] = [
            {"address": reader.key(), "verified": reader.flag(), "share": reader.u8()}
            for _ in range(count)
        ]
    out["primary_sale_happened"] = reader.flag()
    out["is_mutable"] = reader.flag()
    if reader.flag():
        reader.u8()  # edition nonce
    out["token_standard"] = None
    out["collection"] = None
    try:
        standard = None
        if reader.flag():
            standard = reader.u8()
            if standard >= len(TOKEN_STANDARDS):
                raise DecodeError("unknown token standard")
        collection = None
        if reader.flag():
            collection = {"verified": reader.flag(), "key": reader.key()}
        if reader.flag():  # uses: method, remaining, total
            if reader.u8() > 2:
                raise DecodeError("unknown use method")
            reader.take(16)
        out["token_standard"] = None if standard is None else TOKEN_STANDARDS[standard]
        out["collection"] = collection
    except DecodeError:
        pass
    return out


def decode_mint(data: bytes) -> dict:
    """An SPL Token mint: the supply is what says whether an NFT still exists."""
    if len(data) < 82:
        raise DecodeError("too short for a token mint")
    return {
        "supply": int.from_bytes(data[36:44], "little"),
        "decimals": data[44],
        "initialized": data[45] == 1,
    }


# Metaplex Core, from programs/mpl-core/src in metaplex-foundation/mpl-core:
# borsh, every enum a one-byte variant index in declaration order, `usize` as
# eight bytes. The lists below are those declarations, in that order.
CORE_ASSET_V1 = 1
CORE_PLUGIN_HEADER_V1 = 3
CORE_PLUGIN_REGISTRY_V1 = 4
CORE_COLLECTION_V1 = 5
CORE_PLUGINS = (
    "Royalties",
    "FreezeDelegate",
    "BurnDelegate",
    "TransferDelegate",
    "UpdateDelegate",
    "PermanentFreezeDelegate",
    "Attributes",
    "PermanentTransferDelegate",
    "PermanentBurnDelegate",
    "Edition",
    "MasterEdition",
    "AddBlocker",
    "ImmutableMetadata",
    "VerifiedCreators",
    "Autograph",
    "BubblegumV2",
    "FreezeExecute",
    "PermanentFreezeExecute",
    "Groups",
)
CORE_EXTERNAL_PLUGINS = (
    "LifecycleHook",
    "Oracle",
    "AppData",
    "LinkedLifecycleHook",
    "LinkedAppData",
    "DataSection",
    "AgentIdentity",
)
CORE_LIFECYCLE_EVENTS = ("Create", "Transfer", "Burn", "Update", "Execute")
CORE_UPDATE_AUTHORITY_COLLECTION = 2


def _core_authority(reader: Reader) -> str:
    """Who may use a plugin: a role, or one address."""
    variant = reader.u8()
    if variant == 3:
        return reader.key()
    if variant > 3:
        raise DecodeError(f"unknown plugin authority {variant}")
    return ("None", "Owner", "UpdateAuthority")[variant]


def _core_plugins(data: bytes, at: int) -> tuple:
    """The plugins behind an asset's or a collection's own fields.

    Returns `(plugins, external)`. A plugin this does not know the layout of is
    still named, with its bytes in hex: the registry says where each one starts
    and the next one (or the registry itself) says where it ends.
    """
    if at == len(data):
        return [], []
    reader = Reader(data, at)
    if reader.u8() != CORE_PLUGIN_HEADER_V1:
        raise DecodeError("no plugin header where the account's own fields end")
    registry_at = reader.u64()
    reader = Reader(data, registry_at)
    if reader.u8() != CORE_PLUGIN_REGISTRY_V1:
        raise DecodeError("the plugin header does not point at a plugin registry")
    records = []
    for _ in range(reader.u32()):
        kind = reader.u8()
        records.append((kind, _core_authority(reader), reader.u64()))
    external, external_at = [], []
    # Everything a plugin can end at: the next plugin of either kind, an
    # adapter's data section, or the registry, which is always the last thing
    # in the account.
    ends = [offset for _, _, offset in records] + [registry_at]
    for _ in range(reader.u32()):
        kind = reader.u8()
        entry = {
            "type": CORE_EXTERNAL_PLUGINS[kind] if kind < len(CORE_EXTERNAL_PLUGINS) else f"external {kind}",
            "authority": _core_authority(reader),
        }
        if reader.flag():
            # Which lifecycle events the adapter is consulted on, each with its
            # flags as stored. Kept whole: a hook that starts weighing in on
            # updates changes what an update depends on, with the same type
            # and the same authority.
            checks = {}
            for _ in range(reader.u32()):
                event = reader.u8()
                label = CORE_LIFECYCLE_EVENTS[event] if event < len(CORE_LIFECYCLE_EVENTS) else f"event {event}"
                checks[label] = reader.u32()
            entry["lifecycle_checks"] = checks
        external_at.append(reader.u64())
        ends.append(external_at[-1])
        if reader.flag():  # where the adapter keeps its data, when it has any
            ends.append(reader.u64())
        if reader.flag():  # and how much of it there is
            reader.u64()
        external.append(entry)

    ends.sort()
    for entry, offset in zip(external, external_at):
        if offset >= registry_at:
            raise DecodeError("an external plugin lies behind the plugin registry")
        # The adapter as it is stored, up to whatever comes next: for an
        # Oracle, which account answers and at what offset. Two Oracles that
        # read different accounts are the same type under the same authority
        # with the same checks. Its data section starts at a boundary of its
        # own, so what an application writes there is not part of this.
        entry["config"] = data[offset : next(end for end in ends if end > offset)].hex()
    plugins = []
    for kind, authority, offset in records:
        if offset >= registry_at:
            raise DecodeError("a plugin lies behind the plugin registry")
        # Strictly further on: an adapter with an empty data section points at
        # the very byte the next plugin starts on, and that is not an end.
        end = next(end for end in ends if end > offset)
        body = Reader(data[:end], offset)
        if body.u8() != kind:
            raise DecodeError("a plugin is not of the type its registry record names")
        plugin = {
            "type": CORE_PLUGINS[kind] if kind < len(CORE_PLUGINS) else f"plugin {kind}",
            "authority": authority,
        }
        if plugin["type"] == "Royalties":
            plugin["basis_points"] = body.u16()
            plugin["creators"] = [
                {"address": body.key(), "percentage": body.u8()} for _ in range(body.u32())
            ]
            rule = body.u8()
            if rule > 2:
                raise DecodeError(f"unknown royalties rule set {rule}")
            plugin["rule_set"] = ("None", "ProgramAllowList", "ProgramDenyList")[rule]
            if rule:
                plugin["rule_set_programs"] = [body.key() for _ in range(body.u32())]
        elif plugin["type"] == "UpdateDelegate":
            plugin["additional_delegates"] = [body.key() for _ in range(body.u32())]
        elif body.at < end:
            plugin["data"] = data[body.at : end].hex()
        plugins.append(plugin)
    return plugins, external


def consulted_on_updates(external: list, what: str) -> list:
    """The adapters that have a say when metadata is updated, as problems.

    An Oracle or a lifecycle hook registered for `Update` is asked before the
    update goes through. The update authority's signature is then not all an
    update depends on, which is what a clean result claims.
    """
    return [
        f"{plugin['type']} adapter is consulted on {what} (flags {plugin['lifecycle_checks']['Update']})"
        for plugin in external
        if "Update" in plugin.get("lifecycle_checks", {})
    ]


def other_signers(plugin: dict) -> list:
    """Who an UpdateDelegate plugin lets sign besides the update authority.

    The plugin's own authority when that is an address or the owner, and every
    additional delegate. A plugin the update authority manages, with no
    additional delegate, grants nothing to anyone else.
    """
    authority = plugin["authority"]
    own = [] if authority in ("None", "UpdateAuthority") else [
        "the owner" if authority == "Owner" else authority
    ]
    return own + plugin["additional_delegates"]


def decode_core_collection(data: bytes) -> dict:
    reader = Reader(data)
    key = reader.u8()
    if key != CORE_COLLECTION_V1:
        raise DecodeError(f"account key {key} is not a CollectionV1")
    out = {
        "update_authority": reader.key(),
        "name": reader.string(),
        "uri": reader.string(),
        "num_minted": reader.u32(),
        "current_size": reader.u32(),
    }
    out["plugins"], out["external_plugins"] = _core_plugins(data, reader.at)
    return out


def decode_core_asset(data: bytes) -> dict:
    reader = Reader(data)
    key = reader.u8()
    if key != CORE_ASSET_V1:
        raise DecodeError(f"account key {key} is not an AssetV1")
    out = {"owner": reader.key()}
    variant = reader.u8()
    if variant > 2:
        raise DecodeError(f"unknown update authority type {variant}")
    out["update_authority_type"] = ("None", "Address", "Collection")[variant]
    out["update_authority"] = reader.key() if variant else None
    out["name"] = reader.string()
    out["uri"] = reader.string()
    if reader.flag():
        reader.u64()  # seq
    out["plugins"], out["external_plugins"] = _core_plugins(data, reader.at)
    return out


# --- the check -------------------------------------------------------------


def host_of(uri: str) -> str:
    try:
        return urlsplit(uri).hostname or "(none)"
    except ValueError:
        return "(unparseable)"


def _counted(counter: Counter) -> dict:
    """A histogram, most common first, ties in a stable order."""
    return {key: count for key, count in sorted(counter.items(), key=lambda kv: (-kv[1], kv[0]))}


def classify(mint: str, expected: str, programs: dict, mint_account, metadata_account) -> dict:
    """One NFT's verdict from its two accounts, both read at the same slot.

    `state` is `live`, `burned` or `unknown`; `problems` is empty unless a live
    NFT cannot be updated by the expected key, or an account is not what its
    address promises. A burned NFT is never a problem — there is nothing left
    to update — whatever its leftover metadata account says.
    """
    out = {"mint": mint, "state": "unknown", "problems": [], "metadata": None,
           "metadata_account": False}
    if mint_account is None:
        out["problems"].append("no mint account")
        return out
    if mint_account["owner"] != programs["spl_token"]:
        out["problems"].append(f"mint account owned by {mint_account['owner']}")
        return out
    try:
        token = decode_mint(mint_account["data"])
    except DecodeError as error:
        out["problems"].append(f"mint account: {error}")
        return out
    if not token["initialized"] or token["decimals"] != 0 or token["supply"] > 1:
        out["problems"].append(
            f"not an NFT mint (supply {token['supply']}, decimals {token['decimals']})"
        )
        return out
    out["state"] = "live" if token["supply"] == 1 else "burned"

    # Burning through Token Metadata closes the metadata account; some program
    # versions left a one-byte shell behind instead. Both mean "none".
    present = metadata_account is not None and len(metadata_account["data"]) > 1
    out["metadata_account"] = present
    if present and metadata_account["owner"] != programs["token_metadata"]:
        if out["state"] == "live":
            out["problems"].append(f"metadata account owned by {metadata_account['owner']}")
        return out
    if present:
        try:
            metadata = decode_metadata(metadata_account["data"])
            if metadata["mint"] != mint:
                raise DecodeError("it names another mint")
            out["metadata"] = metadata
        except DecodeError as error:
            if out["state"] == "live":
                out["problems"].append(f"metadata account: {error}")
            return out
    if out["state"] != "live":
        return out
    if out["metadata"] is None:
        out["problems"].append("live, but it has no metadata account")
        return out
    if out["metadata"]["update_authority"] != expected:
        out["problems"].append("update authority is not the registry's")
    if not out["metadata"]["is_mutable"]:
        out["problems"].append("immutable")
    return out


def checkable(collection: dict) -> bool:
    """Whether a Token Metadata entry says enough to be checked at all."""
    return "update_authority" in collection and "mints" in collection


def check_token_metadata(rpc: Rpc, collection: dict, listed: dict, programs: dict) -> dict:
    """`listed` is the collection's mint list as `load_mints` returned it."""
    slug = collection["slug"]
    report = {"standard": "token_metadata"}
    if not checkable(collection):
        report["skipped"] = "the registry states no update_authority or no mint list to check"
        return report
    expected = collection["update_authority"]
    mints = listed["mints"]
    program = b58decode(programs["token_metadata"])
    metadata = [b58encode(metadata_address(b58decode(mint), program)) for mint in mints]

    counts = Counter()
    authorities, hosts, standards, memberships, creators, fees = (Counter() for _ in range(6))
    exceptions = []
    for start in range(0, len(mints), NFTS_PER_CALL):
        chunk = mints[start : start + NFTS_PER_CALL]
        accounts = rpc.accounts(chunk + metadata[start : start + len(chunk)])
        for index, mint in enumerate(chunk):
            verdict = classify(
                mint, expected, programs, accounts[index], accounts[len(chunk) + index]
            )
            data = verdict["metadata"]
            counts[verdict["state"]] += 1
            if data and data["update_authority"] == expected:
                counts["answers to the expected authority"] += 1
            if verdict["state"] == "burned":
                counts["burned, metadata account left open" if verdict["metadata_account"]
                       else "burned, metadata account closed"] += 1
            if verdict["state"] == "live" and data:
                authorities[data["update_authority"]] += 1
                counts["mutable" if data["is_mutable"] else "immutable"] += 1
                hosts[host_of(data["uri"])] += 1
                standards[data["token_standard"] or "(not set)"] += 1
                membership = data["collection"]
                memberships[
                    "(not set)" if membership is None
                    else f"{membership['key']} ({'verified' if membership['verified'] else 'unverified'})"
                ] += 1
                creators[
                    ", ".join(
                        f"{c['address']} {c['share']}%{' verified' if c['verified'] else ''}"
                        for c in data["creators"] or []
                    ) or "(none)"
                ] += 1
                fees[str(data["seller_fee_basis_points"])] += 1
            if verdict["problems"]:
                exception = {"mint": mint, "problems": verdict["problems"]}
                if data:
                    exception["update_authority"] = data["update_authority"]
                    exception["is_mutable"] = data["is_mutable"]
                exceptions.append(exception)
        done = start + len(chunk)
        if done == len(mints) or (start // NFTS_PER_CALL) % 20 == 19:
            progress(f"{slug}: {done} of {len(mints)} mints")

    report.update(
        expected_update_authority=expected,
        mints={"file": listed["file"], "sha256": listed["sha256"], "count": len(mints)},
        live=counts["live"],
        burned=counts["burned"],
        burned_metadata_closed=counts["burned, metadata account closed"],
        burned_metadata_left_open=counts["burned, metadata account left open"],
        unknown=counts["unknown"],
        # Live or burned: every listed mint whose metadata account still exists
        # under the expected key. The reverse query must find exactly these.
        metadata_under_expected_authority=counts["answers to the expected authority"],
        live_update_authorities=_counted(authorities),
        live_mutable=counts["mutable"],
        live_immutable=counts["immutable"],
        exceptions=sorted(exceptions, key=lambda e: e["mint"]),
        # What an update will meet, not part of who can sign it.
        context={
            "uri_hosts": _counted(hosts),
            "token_standards": _counted(standards),
            "collections": _counted(memberships),
            "creators": _counted(creators),
            "seller_fee_basis_points": _counted(fees),
        },
    )
    return report


def check_core(rpc: Rpc, collection: dict) -> dict:
    report = {"standard": "core"}
    if "address" not in collection or "program" not in collection:
        report["skipped"] = "the registry names no address or no program for it"
        return report
    address, program = collection["address"], collection["program"]
    report.update(address=address, program=program)
    exceptions = []

    def finish() -> dict:
        report["exceptions"] = exceptions
        return report

    account = rpc.accounts([address])[0]
    if account is None or account["owner"] != program:
        exceptions.append({
            "address": address,
            "problems": ["no such account" if account is None
                         else f"owned by {account['owner']}, not the registry's program"],
        })
        return finish()
    try:
        decoded = decode_core_collection(account["data"])
    except DecodeError as error:
        exceptions.append({"address": address, "problems": [f"collection account: {error}"]})
        return finish()
    report.update(
        update_authority=decoded["update_authority"],
        name=decoded["name"],
        uri=decoded["uri"],
        num_minted=decoded["num_minted"],
        current_size=decoded["current_size"],
        plugins=decoded["plugins"],
        external_plugins=decoded["external_plugins"],
    )
    problems = []
    if "update_authority" in collection:
        # The registry has no such field for a Core collection today. If an
        # entry states one anyway, it is checked, not carried along unread.
        report["expected_update_authority"] = collection["update_authority"]
        if collection["update_authority"] != decoded["update_authority"]:
            problems.append("root update authority is not the registry's")
    problems += consulted_on_updates(decoded["external_plugins"], "every update in the collection")
    for plugin in decoded["plugins"]:
        if plugin["type"] == "ImmutableMetadata":
            problems.append("ImmutableMetadata plugin: the collection's name and URI cannot be updated")
        if plugin["type"] == "UpdateDelegate" and other_signers(plugin):
            problems.append(
                "UpdateDelegate plugin: " + ", ".join(other_signers(plugin)) + " can sign for the collection too"
            )

    # Membership of a Core collection *is* the asset's update authority, so the
    # assets are found by that field: key = AssetV1, then `Collection(address)`
    # at byte 33, right behind the owner.
    found = rpc.program_accounts(program, [
        {"memcmp": {"offset": 0, "bytes": b58encode(bytes([CORE_ASSET_V1]))}},
        {"memcmp": {"offset": 33, "bytes": b58encode(
            bytes([CORE_UPDATE_AUTHORITY_COLLECTION]) + b58decode(address))}},
    ])
    progress(f"{collection['slug']}: {len(found)} assets")
    plugin_counts, hosts = Counter(), Counter()
    adapters = {}
    for asset_address, asset_account in sorted(found, key=lambda pair: pair[0]):
        try:
            asset = decode_core_asset(asset_account["data"])
        except DecodeError as error:
            exceptions.append({"address": asset_address, "problems": [f"asset account: {error}"]})
            continue
        if asset["update_authority_type"] != "Collection" or asset["update_authority"] != address:
            # `Address(c)` decodes to the same address as `Collection(c)`, and
            # is not a member of anything.
            raise RpcError("getProgramAccounts returned an account its filters exclude")
        hosts[host_of(asset["uri"])] += 1
        own = []
        for plugin in asset["plugins"]:
            plugin_counts[plugin["type"]] += 1
            if plugin["type"] == "ImmutableMetadata":
                own.append("ImmutableMetadata plugin: its name and URI cannot be updated")
            if plugin["type"] == "UpdateDelegate" and other_signers(plugin):
                own.append(
                    "UpdateDelegate plugin of its own: " + ", ".join(other_signers(plugin)) + " can update it"
                )
        for plugin in asset["external_plugins"]:
            plugin_counts[plugin["type"]] += 1
        if asset["external_plugins"]:
            adapters[asset_address] = asset["external_plugins"]
        own += consulted_on_updates(asset["external_plugins"], "its updates")
        if own:
            exceptions.append({"address": asset_address, "problems": own})
    if len(found) != decoded["current_size"]:
        problems.append(
            f"{len(found)} assets name the collection, but its current_size is {decoded['current_size']}"
        )
    if problems:
        exceptions.insert(0, {"address": address, "problems": problems})
    report["assets"] = {
        "found": len(found),
        "plugins": _counted(plugin_counts),
        # By address, for the assets that have any: the counts above cannot
        # show one asset's adapter changing what it checks.
        "external_plugins": adapters,
        "uri_hosts": _counted(hosts),
    }
    return finish()


def delegate_role(record: str, mint: bytes, delegate: bytes, authority: bytes, program: bytes) -> str:
    """The role a delegate record was made for, told from the record's address."""
    for role in ITEM_DELEGATE_ROLES + COLLECTION_DELEGATE_ROLES:
        seeds = [b"metadata", program, mint, role.encode(), authority, delegate]
        if b58encode(find_program_address(seeds, program)[0]) == record:
            return role
    return "unknown"


def item_records_in_force(rpc: Rpc, programs: dict, authority: str, records: list) -> dict:
    """For delegate records made for one mint: record address -> does it still count.

    Each record is read again in the same call as its mint's metadata account,
    so the two are seen at one slot, like an NFT's mint and metadata are, and
    at a slot no older than the query that found the record. Judged against
    the earlier list of what answers to the key instead, a mint that changed
    hands between the two reads would be classified wrongly, in either
    direction, and nothing would show it.

    The answer is `True`, `False`, or a sentence saying why it could not be
    had. "No" is only ever a metadata account that is gone, or a sound one
    that names another authority; an account that cannot be read is not a no.
    Gone means exactly three things: no account, an empty account the System
    program owns (lamports sent to a closed address), or the single zero byte
    a burn leaves behind. A record that is itself gone by this read has been
    revoked and is left out; one that is still there with other bytes is not
    the record that was found, and is not judged at all.
    """
    program = b58decode(programs["token_metadata"])
    in_force = {}
    for start in range(0, len(records), NFTS_PER_CALL):
        chunk = records[start : start + NFTS_PER_CALL]
        accounts = rpc.accounts(
            [address for address, _, _ in chunk]
            + [b58encode(metadata_address(b58decode(mint), program)) for _, _, mint in chunk]
        )
        for index, (address, data, mint) in enumerate(chunk):
            record, metadata = accounts[index], accounts[len(chunk) + index]
            if record is None or record["owner"] != programs["token_metadata"]:
                continue
            if record["data"] != data:
                in_force[address] = "the record changed between the two reads"
            elif metadata is None or (metadata["owner"] == SYSTEM_PROGRAM and not metadata["data"]):
                in_force[address] = False
            elif metadata["owner"] != programs["token_metadata"]:
                in_force[address] = f"its metadata account is owned by {metadata['owner']}"
            elif metadata["data"] == b"\0":
                in_force[address] = False
            else:
                try:
                    decoded = decode_metadata(metadata["data"])
                    if decoded["mint"] != mint:
                        raise DecodeError("it names another mint")
                    in_force[address] = decoded["update_authority"] == authority
                except DecodeError as error:
                    in_force[address] = f"its metadata account does not decode ({error})"
    return in_force


def check_authority(rpc: Rpc, programs: dict, authority: str, lists: dict, read: dict) -> dict:
    """Everything on chain that answers to one update authority.

    The per-mint read starts from the registry, so it can only ever confirm
    what the registry already lists. This starts from the key instead and asks
    the Token Metadata program two things: every metadata account that names it
    as update authority, and every delegate record created under it.

    `lists` is every mint list in the registry, by slug; `read` is, for each
    collection just checked against this key, how many of its metadata accounts
    the per-mint read found under it. Both directions must agree on that
    number, and what the program returns beyond the lists is `unlisted`: not an
    exception — nothing is wrong with a mint for being unknown here — but it is
    recorded, so a new one shows up as a change.
    """
    program = programs["token_metadata"]
    report = {"collections": sorted(read)}
    exceptions = []
    # A metadata account begins with its key byte and its update authority;
    # the mint is the 32 bytes after them, and is all that is asked for.
    found = rpc.program_accounts(
        program,
        [{"memcmp": {"offset": 0, "bytes": b58encode(bytes([METADATA_V1]) + b58decode(authority))}}],
        data_slice=(33, 32),
    )
    if any(len(account["data"]) != 32 for _, account in found):
        raise RpcError("getProgramAccounts did not honour the data slice")
    mints = {b58encode(account["data"]) for _, account in found}
    everything = set().union(*lists.values()) if lists else set()
    report["metadata_accounts"] = len(mints)
    report["in_the_mint_lists"] = len(mints & everything)
    report["unlisted"] = sorted(mints - everything)
    for slug, count in sorted(read.items()):
        reverse = len(mints & lists[slug])
        if reverse != count:
            exceptions.append({"address": authority, "problems": [
                f"{slug}: read one by one, {count} metadata accounts answer to it; asked for "
                f"them all at once, the program returns {reverse} (a burn between the two "
                "reads does this — run the check again)"
            ]})

    # key, bump, mint, delegate, update authority: 98 bytes, and the role in the
    # record's address. Whether a record still lets its delegate sign depends
    # on that role, because the program looks a record up by the update
    # authority of the *item being updated*:
    #
    #   * a record for one mint counts while that mint answers to this key.
    #     Left behind by a mint that has since moved to another authority, it
    #     lets nobody sign. That is settled by `item_records_in_force`, from one
    #     read of the record and the mint together;
    #   * a record for a collection is looked up with the collection's mint and
    #     the item's authority. Where the collection NFT itself has gone makes
    #     no difference, so it counts for as long as anything answers to this
    #     key. So does a record whose role cannot be told from its address.
    records = rpc.program_accounts(program, [
        {"memcmp": {"offset": 0, "bytes": b58encode(bytes([METADATA_DELEGATE]))}},
        {"memcmp": {"offset": 66, "bytes": authority}},
    ])
    found_records = []
    for address, account in sorted(records, key=lambda pair: pair[0]):
        data = account["data"]
        if len(data) < 98 or data[0] != METADATA_DELEGATE or b58encode(data[66:98]) != authority:
            raise RpcError("getProgramAccounts returned an account its filters exclude")
        role = delegate_role(address, data[2:34], data[34:66], b58decode(authority), b58decode(program))
        found_records.append((address, data, b58encode(data[2:34]), b58encode(data[34:66]), role))
    in_force = item_records_in_force(rpc, programs, authority, [
        (address, data, mint) for address, data, mint, _, role in found_records if role in ITEM_DELEGATE_ROLES
    ])
    report["delegate_records"] = []
    for address, _, mint, delegate, role in found_records:
        if role in ITEM_DELEGATE_ROLES:
            if address not in in_force:
                continue  # revoked while it was being read: no longer a record
            active = in_force[address]
        else:
            active = bool(mints)
        unknown = active if isinstance(active, str) else None
        record = {
            "record": address, "mint": mint, "delegate": delegate, "role": role,
            "active": None if unknown else active,
        }
        report["delegate_records"].append(record)
        if unknown:
            # Not a yes, and not allowed to pass for a no.
            exceptions.append({"address": address, "problems": [
                f"{role} record: whether {delegate} can sign for {mint} could not be established: {unknown}"
            ]})
        elif active:
            exceptions.append({"address": address, "problems": [
                f"{role} record: {delegate} can sign for {mint} too" if role in ITEM_DELEGATE_ROLES
                else f"{role} record: {delegate} can sign, through collection {mint}, "
                "for mints that answer to this key"
            ]})
    report["exceptions"] = exceptions
    progress(f"{authority}: {len(mints)} metadata accounts, {len(records)} delegate records")
    return report


def run_check(rpc: Rpc, cluster: str, registry: dict, programs: dict, only: str = None) -> dict:
    genesis = rpc.call("getGenesisHash", [])
    if genesis != GENESIS[cluster]:
        raise RpcError(
            f"the endpoint does not serve {cluster}: its genesis hash is not that cluster's"
        )
    # Every list, whatever `only` says: "is this mint listed anywhere" is a
    # question about the whole registry.
    lists = {
        c["slug"]: load_mints(registry, c)
        for c in registry["collections"]
        if c["enabled"] and c["standard"] == "token_metadata" and "mints" in c
    }
    collections = {}
    for collection in registry["collections"]:
        slug = collection["slug"]
        if only is not None and slug != only:
            continue
        if not collection["enabled"]:
            if only is not None:
                raise ConfigError(f"{slug} is disabled in the registry")
            continue
        if collection["standard"] == "token_metadata":
            collections[slug] = check_token_metadata(rpc, collection, lists.get(slug), programs)
        elif collection["standard"] == "core":
            collections[slug] = check_core(rpc, collection)
        else:
            collections[slug] = {
                "standard": collection["standard"],
                "skipped": "not a standard this check knows",
            }
    if not collections:
        raise ConfigError(
            f"no collection with slug {only}" if only is not None
            else f"{registry['file']} has no enabled collection to check"
        )
    read: dict = {}
    for slug, collection in collections.items():
        if "metadata_under_expected_authority" in collection:
            read.setdefault(collection["expected_update_authority"], {})[slug] = collection[
                "metadata_under_expected_authority"
            ]
    mint_sets = {slug: set(listed["mints"]) for slug, listed in lists.items()}
    authorities = {
        authority: check_authority(rpc, programs, authority, mint_sets, counts)
        for authority, counts in sorted(read.items())
    }
    return {
        "version": 1,
        "issue": "PIG-182",
        "generated_at": now(),
        "cluster": cluster,
        "genesis_hash": genesis,
        "commitment": COMMITMENT,
        "slots": {"first": rpc.first_slot, "last": rpc.last_slot},
        "inputs": {
            "registry": {"file": registry["file"], "sha256": registry["sha256"]},
            "programs": programs,
        },
        "collections": collections,
        "update_authorities": authorities,
    }


def unclean(report: dict) -> list:
    """Why the answer is not a clean "yes", one line per reason."""
    reasons = []
    for slug, collection in report["collections"].items():
        if "skipped" in collection:
            reasons.append(f"{slug}: not checked — {collection['skipped']}")
        for exception in collection.get("exceptions", []):
            who = exception.get("mint") or exception.get("address")
            reasons.append(f"{slug}: {who}: {'; '.join(exception['problems'])}")
    for authority, entry in report.get("update_authorities", {}).items():
        for exception in entry["exceptions"]:
            reasons.append(f"{authority}: {exception['address']}: {'; '.join(exception['problems'])}")
    return reasons


def facts(report: dict) -> dict:
    """The part of a report that says who can sign, flattened to path -> value.

    Counts are left out on purpose: pigs get burned and migrated every week,
    and none of that changes who holds the pen. What is kept is what an update
    depends on — the expected and the observed authorities, every exception,
    for a Core collection its root authority, plugins and URI, and for each
    update authority whatever it controls beyond the mint lists.
    """
    out = {}
    for slug, collection in report["collections"].items():
        if "skipped" in collection:
            out[f"{slug}: skipped"] = collection["skipped"]
            continue
        for key in ("expected_update_authority", "address", "program", "update_authority", "name", "uri"):
            if key in collection:
                out[f"{slug}: {key}"] = collection[key]
        if "live_update_authorities" in collection:
            out[f"{slug}: update authorities of live mints"] = ", ".join(
                sorted(collection["live_update_authorities"])
            )
        for plugin in collection.get("plugins", []):
            detail = {k: v for k, v in plugin.items() if k != "type"}
            out[f"{slug}: plugin {plugin['type']}"] = json.dumps(detail, sort_keys=True)
        # An account holds one plugin of each type, but any number of adapters
        # of one type, so these are told apart by position.
        for index, plugin in enumerate(collection.get("external_plugins", [])):
            detail = {k: v for k, v in plugin.items() if k != "type"}
            out[f"{slug}: external plugin {index} {plugin['type']}"] = json.dumps(detail, sort_keys=True)
        for address, plugins in collection.get("assets", {}).get("external_plugins", {}).items():
            for index, plugin in enumerate(plugins):
                detail = {k: v for k, v in plugin.items() if k != "type"}
                out[f"{slug}: asset {address} external plugin {index} {plugin['type']}"] = json.dumps(
                    detail, sort_keys=True
                )
        for exception in collection.get("exceptions", []):
            who = exception.get("mint") or exception.get("address")
            detail = {k: v for k, v in exception.items() if k not in ("mint", "address")}
            out[f"{slug}: exception {who}"] = json.dumps(detail, sort_keys=True)
    for authority, entry in report.get("update_authorities", {}).items():
        for mint in entry["unlisted"]:
            out[f"{authority}: metadata account outside the mint lists, {mint}"] = "present"
        for exception in entry["exceptions"]:
            out[f"{authority}: exception {exception['address']}"] = json.dumps(exception["problems"])
    return out


def differences(recorded: dict, observed: dict) -> list:
    """What changed between two reports' facts, one line per fact."""
    before, after = facts(recorded), facts(observed)
    lines = []
    for path in sorted(set(before) | set(after)):
        if before.get(path) == after.get(path):
            continue
        if path not in before:
            lines.append(f"{path}: new — {after[path]}")
        elif path not in after:
            lines.append(f"{path}: gone — was {before[path]}")
        else:
            lines.append(f"{path}: was {before[path]}, is {after[path]}")
    return lines


# --- output ----------------------------------------------------------------


def render(report: dict) -> str:
    slots = report["slots"]
    lines = [
        f"authority check — {report['cluster']} — {report['commitment']}, "
        f"slots {slots['first']}..{slots['last']} — {report['generated_at']}",
        f"registry {report['inputs']['registry']['file']} "
        f"(sha256 {report['inputs']['registry']['sha256'][:12]}…)",
    ]

    def row(label: str, value: object) -> None:
        lines.append(f"  {label:<22} {value}")

    def safe() -> str:
        return "\n".join(visible(line) for line in lines)

    def histogram(label: str, counts: dict) -> None:
        for index, (key, count) in enumerate(counts.items()):
            row(label if index == 0 else "", f"{count:>6}  {key}")

    def problems(exceptions: list) -> None:
        row("exceptions", len(exceptions) or "none")
        for exception in exceptions[:20]:
            who = exception.get("mint") or exception.get("address")
            row("", f"{who}: {'; '.join(exception['problems'])}")
        if len(exceptions) > 20:
            row("", f"… and {len(exceptions) - 20} more, all in the report")

    for slug, c in report["collections"].items():
        lines.append("")
        lines.append(f"{slug} — {c['standard']}")
        if "skipped" in c:
            row("NOT CHECKED", c["skipped"])
            continue
        if c["standard"] == "token_metadata":
            row("registry expects", c["expected_update_authority"])
            row("mints", f"{c['mints']['count']} listed — {c['live']} live, {c['burned']} burned"
                + (f", {c['unknown']} UNKNOWN" if c["unknown"] else ""))
            row("burned", f"{c['burned_metadata_closed']} with the metadata account closed, "
                f"{c['burned_metadata_left_open']} with it left open")
            histogram("update authority", c["live_update_authorities"])
            row("isMutable", f"{c['live_mutable']} true, {c['live_immutable']} false")
            histogram("uri host", c["context"]["uri_hosts"])
            histogram("token standard", c["context"]["token_standards"])
            histogram("collection", c["context"]["collections"])
            histogram("creators", c["context"]["creators"])
            histogram("seller fee (bps)", c["context"]["seller_fee_basis_points"])
        else:
            row("collection", c["address"])
            if "update_authority" in c:
                row("root update authority", c["update_authority"])
                if "expected_update_authority" in c:
                    row("registry expects", c["expected_update_authority"])
                row("name / uri", f"{c['name']} / {c['uri']}")
                row("assets", f"{c['num_minted']} minted, current size {c['current_size']}, "
                    f"{c['assets']['found']} found on chain")
                for plugin in c["plugins"] + c["external_plugins"]:
                    detail = {k: v for k, v in plugin.items() if k not in ("type", "authority")}
                    row("collection plugin", f"{plugin['type']} (authority: {plugin['authority']}) "
                        + json.dumps(detail, sort_keys=True))
                if not any(p["type"] == "UpdateDelegate" for p in c["plugins"]):
                    row("collection plugin", "no UpdateDelegate")
                histogram("asset plugins", c["assets"]["plugins"] or {"(none on any asset)": c["assets"]["found"]})
                histogram("asset uri host", c["assets"]["uri_hosts"])
        problems(c.get("exceptions", []))
    for authority, entry in report.get("update_authorities", {}).items():
        lines.append("")
        lines.append(f"update authority {authority} — asked from the other side")
        row("expected by", ", ".join(entry["collections"]))
        row("metadata accounts", f"{entry['metadata_accounts']} on chain answer to it, "
            f"{entry['in_the_mint_lists']} of them in the registry's mint lists")
        row("outside the lists", len(entry["unlisted"]) or "none")
        for mint in entry["unlisted"][:20]:
            row("", mint)
        if len(entry["unlisted"]) > 20:
            row("", f"… and {len(entry['unlisted']) - 20} more, all in the report")
        records = entry["delegate_records"]
        active = sum(1 for record in records if record["active"])
        row("delegate records", f"{len(records)}, {active} of them still in force" if records else "none")
        for record in records:
            row("", f"{record['role']}: {record['delegate']} for {record['mint']}"
                + {True: "", False: " (not in force)", None: " (NOT ESTABLISHED)"}[record["active"]])
        problems(entry["exceptions"])
    return safe()


def drift(recorded: dict, observed: dict) -> list:
    """Counts that moved since the recorded report. Reported, never a failure."""
    lines = []
    for slug, now_ in observed["collections"].items():
        then = recorded["collections"].get(slug, {})
        for key in ("live", "burned", "num_minted", "current_size"):
            if key in then and key in now_ and then[key] != now_[key]:
                lines.append(f"{slug}: {key} {then[key]} -> {now_[key]}")
    for authority, now_ in observed.get("update_authorities", {}).items():
        then = recorded.get("update_authorities", {}).get(authority, {})
        if "metadata_accounts" in then and then["metadata_accounts"] != now_["metadata_accounts"]:
            lines.append(
                f"{authority}: metadata accounts {then['metadata_accounts']} -> {now_['metadata_accounts']}"
            )
    return lines


def read_report(path: Path, only: str = None) -> dict:
    """The recorded report, or a refusal — never a comparison against half of one.

    A report that cannot be read, or is not one this version wrote, is a check
    that could not be made (exit 2). It must not surface as "who can sign has
    changed" (exit 1), which is a statement about the chain. So it is put
    through the same reading a comparison will give it, here, where a failure
    is still a failure to read.
    """
    name = _relative(path)
    if not path.is_file():
        raise ConfigError(f"{name}: nothing recorded to compare with")
    try:
        report = json.loads(path.read_text(encoding="utf-8"))
        if report["version"] != 1:
            raise ValueError("another version")
        # Every section a comparison reads has to be there, as a table. The
        # comparison itself reads a missing one as empty, which is right for a
        # registry with nothing to say and wrong for a report that lost it: a
        # clean run would then compare equal to a report that records nothing.
        if not all(isinstance(report[section], dict) for section in ("collections", "update_authorities")):
            raise ValueError("a section is not a table")
        if only is not None:
            # One collection was asked about, so one is compared — and with it
            # the update authority it answers to, which is read whole either way.
            report["collections"] = {slug: c for slug, c in report["collections"].items() if slug == only}
            report["update_authorities"] = {
                authority: entry
                for authority, entry in report["update_authorities"].items()
                if only in entry["collections"]
            }
        facts(report), drift(report, report), report["generated_at"]
    except (OSError, ValueError, KeyError, TypeError, AttributeError):
        raise ConfigError(
            f"{name}: not a report this version can compare with (cut short, edited, or older)"
        ) from None
    return report


def write_report(path: Path, report: dict) -> None:
    """Replace the recorded report in one step.

    Written beside it and renamed over it, so there is no moment at which the
    file a comparison reads is half of a report: an interrupted write leaves
    the previous one exactly as it was.
    """
    text = json.dumps(report, indent=2) + "\n"
    try:
        path.parent.mkdir(exist_ok=True)
        handle, name = tempfile.mkstemp(dir=path.parent, prefix=path.name + ".", suffix=".tmp")
        try:
            with os.fdopen(handle, "w", encoding="utf-8") as stream:
                stream.write(text)
            os.replace(name, path)
        except BaseException:
            Path(name).unlink()
            raise
    except OSError as error:
        raise ConfigError(f"{_relative(path)}: could not be written ({type(error).__name__})") from None


def command_check(args: argparse.Namespace) -> int:
    cluster = args.cluster or os.environ.get("SOLANA_CLUSTER", "")
    if cluster not in GENESIS:
        raise ConfigError(
            "name the cluster with --cluster or SOLANA_CLUSTER: " + " | ".join(sorted(GENESIS))
        )
    raw = args.rpc or os.environ.get("SOLANA_RPC_URL", "")
    if not raw:
        raise ConfigError("name the endpoint with --rpc or SOLANA_RPC_URL; none is ever assumed")
    endpoint, origin = parse_endpoint(raw)
    key = ""
    if args.api_key_env:
        key = os.environ.get(args.api_key_env, "")
        if not key:
            raise ConfigError(f"--api-key-env names {args.api_key_env}, which is not set")
    if key and not endpoint.startswith("https://"):
        raise ConfigError("a key is only ever sent over https, and this endpoint is plain http")
    if args.write and args.slug:
        raise ConfigError("--write records the whole registry; it cannot be combined with --slug")
    if args.write and args.expect_unchanged:
        # Together they would overwrite the report and then compare against
        # it: a change would fail once, and pass on the very next run.
        raise ConfigError(
            "--write replaces the recorded report and --expect-unchanged compares with it: "
            "use one or the other"
        )
    if args.rps <= 0:
        raise ConfigError("--rps must be positive")

    registry = load_registry(args.registry or CONFIG / cluster / "collections.toml", cluster)
    programs = load_programs(args.programs)
    recorded_path = REPORTS / f"{cluster}.json"
    recorded = read_report(recorded_path, args.slug) if args.expect_unchanged else None

    progress(f"{cluster} via {origin}{' with a key' if key else ''}, {args.rps:g} requests/s")
    rpc = Rpc(endpoint, key, args.rps)
    report = run_check(rpc, cluster, registry, programs, args.slug)
    progress(f"{rpc.calls} RPC calls")
    for line in render(report).split("\n"):
        emit(line)
    emit()

    if args.write:
        write_report(recorded_path, report)
        emit(f"wrote {_relative(recorded_path)}")

    if recorded is not None:
        for line in drift(recorded, report):
            emit(f"moved since {recorded['generated_at']}: {line}")
        changed = differences(recorded, report)
        if changed:
            emit(f"CHANGED since {recorded['generated_at']} ({_relative(recorded_path)}):")
            for line in changed:
                emit(f"  {line}")
            return 1
        emit(f"who can sign is unchanged since {recorded['generated_at']}")
        return 0

    reasons = unclean(report)
    if reasons:
        emit(f"NOT CLEAN: {len(reasons)} exception(s)")
        return 1
    emit("clean: every live mint and asset answers to the authority recorded above, and to no other")
    return 0


def main(argv: list = None) -> int:
    parser = argparse.ArgumentParser(
        description="Who can sign metadata updates for each collection (PIG-182).",
    )
    commands = parser.add_subparsers(dest="command", required=True)
    check = commands.add_parser(
        "check",
        help="read every collection's authority from the chain",
        description="Exit 0 when clean (or unchanged), 1 on exceptions (or changes), "
        "2 when the check could not be made.",
    )
    check.add_argument("--cluster", help="mainnet-beta | devnet (default: SOLANA_CLUSTER)")
    check.add_argument("--rpc", help="the bare RPC endpoint (default: SOLANA_RPC_URL)")
    check.add_argument(
        "--api-key-env",
        metavar="NAME",
        help="append the value of this environment variable as ?api-key= "
        "(a key is never taken from the command line)",
    )
    check.add_argument("--slug", help="only this collection")
    check.add_argument("--rps", type=float, default=3.0,
                       help="requests per second (default 3: the public RPC allows 4 per method)")
    check.add_argument("--write", action="store_true",
                       help="record the result in reports/<cluster>.json")
    check.add_argument("--expect-unchanged", action="store_true",
                       help="fail when who can sign differs from reports/<cluster>.json")
    check.add_argument("--registry", type=Path,
                       help="a registry other than config/<cluster>/collections.toml")
    check.add_argument("--programs", type=Path, default=CONFIG / "programs.toml",
                       help="default: config/programs.toml")
    args = parser.parse_args(argv)
    try:
        return command_check(args)
    except (ConfigError, RpcError) as error:
        emit(f"error: {error}", sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
