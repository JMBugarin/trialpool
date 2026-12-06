"""TPL/1 codec tests, driven by the vectors the Go launcher also checks."""

from __future__ import annotations

import contextlib
import dataclasses
import hashlib
import json
import random
import struct
from pathlib import Path
from typing import Any

import pytest

from trialpool import protocol as p

VECTORS = json.loads((Path(__file__).parents[1] / "vectors" / "tpl1.json").read_text())


def bval(v: Any) -> bytes:
    if isinstance(v, str):
        return bytes.fromhex(v)
    return bytes.fromhex(v["repeat"]) * int(v["count"])


def matches(expected: Any, data: bytes) -> bool:
    if isinstance(expected, str):
        return data == bytes.fromhex(expected)
    digest = hashlib.sha256(data).hexdigest()
    return bool(len(data) == expected["len"] and digest == expected["sha256"])


def header_kwargs(fields: dict[str, Any]) -> dict[str, Any]:
    kw: dict[str, Any] = {}
    for key, value in fields.items():
        if key in ("workdir", "cwd", "path"):
            kw[key] = bval(value)
        elif key in ("argv", "env"):
            kw[key] = [bval(x) for x in value]
        elif key == "winsize":
            kw[key] = tuple(value)
        else:
            kw[key] = value
    return kw


def ids(section: str) -> list[str]:
    return [v["name"] for v in VECTORS[section]]


INSTANCE = bytes.fromhex(VECTORS["instance"])


@pytest.mark.parametrize("v", VECTORS["bind"], ids=ids("bind"))
def test_bind_vectors(v: dict[str, Any]) -> None:
    user = None if v["user"] is None else bval(v["user"])
    got = p.encode_bind(p.Mode(v["mode"]), INSTANCE, user=user, no_new_privs=v["no_new_privs"])
    assert got.hex() == v["hex"]


@pytest.mark.parametrize("v", VECTORS["bind_reject_inputs"], ids=ids("bind_reject_inputs"))
def test_bind_rejects(v: dict[str, Any]) -> None:
    instance = bval(v["instance"]) if "instance" in v else INSTANCE
    user = None if v["user"] is None else bval(v["user"])
    with pytest.raises(ValueError):
        p.encode_bind(p.Mode(v["mode"]), instance, user=user, no_new_privs=v["no_new_privs"])


@pytest.mark.parametrize("v", VECTORS["header"], ids=ids("header"))
def test_header_vectors(v: dict[str, Any]) -> None:
    got = p.encode_header(p.Mode(v["mode"]), **header_kwargs(v["fields"]))
    assert matches(v["hex"], got)


@pytest.mark.parametrize("v", VECTORS["header_reject_inputs"], ids=ids("header_reject_inputs"))
def test_header_rejects(v: dict[str, Any]) -> None:
    with pytest.raises(ValueError):
        p.encode_header(p.Mode(v["mode"]), **header_kwargs(v["fields"]))


def test_header_count_limits() -> None:
    p.encode_header(p.Mode.EXEC, workdir=b"/", budget_ms=9, argv=[b"x"] * p.MAX_ARGV)
    with pytest.raises(ValueError):
        p.encode_header(p.Mode.EXEC, workdir=b"/", budget_ms=9, argv=[b"x"] * (p.MAX_ARGV + 1))
    env = [b"E%d=" % i for i in range(p.MAX_ENV)]
    p.encode_header(p.Mode.EXEC, workdir=b"/", budget_ms=9, argv=[b"x"], env=env)
    with pytest.raises(ValueError):
        p.encode_header(p.Mode.EXEC, workdir=b"/", budget_ms=9, argv=[b"x"], env=[*env, b"Z="])
    with pytest.raises(ValueError):
        p.encode_header(p.Mode.EXEC, workdir=b"/", budget_ms=9, argv=[b"x" * (p.MAX_HEADER + 1)])
    with pytest.raises(ValueError):
        p.encode_header(p.Mode.EXEC, workdir=b"/", budget_ms=True, argv=[b"x"])


def decode_all(data: bytes, cuts: list[int]) -> list[p.Frame]:
    dec = p.FrameDecoder()
    frames: list[p.Frame] = []
    start = 0
    for cut in [*cuts, len(data)]:
        frames += dec.feed(data[start:cut])
        start = cut
    dec.finish()
    return frames


@pytest.mark.parametrize("v", VECTORS["launcher_stream"], ids=ids("launcher_stream"))
def test_launcher_stream(v: dict[str, Any]) -> None:
    data = bval(v["hex"])
    want = [p.Frame(f["type"], bval(f["payload"])) for f in v["frames"]]
    assert decode_all(data, []) == want
    assert decode_all(data, list(range(1, len(data)))) == want
    for cut in range(len(data)):
        assert decode_all(data, [cut]) == want
    rng = random.Random(7)
    for _ in range(50):
        cuts = sorted(rng.sample(range(len(data)), min(len(data), 6)))
        assert decode_all(data, cuts) == want


@pytest.mark.parametrize("v", VECTORS["launcher_stream_reject"], ids=ids("launcher_stream_reject"))
def test_launcher_stream_rejects(v: dict[str, Any]) -> None:
    data = bval(v["hex"])
    for cuts in ([], list(range(1, len(data)))):
        with pytest.raises(p.ProtocolError):
            decode_all(data, cuts)


def test_decoder_checks_length_before_buffering() -> None:
    dec = p.FrameDecoder()
    with pytest.raises(p.ProtocolError):
        dec.feed(struct.pack(">BI", p.OUT, p.MAX_DATA + 1))
    dec = p.FrameDecoder()
    assert dec.feed(struct.pack(">BI", p.OUT, p.MAX_DATA)) == []
    assert dec.pending == 5
    assert dec.feed(b"x" * p.MAX_DATA) == [p.Frame(p.OUT, b"x" * p.MAX_DATA)]
    # One chunk holding a bad head and its payload buffers none of the payload,
    # and the decoder stays failed.
    dec = p.FrameDecoder()
    good = struct.pack(">BI", p.OUT, 2) + b"ok"
    with pytest.raises(p.ProtocolError, match="length"):
        dec.feed(good + struct.pack(">BI", p.OUT, p.MAX_DATA + 1) + b"x" * (p.MAX_DATA + 1))
    assert dec.pending == 0
    for later in (good, b""):
        with pytest.raises(p.ProtocolError, match="length"):
            dec.feed(later)
    with pytest.raises(p.ProtocolError, match="length"):
        dec.finish()


def test_hello() -> None:
    for v in VECTORS["hello"]:
        assert p.parse_hello(bval(v["payload"])) == bval(v["instance"])
    for v in VECTORS["hello_reject"]:
        with pytest.raises(p.ProtocolError):
            p.parse_hello(bval(v["payload"]))
    with pytest.raises(p.ProtocolError):
        p.parse_hello(b"\x00\x01" + INSTANCE[:31])


def test_u32_payloads() -> None:
    assert p.parse_u32(struct.pack(">I", 4 << 20), "CREDIT") == 4 << 20
    for bad in (b"", b"\x00\x00\x00", b"\x00\x00\x00\x00", b"\x00" * 5):
        with pytest.raises(p.ProtocolError):
            p.parse_u32(bad, "STARTED")


def test_encode_frame_bounds() -> None:
    assert p.encode_frame(p.END) == b"\x03\x00\x00\x00\x00"
    assert p.encode_frame(p.DATA, b"ab") == b"\x02\x00\x00\x00\x02ab"
    for frame_type, payload in (
        (p.DATA, b""),
        (p.DATA, b"x" * (p.MAX_DATA + 1)),
        (p.CANCEL, b"x"),
        (p.RESIZE, b"\x00\x01\x00"),
        (p.BIND, b"x" * (p.MAX_BIND + 1)),
        (p.HELLO, b""),
        (0x07, b""),
    ):
        with pytest.raises(ValueError):
            p.encode_frame(frame_type, payload)
    assert p.encode_winsize(80, 24) == b"\x00\x50\x00\x18"
    for cols, rows in ((0, 1), (1, 0), (65536, 1)):
        with pytest.raises(ValueError):
            p.encode_winsize(cols, rows)


def as_doc(r: p.Result) -> dict[str, Any]:
    return {
        "v": 1,
        "op": r.op,
        "status": r.status,
        "exit_code": r.exit_code,
        "signal": r.signal,
        "effects": r.effects,
        "error": None if r.error is None else dataclasses.asdict(r.error),
        "cleanup": None if r.cleanup is None else dataclasses.asdict(r.cleanup),
        "probe": None
        if r.probe is None
        else {
            "uid": r.probe.uid,
            "gid": r.probe.gid,
            "groups": list(r.probe.groups),
            "no_new_privs": r.probe.no_new_privs,
            "arch": r.probe.arch,
            "release": r.probe.release,
        },
    }


@pytest.mark.parametrize("v", VECTORS["result"], ids=ids("result"))
def test_result_vectors(v: dict[str, Any]) -> None:
    payload = v["json"].encode("utf-8", "surrogatepass")
    expected = json.loads(v["json"])
    if "release" in v:
        # The decoded value both decoders must give, e.g. U+FFFD for an
        # unpaired surrogate (5.4).
        expected["probe"]["release"] = v["release"]
    assert as_doc(p.decode_result(payload)) == expected


@pytest.mark.parametrize("v", VECTORS["result_reject"], ids=ids("result_reject"))
def test_result_rejects(v: dict[str, Any]) -> None:
    payload = v["json"].encode("utf-8") if "json" in v else bval(v["hex"])
    with pytest.raises(p.ProtocolError):
        p.decode_result(payload)


def test_decoders_only_raise_protocol_errors() -> None:
    rng = random.Random(1)
    seeds = [v["json"].encode() for v in VECTORS["result"] if v["canonical"]]
    for _ in range(3000):
        data = bytearray(rng.choice(seeds))
        for _ in range(rng.randint(1, 4)):
            i = rng.randrange(len(data))
            op = rng.randrange(3)
            if op == 0:
                data[i] = rng.randrange(256)
            elif op == 1:
                del data[i]
            else:
                data.insert(i, rng.choice(b'{}[]",:0123456789-+.eEnultrfas \\'))
        with contextlib.suppress(p.ProtocolError):
            p.decode_result(bytes(data))
    for _ in range(2000):
        blob = bytes(rng.randrange(256) for _ in range(rng.randint(0, 64)))
        dec = p.FrameDecoder()
        with contextlib.suppress(p.ProtocolError):
            dec.feed(blob)
            dec.finish()
