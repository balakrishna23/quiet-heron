"""Drop-in json replacement backed by orjson (3-10x faster).

Mirrors the stdlib json API surface we use: dumps/loads/dump/load, plus
JSONDecodeError. Falls back to stdlib json if orjson is unavailable so
the codebase still imports cleanly on fresh installs.

orjson returns bytes from dumps; this shim .decode()s to keep str-based
callers (open("w"), f.write) working without changes. For pure-bytes
hot paths (chain_trades.jsonl append), use dumps_bytes() directly.
"""
from __future__ import annotations

try:
    import orjson as _oj
    _HAS_ORJSON = True
except ImportError:
    _oj = None
    _HAS_ORJSON = False

import json as _stdlib_json

JSONDecodeError = _stdlib_json.JSONDecodeError

if _HAS_ORJSON:
    _OPT_INDENT = _oj.OPT_INDENT_2
    _OPT_SORT = _oj.OPT_SORT_KEYS
    _OPT_NON_STR_KEYS = _oj.OPT_NON_STR_KEYS

    def _build_opts(indent, sort_keys):
        opts = _OPT_NON_STR_KEYS
        if indent:
            opts |= _OPT_INDENT
        if sort_keys:
            opts |= _OPT_SORT
        return opts

    def dumps(obj, *, indent=None, sort_keys=False, default=None, **_kw) -> str:
        try:
            return _oj.dumps(obj, option=_build_opts(indent, sort_keys), default=default).decode()
        except TypeError:
            return _stdlib_json.dumps(obj, indent=indent, sort_keys=sort_keys, default=default)

    def dumps_bytes(obj, *, indent=None, sort_keys=False, default=None) -> bytes:
        try:
            return _oj.dumps(obj, option=_build_opts(indent, sort_keys), default=default)
        except TypeError:
            return _stdlib_json.dumps(obj, indent=indent, sort_keys=sort_keys, default=default).encode()

    def loads(s):
        if isinstance(s, str):
            s = s.encode()
        return _oj.loads(s)

    def dump(obj, fp, *, indent=None, sort_keys=False, default=None, **_kw) -> None:
        fp.write(dumps(obj, indent=indent, sort_keys=sort_keys, default=default))

    def load(fp):
        return loads(fp.read())

else:
    def dumps(obj, *, indent=None, sort_keys=False, default=None, **kw) -> str:
        return _stdlib_json.dumps(obj, indent=indent, sort_keys=sort_keys, default=default, **kw)

    def dumps_bytes(obj, *, indent=None, sort_keys=False, default=None) -> bytes:
        return _stdlib_json.dumps(obj, indent=indent, sort_keys=sort_keys, default=default).encode()

    def loads(s):
        if isinstance(s, (bytes, bytearray)):
            s = s.decode()
        return _stdlib_json.loads(s)

    def dump(obj, fp, *, indent=None, sort_keys=False, default=None, **kw) -> None:
        _stdlib_json.dump(obj, fp, indent=indent, sort_keys=sort_keys, default=default, **kw)

    def load(fp):
        return _stdlib_json.load(fp)
