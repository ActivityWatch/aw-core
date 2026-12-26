import ipaddress
import logging
import re
import unicodedata
from functools import lru_cache
from typing import Dict, List, Optional, Pattern
from urllib.parse import unquote_to_bytes

import idna

from aw_core.models import Event

logger = logging.getLogger(__name__)

# The fields match aw-server-rust, which parses URLs with the WHATWG URL
# Standard (the `url` crate). For "special" schemes the parsing below follows
# the standard's steps that matter for these fields; other schemes have opaque
# hosts and paths and are split as-is.
_SPECIAL_SCHEMES = {"http", "https", "ws", "wss", "ftp", "file"}
_SCHEME_RE = re.compile(r"([A-Za-z][A-Za-z0-9+.\-]*):(.*)", re.DOTALL)
# Characters a domain may not contain (after percent-decoding)
_FORBIDDEN_HOST = set(" #%/:<>?@[\\]^|") | {chr(c) for c in range(0x20)} | {"\x7f"}
# Stripped from both ends of a URL
_C0_CONTROL_OR_SPACE = "".join(chr(c) for c in range(0x21))
# Characters to percent-encode, from the URL Standard's percent-encode sets:
# always everything outside printable ASCII, plus the listed characters
_C0_ENCODE = re.compile(r"[^\x20-\x7e]+")
_HOST_ENCODE = re.compile(r"[^\x21-\x7e]+")
_PATH_ENCODE = re.compile(r"""(?:[^\x21-\x7e]|["#<>?`{}])+""")
_QUERY_ENCODE = re.compile(r"""(?:[^\x21-\x7e]|["#<>])+""")
_SPECIAL_QUERY_ENCODE = re.compile(r"""(?:[^\x21-\x7e]|["#<>'])+""")


def _percent_encode(text: str, encode: Pattern[str]) -> str:
    return encode.sub(
        lambda m: "".join(f"%{byte:02X}" for byte in m.group().encode("utf-8")), text
    )


def _is_dot(segment: str, dots: str) -> bool:
    return segment.replace("%2e", ".").replace("%2E", ".") == dots


_DRIVE_RE = re.compile(r"[A-Za-z][:|]")


def _normalize_path(
    path: str, file: bool = False, pipe_drive: bool = True, special: bool = True
) -> str:
    """Special-scheme path: "/" separators, dot segments resolved, encoded.
    For file URLs a leading Windows drive letter is kept ("C|" becomes "C:")
    and ".." never removes it."""
    # "\\" is a separator only in special URLs
    segments = (path.replace("\\", "/") if special else path).split("/")[1:]
    out: List[str] = []
    for i, segment in enumerate(segments):
        last = i == len(segments) - 1
        if file and i == 0 and pipe_drive and _DRIVE_RE.fullmatch(segment):
            segment = segment[0] + ":"
        if _is_dot(segment, ".."):
            if out and not (file and len(out) == 1 and _DRIVE_RE.fullmatch(out[0])):
                out.pop()
            if last:
                out.append("")
        elif _is_dot(segment, "."):
            if last:
                out.append("")
        else:
            out.append(segment)
    return "/" + "/".join(_percent_encode(s, _PATH_ENCODE) for s in out)


def _ipv4_number(part: str) -> Optional[int]:
    if part[:2].lower() == "0x":
        digits, base = part[2:], 16
    elif len(part) > 1 and part.startswith("0"):
        digits, base = part[1:], 8
    else:
        digits, base = part, 10
    if digits == "":
        return 0
    try:
        return int(digits, base)
    except ValueError:
        return None


def _parse_ipv4(host: str) -> Optional[str]:
    """IPv4 in any form the URL Standard accepts (127.1, 0x7f.1, 2130706433),
    serialized dotted-decimal; "" if host isn't IPv4, None if it's invalid."""
    parts = host.split(".")
    if parts[-1] == "" and len(parts) > 1:
        parts.pop()
    last = parts[-1]
    ends_in_number = last.isdigit() or (
        last[:2].lower() == "0x"
        and all(c in "0123456789abcdefABCDEF" for c in last[2:])
    )
    if not ends_in_number:
        return ""
    if len(parts) > 4 or "" in parts:
        return None
    parsed = [_ipv4_number(p) for p in parts]
    numbers = [n for n in parsed if n is not None]
    if len(numbers) != len(parsed) or any(n > 255 for n in numbers[:-1]):
        return None
    if numbers[-1] >= 256 ** (5 - len(numbers)):
        return None
    value = numbers[-1]
    for i, n in enumerate(numbers[:-1]):
        value += n * 256 ** (3 - i)
    return ".".join(str((value >> shift) & 0xFF) for shift in (24, 16, 8, 0))


def _valid_label(label: str) -> bool:
    """The URL Standard's UTS 46 validity checks that apply to a mapped label."""
    if label.startswith("xn--"):
        # An A-label must decode, to a label that is itself valid
        try:
            decoded = label[4:].encode("ascii").decode("punycode")
        except UnicodeError:
            return False
        if not decoded or decoded.isascii():
            return False
        try:
            # The decoded label must already be in mapped form (and allowed)
            remapped = idna.uts46_remap(decoded, std3_rules=False, transitional=False)
        except idna.IDNAError:
            return False
        return remapped == decoded and _valid_label(decoded)
    if not label or label.isascii():
        return True
    if unicodedata.category(label[0]).startswith("M"):
        return False  # a label can't begin with a combining mark
    for i, c in enumerate(label):
        # CheckJoiners: RFC 5892 CONTEXTJ (after a virama, or ZWNJ in a
        # joining context, as in Persian)
        if c in "\u200c\u200d" and not idna.valid_contextj(label, i):
            return False
    return unicodedata.is_normalized("NFC", label)


def _decode_label(label: str) -> str:
    """The Unicode form of a (valid) label."""
    if label.startswith("xn--"):
        return label[4:].encode("ascii").decode("punycode")
    return label


def _uts46_to_ascii(host: str) -> Optional[str]:
    """The URL Standard's domain to ASCII: UTS 46 mapping (non-transitional,
    so ß and ς are kept; soft hyphens removed; compatibility forms and case
    mapped), validity checks, then punycode for non-ASCII labels. None if the
    host isn't valid."""
    try:
        mapped = idna.uts46_remap(host, std3_rules=False, transitional=False)
    except idna.IDNAError:
        return None
    labels = []
    split = mapped.split(".")
    for label in split:
        if not _valid_label(label):
            return None
    # CheckBidi (RFC 5893): in a domain with right-to-left text, every label
    # must satisfy the bidi rules. Checked on the Unicode form, so encoded
    # ("xn--") labels count too.
    unicode_labels = [_decode_label(label) for label in split]
    if any(
        unicodedata.bidirectional(c) in ("R", "AL", "AN")
        for label in unicode_labels
        for c in label
    ):
        for label in unicode_labels:
            try:
                if label:
                    idna.check_bidi(label, check_ltr=True)
            except idna.IDNAError:
                return None
    for label in split:
        labels.append(
            label
            if label.isascii()
            else "xn--" + label.encode("punycode").decode("ascii")
        )
    result = ".".join(labels)
    if any(c in _FORBIDDEN_HOST for c in result):
        return None
    return result


def _serialize_ipv6(text: str) -> str:
    """An IPv6 address serialized like the URL Standard (raises ValueError if invalid).

    Not ``IPv6Address.compressed``: newer Pythons (3.13, and security
    releases of older ones) write IPv4-mapped addresses with a dotted IPv4
    tail (``::ffff:1.2.3.4``), the URL Standard always uses hex pieces
    (``::ffff:102:304``).
    """
    packed = ipaddress.IPv6Address(text).packed
    pieces = [int.from_bytes(packed[i : i + 2], "big") for i in range(0, 16, 2)]
    # Compress the first longest run of two or more zero pieces
    best_start, best_len, start = -1, 1, None
    for i, piece in enumerate(pieces + [1]):
        if piece == 0 and i < 8:
            if start is None:
                start = i
        elif start is not None:
            if i - start > best_len:
                best_start, best_len = start, i - start
            start = None
    hexes = [format(p, "x") for p in pieces]
    if best_start == -1:
        return ":".join(hexes)
    head = ":".join(hexes[:best_start])
    tail = ":".join(hexes[best_start + best_len :])
    return f"{head}::{tail}"


# A few hosts make up most of the URLs, and the UTS 46 steps are slow
@lru_cache(maxsize=4096)
def _parse_host(host: str) -> Optional[str]:
    """A special-scheme host as serialized by the URL Standard, or None if invalid."""
    if host.startswith("["):
        if not host.endswith("]"):
            return None
        try:
            return f"[{_serialize_ipv6(host[1:-1])}]"
        except ValueError:
            return None
    try:
        decoded = unquote_to_bytes(host).decode("utf-8")
    except UnicodeDecodeError:
        return None
    if not decoded or any(c in _FORBIDDEN_HOST for c in decoded):
        return None
    # ASCII hosts go through it too, so invalid "xn--" labels are rejected
    ascii_host = _uts46_to_ascii(decoded)
    if ascii_host is None:
        return None
    ipv4 = _parse_ipv4(ascii_host)
    if ipv4 is None:
        return None
    return ipv4 or ascii_host


def _split_special(scheme: str, rest: str) -> Optional[dict]:
    # Any number of slashes or backslashes may precede the authority.
    rest = rest.lstrip("/\\")
    end = len(rest)
    for sep in "/\\?#":
        idx = rest.find(sep)
        if idx != -1:
            end = min(end, idx)
    authority, remainder = rest[:end], rest[end:]
    hostport = authority.rpartition("@")[2]
    if hostport.startswith("["):
        close = hostport.find("]")
        host, port = hostport[: close + 1], hostport[close + 1 :]
        if port and not port.startswith(":"):
            return None
        port = port[1:]
    else:
        host, _, port = hostport.partition(":")
    if port and (not port.isascii() or not port.isdigit() or int(port) > 65535):
        return None
    parsed_host = _parse_host(host)
    if parsed_host is None:
        return None
    path, _, query = remainder.partition("#")[0].partition("?")
    return {
        "$protocol": scheme,
        "$domain": _strip_www(parsed_host),
        "$path": _normalize_path(path or "/"),
        "$params": _percent_encode(query, _SPECIAL_QUERY_ENCODE),
    }


def _strip_www(host: str) -> str:
    while host.startswith("www."):
        host = host[4:]
    return host


def _split_file(rest: str) -> Optional[dict]:
    """file: URLs like the URL Standard: "localhost" is no host, and a Windows
    drive letter is part of the path, not the host."""
    rest = rest.split("#", 1)[0]
    rest, _, query = rest.partition("?")
    host = ""
    # Like the url crate, "C|" becomes "C:" except right after an empty host
    # ("file:///c|/x" keeps it).
    pipe_drive = True
    if len(rest) >= 2 and rest[0] in "/\\" and rest[1] in "/\\":
        rest = rest[2:]
        end = len(rest)
        for sep in "/\\":
            idx = rest.find(sep)
            if idx != -1:
                end = min(end, idx)
        authority, path = rest[:end], rest[end:]
        if not authority:
            pipe_drive = False
        if _DRIVE_RE.fullmatch(authority):
            path = "/" + authority + path
        elif authority:
            parsed = _parse_host(authority)
            if parsed is None:
                return None
            host = "" if parsed == "localhost" else parsed
    elif rest[:1] in ("/", "\\"):
        path = rest
    else:
        path = "/" + rest
    return {
        "$protocol": "file",
        "$domain": _strip_www(host) or "file",
        "$path": _normalize_path(path or "/", file=True, pipe_drive=pipe_drive),
        "$params": _percent_encode(query, _SPECIAL_QUERY_ENCODE),
    }


# Non-special schemes: opaque hosts and paths keep their case, and only the
# URL Standard's C0 control percent-encode set applies to opaque paths.
_OPAQUE_HOST_FORBIDDEN = _FORBIDDEN_HOST - {"%"}


def _split_other(scheme: str, rest: str) -> Optional[dict]:
    rest = rest.split("#", 1)[0]
    rest, _, query = rest.partition("?")
    host = ""
    if rest.startswith("//"):
        rest = rest[2:]
        slash = rest.find("/")
        authority, path = (rest, "") if slash == -1 else (rest[:slash], rest[slash:])
        hostport = authority.rpartition("@")[2]
        # Credentials or a port need a host ("foo://:80/a", "foo://@/a")
        if hostport in ("", ":") or hostport.startswith(":"):
            if "@" in authority or ":" in hostport:
                return None
        if hostport.startswith("["):
            close = hostport.find("]")
            if close == -1:
                return None
            host, port = hostport[: close + 1], hostport[close + 1 :]
            if port and not port.startswith(":"):
                return None
            port = port[1:]
            try:
                host = f"[{_serialize_ipv6(host[1:-1])}]"
            except ValueError:
                return None
        else:
            host, _, port = hostport.partition(":")
            if any(c in _OPAQUE_HOST_FORBIDDEN for c in host):
                return None
            host = _percent_encode(host, _HOST_ENCODE)
        if port and (not port.isascii() or not port.isdigit() or int(port) > 65535):
            return None
        path = _normalize_nonspecial_path(path) if path else ""
    elif rest.startswith("/"):
        path = _normalize_nonspecial_path(rest)
    else:
        # An opaque path (mailto:, about:, data:, javascript:)
        path = _percent_encode(rest, _C0_ENCODE)
    return {
        "$protocol": scheme,
        # No host (e.g. about:blank): the scheme is the domain, so these don't
        # all cluster as an empty string.
        "$domain": _strip_www(host) or scheme,
        "$path": path,
        "$params": _percent_encode(query, _QUERY_ENCODE),
    }


def _normalize_nonspecial_path(path: str) -> str:
    """A non-special path with segments: dot segments resolved, encoded."""
    return _normalize_path(path, special=False)


def _has_schemeless_authority(url: str) -> bool:
    """Recognize toolbar hostnames, not arbitrary relative paths or schemes.

    A dotted DNS-style hostname (or bracketed IPv6) is deliberately required;
    single-label hosts and userinfo are too ambiguous without a scheme. A
    numeric port disambiguates ``example.com:8080`` from an opaque scheme,
    while ``com.example:opaque`` and ``com.example://host`` remain schemes.
    """
    rest = url[2:] if url.startswith("//") else url
    authority = re.split(r"[/\\?#]", rest, maxsplit=1)[0]
    if "@" in authority:
        return False
    if authority.startswith("["):
        close = authority.find("]")
        if close == -1:
            return False
        host, port = authority[: close + 1], authority[close + 1 :]
    else:
        host, colon, number = authority.partition(":")
        port = colon + number
    if port and not re.fullmatch(r":[0-9]+", port):
        return False
    # Require a dot (including UTS 46 separators) in the input too: WHATWG
    # normalizes single-number IPv4 forms (e.g. 2130706433) into dotted
    # addresses, but those aren't toolbar hostnames we can safely infer.
    if not host.startswith("[") and not any(
        dot in host for dot in ".\u3002\uff0e\uff61"
    ):
        return False
    parsed = _parse_host(host)
    if parsed is None:
        return False
    if parsed.startswith("["):
        return True
    # Stricter than special-scheme hosts: don't promote punctuation, empty
    # labels, or prose to an authority just because WHATWG would accept them.
    label = r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?"
    return bool(re.fullmatch(rf"(?:{label}\.)+{label}\.?", parsed))


def _split_url(url: str) -> Optional[dict]:
    # Like the URL Standard: strip leading/trailing C0 controls and spaces,
    # and remove tabs and newlines anywhere.
    url = url.strip(_C0_CONTROL_OR_SPACE)
    url = re.sub(r"[\t\n\r]", "", url)
    try:
        if _has_schemeless_authority(url):
            # Reuse host/path normalization without inventing an http(s)
            # protocol. The original event URL is never rewritten.
            fields = _split_special("", url)
            if fields is not None:
                return fields
            # A failed host:port interpretation can still be a valid opaque
            # URI (e.g. example.com:99999/path). Keep its previous semantics.
        match = _SCHEME_RE.fullmatch(url)
        if not match:
            return None  # a relative URL or plain text, not something we can split
        scheme, rest = match.group(1).lower(), match.group(2)
        if scheme == "file":
            return _split_file(rest)
        if scheme in _SPECIAL_SCHEMES:
            return _split_special(scheme, rest)
        return _split_other(scheme, rest)
    except ValueError:
        # Never let one odd URL abort the whole transform: leave it unchanged.
        return None


def split_url_events(events: List[Event]) -> List[Event]:
    """
    Adds ``$protocol``, ``$domain``, ``$path`` and ``$params`` to events with a
    ``url``, the same way as aw-server-rust (ActivityWatch/activitywatch#1466):

    - ``$domain`` is the host without port, userinfo or leading ``www.`` (the
      scheme when there's no host, like ``about:blank`` or ``file:///x``)
    - ``$path`` is the path, including any ``;params`` segment
    - ``$params`` is the query string (``b=c`` in ``/a?b=c``)

    For http(s), ws(s) and ftp URLs, the host is normalized (lowercase,
    punycode, compressed IPv6) and the path and query are percent-encoded with
    dot segments resolved, as the URL Standard does. Scheme-less dotted
    hostnames and bracketed IPv6 (optionally with ``//`` or a numeric port)
    use the same normalization, with an empty ``$protocol`` because the
    original protocol is unknown. Single-label hosts and arbitrary relative
    paths are not inferred. Events whose ``url`` isn't a string or a valid
    supported URL are left unchanged. The original URL and other fields of
    the event are never removed.
    """
    # Most URLs repeat, so split each one only once
    split: Dict[str, Optional[dict]] = {}
    for event in events:
        url = event.data.get("url")
        if not isinstance(url, str):
            continue
        if url not in split:
            split[url] = _split_url(url)
        fields = split[url]
        if fields is not None:
            event.data.update(fields)
    return events
