"""Connections: the seed client from the user's URI, plus direct per-member clients.

Direct clients reuse the seed URI's credentials and TLS settings (after SRV
resolution) and add directConnection=true, so they talk to exactly one host.
"""
from __future__ import annotations

import os
import re
import threading
from typing import Dict, List, Optional

from pymongo import MongoClient
from pymongo.uri_parser import parse_uri

from . import __version__

APP_NAME = f"mongo-survey/{__version__}"

# URI options that describe the seed topology and must not be copied onto a
# direct single-host connection.
_TOPOLOGY_OPTIONS = {
    "replicaset",
    "directconnection",
    "loadbalanced",
    "readpreference",
    "readpreferencetags",
    "maxstalenessseconds",
    "srvservicename",
    "srvmaxhosts",
    "appname",
}

_USERINFO_RE = re.compile(r"^(mongodb(?:\+srv)?://)([^@/]+)@")


def redact_uri(uri: str) -> str:
    """Replace the password in a MongoDB URI with ***. The username is kept."""
    m = _USERINFO_RE.match(uri)
    if not m:
        return uri
    userinfo = m.group(2)
    user = userinfo.split(":", 1)[0]
    return m.group(1) + (user + ":***" if ":" in userinfo else user) + "@" + uri[m.end():]


_URI_RE = re.compile(r"mongodb(?:\+srv)?://[^\s'\"<>`]+")


def uri_hosts(uri: str) -> List[str]:
    """The host list of a URI as written (for SRV: the single SRV name)."""
    rest = re.sub(r"^mongodb(?:\+srv)?://", "", uri)
    rest = rest.rsplit("@", 1)[-1] if "@" in rest.split("/", 1)[0] else rest
    return re.split(r"[/?]", rest, 1)[0].split(",")


def find_uris(text: str) -> List[str]:
    """Every distinct connection string in a file, which may be free-form notes."""
    out: List[str] = []
    for m in _URI_RE.finditer(text):
        u = m.group(0).rstrip(").,;")
        if u not in out:
            out.append(u)
    return out


def _masked_list(uris: List[str]) -> str:
    return "\n".join(f"  {redact_uri(u)}" for u in uris)


def read_uri(uri: Optional[str], uri_file: Optional[str], uri_host: Optional[str] = None) -> str:
    """The connection string to use.

    --uri-file may be a file holding just the URI, or a free-form notes file
    holding several (one per cluster or user). With several, --uri-host picks
    the one whose host (the SRV name, or one of the listed hosts) matches
    exactly. Nothing is guessed: no match or several different matches stop
    the run with the candidates listed, passwords masked.
    """
    if uri and uri_file:
        raise SystemExit("error: give only one of --uri / --uri-file")
    if uri_file:
        with open(os.path.expanduser(uri_file)) as f:
            uris = find_uris(f.read())
        if not uris:
            raise SystemExit(f"error: no mongodb:// or mongodb+srv:// connection string found in {uri_file}")
        if uri_host:
            chosen = [u for u in uris if uri_host in uri_hosts(u)]
            if len(chosen) == 1:
                return chosen[0]
            what = "no connection string has" if not chosen else f"{len(chosen)} different connection strings have"
            raise SystemExit(f"error: {what} host {uri_host} in {uri_file}:\n" + _masked_list(chosen or uris))
        if len(uris) == 1:
            return uris[0]
        raise SystemExit(f"error: {uri_file} holds {len(uris)} connection strings; pick one with --uri-host:\n"
                         + _masked_list(uris))
    if uri_host:
        raise SystemExit("error: --uri-host needs --uri-file")
    if uri:
        return uri
    env = os.environ.get("MONGODB_URI")
    if env:
        return env
    raise SystemExit("error: no connection string; use --uri, --uri-file or MONGODB_URI")


def list_uris(uri_file: str) -> str:
    with open(os.path.expanduser(uri_file)) as f:
        uris = find_uris(f.read())
    return _masked_list(uris) if uris else f"(no connection strings in {uri_file})"


def resolve_srv(uri: str, nameserver: str) -> str:
    """Resolve a mongodb+srv:// URI through a specific DNS server and return the
    equivalent mongodb:// seed-list URI.

    For networks whose default resolver does not answer SRV queries (some VPN
    and overlay resolvers). Follows the SRV spec: every target must share the
    SRV name's parent domain, TXT may set only authSource/replicaSet/loadBalanced,
    and TLS is on by default.
    """
    import dns.resolver

    (srv_host,) = uri_hosts(uri)
    if srv_host.count(".") < 2:
        raise SystemExit(f"error: {srv_host} is not a valid SRV name")
    domain = srv_host.split(".", 1)[1]
    r = dns.resolver.Resolver(configure=False)
    r.nameservers = [nameserver]
    targets = []
    for a in r.resolve(f"_mongodb._tcp.{srv_host}", "SRV"):
        t = str(a.target).rstrip(".")
        if not t.endswith("." + domain):
            raise SystemExit(f"error: SRV target {t} is outside {domain}; refusing to connect")
        targets.append(f"{t}:{a.port}")
    try:
        txt = "&".join(b"".join(rec.strings).decode() for rec in r.resolve(srv_host, "TXT"))
    except dns.resolver.NoAnswer:
        txt = ""  # the SRV spec makes the TXT record optional
    for opt in filter(None, txt.split("&")):
        if opt.split("=", 1)[0].lower() not in ("authsource", "replicaset", "loadbalanced"):
            raise SystemExit(f"error: TXT record for {srv_host} sets {opt.split('=', 1)[0]}, which the SRV spec forbids")
    m = re.match(r"^mongodb\+srv://((?:[^@/]*@)?)[^/?]*(/[^?]*)?(\?.*)?$", uri)
    userinfo, path, query = m.group(1), (m.group(2) or "/"), (m.group(3) or "").lstrip("?")
    opts = [o for o in (txt, query) if o]
    if not re.search(r"(^|&)(tls|ssl)=", query, re.I):
        opts.append("tls=true")
    return f"mongodb://{userinfo}{','.join(targets)}{path}?{'&'.join(opts)}"


class Connector:
    """Owns the seed client and a cache of direct per-host clients."""

    def __init__(self, uri: str, timeout_ms: int = 15000, srv_dns: Optional[str] = None):
        self.redacted_uri = redact_uri(uri)
        original = uri  # names the capture file after the URI as written (the SRV name)
        if srv_dns and uri.startswith("mongodb+srv://"):
            uri = resolve_srv(uri, srv_dns)
        self.uri = uri
        self.timeout_ms = timeout_ms
        parsed = parse_uri(uri)
        self.username = parsed["username"]
        # First label of the first host as written in the URI (for SRV: "mycluster"
        # from mycluster.<id>.mongodb.net), used to name the capture file.
        first_host = re.split(r"[,/?]", re.sub(r"^mongodb(\+srv)?://([^@/]*@)?", "", original))[0].split(":")[0]
        label = first_host.split(".")[0]
        self.display_name = first_host if re.fullmatch(r"[0-9.]+", first_host) else (label or "cluster")
        self.password = parsed["password"]
        self.direct_options = {
            k: v for k, v in dict(parsed["options"]).items() if k.lower() not in _TOPOLOGY_OPTIONS
        }
        self.seed = MongoClient(
            uri,
            appname=APP_NAME,
            serverSelectionTimeoutMS=timeout_ms,
            connectTimeoutMS=timeout_ms,
        )
        self._direct: Dict[str, MongoClient] = {}
        self._lock = threading.Lock()

    def direct(self, host: str) -> MongoClient:
        """A client connected to exactly `host` ("hostname:port")."""
        with self._lock:
            client = self._direct.get(host)
            if client is None:
                kwargs = dict(self.direct_options)
                if self.username is not None:
                    kwargs["username"] = self.username
                    kwargs["password"] = self.password
                client = MongoClient(
                    f"mongodb://{host}/",
                    directConnection=True,
                    appname=APP_NAME,
                    serverSelectionTimeoutMS=self.timeout_ms,
                    connectTimeoutMS=self.timeout_ms,
                    **kwargs,
                )
                self._direct[host] = client
            return client

    def close(self) -> None:
        for c in self._direct.values():
            c.close()
        self.seed.close()
