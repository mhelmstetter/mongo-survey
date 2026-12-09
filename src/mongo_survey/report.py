"""Markdown summary of one or more capture files.

Combining captures:
  - snapshot data (sizes, $indexStats counters) uses the newest observation per
    member across all captures;
  - rates (cache churn, ops) are total counter delta / total sampled seconds per
    (namespace, member), then summed across members. Counter decreases (a
    restart between samples) are excluded and counted in the notes.
"""
from __future__ import annotations

import datetime as dt
import os
from collections import defaultdict
from dataclasses import dataclass, field
from typing import Any, Dict, Iterable, List, Optional, Set, Tuple

from .output import read_capture

CACHE = "cache"
# An index is only reported as unused when its counters have run at least this long on every
# member holding it (index usage counters reset on restart and on index creation).
MIN_OBSERVATION_DAYS = 7
C_IN = "bytes currently in the cache"
C_READ = "bytes read into cache"
C_WRITE = "bytes written from cache"
C_PAGES = "pages requested from the cache"


# ----------------------------------------------------------------------------- formatting

def human_bytes(n: Optional[float]) -> str:
    if n is None:
        return "—"
    n = float(n)
    for unit in ("B", "KB", "MB", "GB", "TB", "PB"):
        if abs(n) < 1024 or unit == "PB":
            return f"{n:.0f} {unit}" if unit == "B" else f"{n:.1f} {unit}"
        n /= 1024
    return f"{n:.1f} PB"


def human_rate(n: Optional[float]) -> str:
    return "—" if n is None else human_bytes(n) + "/s"


def num(n: Optional[float], digits: int = 0) -> str:
    if n is None:
        return "—"
    return f"{n:,.{digits}f}"


def table(headers: List[str], rows: Iterable[List[Any]]) -> str:
    rows = list(rows)
    if not rows:
        return "_none_\n"
    out = ["| " + " | ".join(headers) + " |", "|" + "|".join("---" for _ in headers) + "|"]
    for r in rows:
        out.append("| " + " | ".join(str(c).replace("|", "\\|") for c in r) + " |")
    return "\n".join(out) + "\n"


def short_host(h: str) -> str:
    return h


# ----------------------------------------------------------------------------- model

@dataclass
class Capture:
    path: str
    header: Dict[str, Any]
    footer: Optional[Dict[str, Any]]
    # (ns, host) -> list of (localTime, doc) ordered by time
    collstats: Dict[Tuple[str, str], List[Tuple[dt.datetime, Dict[str, Any]]]] = field(default_factory=lambda: defaultdict(list))
    # (ns, host) -> phase -> list of index docs
    indexstats: Dict[Tuple[str, str], Dict[str, Tuple[dt.datetime, List[Dict[str, Any]]]]] = field(default_factory=lambda: defaultdict(dict))
    node: Dict[str, Dict[str, Any]] = field(default_factory=lambda: defaultdict(dict))
    error_records: int = 0
    # host -> grouped $queryStats docs (one per query shape)
    query_stats: Dict[str, List[Dict[str, Any]]] = field(default_factory=lambda: defaultdict(list))
    query_stats_hashed: bool = False


def load(path: str) -> Capture:
    header = None
    footer = None
    cap: Optional[Capture] = None
    for rec in read_capture(path):
        t = rec.get("type")
        if t == "header":
            header = rec
            cap = Capture(path=path, header=rec, footer=None)
            continue
        if cap is None:
            raise ValueError(f"{path}: first line is not a mongo-survey header")
        if t == "footer":
            footer = rec
            continue
        if rec.get("error"):
            cap.error_records += 1
            continue
        sec, sub, out = rec["section"], rec["subsection"], rec["output"]
        if sec == "collstats" and rec.get("sample", -1) >= 0:
            for d in out:
                cap.collstats[(d["ns"], d["host"])].append((d.get("localTime") or rec["ts"]["end"], d))
        elif sec == "indexstats":
            for d in out:
                cap.indexstats[(rec["ns"], d["host"])].setdefault(sub, (rec["ts"]["end"], []))[1].append(d)
        elif sec == "querystats" and sub == "shapes":
            cap.query_stats[rec["host"]].extend(out)
            cap.query_stats_hashed = cap.query_stats_hashed or bool(rec.get("identifiersHashed"))
        elif sec == "node":
            cap.node[rec["host"]][sub] = out
    if cap is None:
        raise ValueError(f"{path}: empty capture")
    cap.footer = footer
    for series in cap.collstats.values():
        series.sort(key=lambda x: x[0])
    _ = header
    return cap


# ----------------------------------------------------------------------------- derived metrics

def _get(d: Dict[str, Any], *path: str) -> Optional[float]:
    for p in path:
        if not isinstance(d, dict) or p not in d:
            return None
        d = d[p]
    return d  # type: ignore[return-value]


@dataclass
class Rate:
    delta: float = 0.0
    seconds: float = 0.0
    resets: int = 0

    def add_series(self, points: List[Tuple[dt.datetime, Optional[float]]]) -> None:
        pts = [(t, v) for t, v in points if v is not None]
        for (t0, v0), (t1, v1) in zip(pts, pts[1:]):
            secs = (t1 - t0).total_seconds()
            if secs <= 0:
                continue
            if v1 < v0:
                self.resets += 1
                continue
            self.delta += v1 - v0
            self.seconds += secs

    @property
    def per_sec(self) -> Optional[float]:
        return self.delta / self.seconds if self.seconds > 0 else None


class HostRates:
    """One Rate per member; the cluster rate is the sum of member rates."""

    def __init__(self):
        self.by_host: Dict[str, Rate] = defaultdict(Rate)

    def add_series(self, host: str, points) -> None:
        self.by_host[host].add_series(points)

    @property
    def per_sec(self) -> Optional[float]:
        rates = [r.per_sec for r in self.by_host.values() if r.per_sec is not None]
        return sum(rates) if rates else None

    @property
    def delta(self) -> float:
        return sum(r.delta for r in self.by_host.values())

    @property
    def resets(self) -> int:
        return sum(r.resets for r in self.by_host.values())


class Analysis:
    def __init__(self, caps: List[Capture]):
        self.caps = caps
        self.member_state: Dict[str, str] = {}
        self.member_shard: Dict[str, str] = {}
        self.cache_max: Dict[str, float] = {}
        for c in caps:
            topo = c.header["topology"]
            groups = list(topo["shards"].items()) + [("config", topo["configServers"])]
            for shard, members in groups:
                for m in members:
                    self.member_shard.setdefault(m["host"], shard)
                    if m.get("state"):
                        self.member_state[m["host"]] = m["state"]
        self.resets = 0

    # --- latest full collstats per (ns, host) across captures
    def latest_collstats(self) -> Dict[Tuple[str, str], Dict[str, Any]]:
        best: Dict[Tuple[str, str], Tuple[dt.datetime, Dict[str, Any]]] = {}
        for c in self.caps:
            for key, series in c.collstats.items():
                t, d = series[-1]
                if "storage" not in d:
                    continue
                if key not in best or t > best[key][0]:
                    best[key] = (t, d)
        return {k: v[1] for k, v in best.items()}

    def collection_sizes(self) -> List[Dict[str, Any]]:
        """Per ns: per shard take the max over its members, then sum shards."""
        per_ns_shard: Dict[Tuple[str, str], Dict[str, float]] = {}
        for (ns, host), d in self.latest_collstats().items():
            shard = d.get("shard") or self.member_shard.get(host, host)
            s = d["storage"]
            cur = per_ns_shard.setdefault((ns, shard), {})
            for k in ("count", "size", "storageSize", "totalIndexSize", "freeStorageSize"):
                v = s.get(k)
                if v is not None:
                    cur[k] = max(cur.get(k, 0), v)
            cur["compressor"] = d.get("blockCompressor")
        out: Dict[str, Dict[str, Any]] = {}
        for (ns, shard), v in per_ns_shard.items():
            o = out.setdefault(ns, {"ns": ns, "shards": set(), "count": 0, "size": 0, "storageSize": 0,
                                    "totalIndexSize": 0, "freeStorageSize": 0, "compressor": v.get("compressor")})
            if v.get("count", 0) > 0:
                o["shards"].add(shard)
            for k in ("count", "size", "storageSize", "totalIndexSize", "freeStorageSize"):
                o[k] += v.get(k, 0)
        return sorted(out.values(), key=lambda o: -(o["storageSize"] + o["totalIndexSize"]))

    def index_usage(self) -> List[Dict[str, Any]]:
        """Newest $indexStats per (ns, index, host) across captures."""
        newest: Dict[Tuple[str, str, str], Tuple[dt.datetime, Dict[str, Any]]] = {}
        window: Dict[Tuple[str, str, str], int] = {}
        for c in self.caps:
            for (ns, host), phases in c.indexstats.items():
                for phase, (t, docs) in phases.items():
                    for d in docs:
                        k = (ns, d["name"], host)
                        if k not in newest or t > newest[k][0]:
                            newest[k] = (t, d)
                if "start" in phases and "end" in phases:
                    start = {d["name"]: d for d in phases["start"][1]}
                    for d in phases["end"][1]:
                        s = start.get(d["name"])
                        if s and _get(s, "accesses", "since") == _get(d, "accesses", "since"):
                            k = (ns, d["name"], host)
                            window[k] = window.get(k, 0) + (d["accesses"]["ops"] - s["accesses"]["ops"])
        gaps = self._index_gap_ns()
        sizes = self._index_sizes()
        rows: Dict[Tuple[str, str], Dict[str, Any]] = {}
        for (ns, name, host), (_, d) in newest.items():
            r = rows.setdefault((ns, name), {"ns": ns, "name": name, "key": d.get("key"), "ops": 0,
                                             "hosts": 0, "usedOn": [], "since": None,
                                             "primaryOps": 0, "secondaryOps": 0, "windowOps": 0,
                                             "incomplete": ns in gaps, "spec": d.get("spec") or {},
                                             "size": sizes.get((ns, name))})
            ops = d["accesses"]["ops"]
            since = d["accesses"]["since"]
            r["ops"] += ops
            r["hosts"] += 1
            r["windowOps"] += window.get((ns, name, host), 0)
            if ops:
                r["usedOn"].append(host)
            if r["since"] is None or since > r["since"]:
                r["since"] = since  # newest "since" = shortest observation window
            if self.member_state.get(host) == "PRIMARY":
                r["primaryOps"] += ops
            else:
                r["secondaryOps"] += ops
        return sorted(rows.values(), key=lambda r: (r["ns"], r["name"]))

    def _index_gap_ns(self) -> Set[str]:
        out: Set[str] = set()
        for c in self.caps:
            if c.footer is None:
                # truncated capture: we cannot tell whether coverage was complete
                out |= {ns for ns, _ in c.indexstats}
                continue
            out |= {g["ns"] for g in c.footer["coverage"]["indexStatsNamespaceGaps"]}
        return out

    def _index_sizes(self) -> Dict[Tuple[str, str], float]:
        per: Dict[Tuple[str, str, str], float] = {}
        for (ns, host), d in self.latest_collstats().items():
            shard = d.get("shard") or self.member_shard.get(host, host)
            for name, sz in (d["storage"].get("indexSizes") or {}).items():
                k = (ns, name, shard)
                per[k] = max(per.get(k, 0), sz)
        out: Dict[Tuple[str, str], float] = defaultdict(float)
        for (ns, name, _), sz in per.items():
            out[(ns, name)] += sz
        return out

    # --- cache / ops rates
    def collection_rates(self) -> List[Dict[str, Any]]:
        acc: Dict[str, Dict[str, Any]] = {}
        for c in self.caps:
            for (ns, host), series in c.collstats.items():
                a = acc.setdefault(ns, {"ns": ns, "read": HostRates(), "write": HostRates(),
                                        "pages": HostRates(), "reads": HostRates(), "writes": HostRates(),
                                        "readLat": HostRates(), "scans": HostRates(), "inCache": 0.0,
                                        "hosts": set()})
                full = [(t, d) for t, d in series if "wiredTiger" in d]
                for key, path in (("read", (CACHE, C_READ)), ("write", (CACHE, C_WRITE)),
                                  ("pages", (CACHE, C_PAGES))):
                    a[key].add_series(host, [(t, _get(d, "wiredTiger", *path)) for t, d in full])
                for key, path in (("reads", ("latencyStats", "reads", "ops")),
                                  ("writes", ("latencyStats", "writes", "ops")),
                                  ("readLat", ("latencyStats", "reads", "latency")),
                                  ("scans", ("queryExecStats", "collectionScans", "total"))):
                    a[key].add_series(host, [(t, _get(d, *path)) for t, d in series])
                if full:
                    a["inCache"] += _get(full[-1][1], "wiredTiger", CACHE, C_IN) or 0
                    a["hosts"].add(host)
        for a in acc.values():
            self.resets += sum(a[k].resets for k in ("read", "write", "pages", "reads", "writes"))
        return list(acc.values())

    def index_cache_rates(self) -> List[Dict[str, Any]]:
        acc: Dict[Tuple[str, str], Dict[str, Any]] = {}
        for c in self.caps:
            for (ns, host), series in c.collstats.items():
                full = [(t, d) for t, d in series if "indexes" in d]
                names = {i["name"] for _, d in full for i in d["indexes"]}
                for name in names:
                    a = acc.setdefault((ns, name), {"ns": ns, "name": name, "read": HostRates(),
                                                    "write": HostRates(), "pages": HostRates(), "inCache": 0.0})
                    pts = [(t, next((i for i in d["indexes"] if i["name"] == name), None)) for t, d in full]
                    for key, field_ in (("read", C_READ), ("write", C_WRITE), ("pages", C_PAGES)):
                        a[key].add_series(host, [(t, _get(i, CACHE, field_) if i else None) for t, i in pts])
                    last = pts[-1][1] if pts else None
                    a["inCache"] += (_get(last, CACHE, C_IN) or 0) if last else 0
        return list(acc.values())

    def node_state(self) -> List[Dict[str, Any]]:
        """Point-in-time node state from each member's serverStatus in the node
        snapshot (newest capture wins). Node time series belong to FTDC."""
        newest: Dict[str, Tuple[dt.datetime, Dict[str, Any]]] = {}
        for c in self.caps:
            for host, cmds in c.node.items():
                ss = cmds.get("serverStatus")
                if ss is None:
                    continue
                t = ss["localTime"]
                if host not in newest or t > newest[host][0]:
                    newest[host] = (t, ss)
        out = []
        for host, (t, ss) in sorted(newest.items()):
            cache = ss["wiredTiger"]["cache"]
            out.append({
                "host": host, "shard": self.member_shard.get(host), "state": self.member_state.get(host),
                "version": ss["version"], "uptimeSec": ss["uptime"], "at": t,
                "cacheMaxBytes": cache["maximum bytes configured"],
                "cacheUsedBytes": cache["bytes currently in the cache"],
                "cacheDirtyBytes": cache["tracked dirty bytes in the cache"],
                "dataHandles": ss["wiredTiger"]["data-handle"]["connection data handles currently active"],
                "sweepDhandlesClosed": ss["wiredTiger"]["data-handle"]["connection sweep dhandles closed"],
                "bytesReadIntoCache": cache[C_READ],
                "connections": ss["connections"]["current"],
            })
        return out

    # --- cumulative counters (since each table's data handle was opened)
    def _latest_wt(self) -> Dict[Tuple[str, str], Dict[str, Any]]:
        """Newest collstats document carrying WiredTiger stats per (ns, host), across captures."""
        best: Dict[Tuple[str, str], Tuple[dt.datetime, Dict[str, Any]]] = {}
        for c in self.caps:
            for key, series in c.collstats.items():
                full = [(t, d) for t, d in series if "wiredTiger" in d]
                if full and (key not in best or full[-1][0] > best[key][0]):
                    best[key] = full[-1]
        return {k: v[1] for k, v in best.items()}

    def cumulative(self) -> Dict[str, Any]:
        """WiredTiger cache counters as totals rather than rates.

        Data-source statistics live in the table's data handle, so they count from the
        handle's last open: the member's restart, the table's creation, or a reopen after
        the sweep server closed the handle as idle. `nodes[].sweepDhandlesClosed` says
        whether any handle was closed; `nodes[].tablesShareOfNode` compares the sum over
        tables with the member's own `bytes read into cache` (since restart), which is how
        much of the node's reading the per-table totals still account for."""
        latest = self._latest_wt()
        per_host_tables: Dict[str, float] = defaultdict(float)
        colls: Dict[str, Dict[str, Any]] = {}
        idxs: Dict[Tuple[str, str], Dict[str, Any]] = {}
        for (ns, host), d in latest.items():
            cache = d["wiredTiger"][CACHE]
            primary = self.member_state.get(host) == "PRIMARY"
            r = colls.setdefault(ns, {"ns": ns, "members": 0, "read": 0.0, "readPrimary": 0.0, "readSecondaries": 0.0,
                                      "written": 0.0, "pagesRequested": 0.0, "pagesRead": 0.0, "inCache": 0.0,
                                      "sizeMultiples": []})
            r["members"] += 1
            r["read"] += cache[C_READ]
            r["readPrimary" if primary else "readSecondaries"] += cache[C_READ]
            r["written"] += cache[C_WRITE]
            r["pagesRequested"] += cache[C_PAGES]
            r["pagesRead"] += cache["pages read into cache"]
            r["inCache"] += cache[C_IN]
            size = (d.get("storage") or {}).get("size")
            if size:
                r["sizeMultiples"].append(cache[C_READ] / size)
            per_host_tables[host] += cache[C_READ]
            for i in d.get("indexes") or []:
                ic = i[CACHE]
                x = idxs.setdefault((ns, i["name"]), {"ns": ns, "name": i["name"], "read": 0.0, "written": 0.0,
                                                      "pagesRequested": 0.0, "inCache": 0.0})
                x["read"] += ic[C_READ]
                x["written"] += ic[C_WRITE]
                x["pagesRequested"] += ic[C_PAGES]
                x["inCache"] += ic[C_IN]
                per_host_tables[host] += ic[C_READ]
        nodes = []
        for n in self.node_state():
            tables = per_host_tables.get(n["host"])
            nodes.append({"host": n["host"], "state": n["state"], "uptimeSec": n["uptimeSec"],
                          "sweepDhandlesClosed": n["sweepDhandlesClosed"], "nodeReadIntoCacheBytes": n["bytesReadIntoCache"],
                          "tablesReadIntoCacheBytes": tables,
                          "tablesShareOfNode": None if tables is None or not n["bytesReadIntoCache"]
                          else tables / n["bytesReadIntoCache"]})
        for r in colls.values():
            m = r.pop("sizeMultiples")
            r["readPerMemberSizeMultiple"] = sum(m) / len(m) if m else None
        return {"nodes": nodes, "collections": sorted(colls.values(), key=lambda r: -r["read"]),
                "indexes": sorted(idxs.values(), key=lambda r: -r["read"])}

    def node_rows(self) -> List[List[Any]]:
        rows = []
        for n in self.node_state():
            mx = n["cacheMaxBytes"]
            rows.append([n["host"], n["shard"] or "", n["state"] or "", n["version"], f"{n['uptimeSec'] / 86400:.1f} d",
                         human_bytes(mx), f"{100 * n['cacheUsedBytes'] / mx:.1f}%",
                         f"{100 * n['cacheDirtyBytes'] / mx:.2f}%", num(n["dataHandles"]), num(n["connections"])])
        return rows


# ----------------------------------------------------------------------------- query stats

QS_DIST = ("totalExecMicros", "firstResponseExecMicros", "docsReturned", "keysExamined",
           "docsExamined", "bytesRead", "readTimeMicros", "workingTimeMillis", "cpuNanos")
QS_COUNT = ("hasSortStage", "usedDisk", "fromMultiPlanner", "fromPlanCache")


def _shape_key(doc: Dict[str, Any]) -> str:
    """Identity of a query shape across hosts: the server's queryShapeHash (8.0+),
    else the shape itself in server field order (order matters for sort and
    projection specs, so keys are not re-sorted)."""
    from bson import json_util
    return doc.get("queryShapeHash") or json_util.dumps(doc["_id"])


def query_shapes(caps: List[Capture]) -> List[Dict[str, Any]]:
    """Merge grouped $queryStats across hosts. Each host's store is independent
    (each mongos or member counts only what it executed), so sums add up. Across
    captures only the newest capture per host is used, since counters are cumulative."""
    newest: Dict[str, Tuple[Any, List[Dict[str, Any]]]] = {}
    for c in caps:
        for host, docs in c.query_stats.items():
            t = c.header["startedAt"]
            if host not in newest or t > newest[host][0]:
                newest[host] = (t, docs)
    merged: Dict[str, Dict[str, Any]] = {}
    for host, (_, docs) in newest.items():
        for d in docs:
            k = _shape_key(d)
            m = merged.setdefault(k, {"shape": d["_id"], "queryShapeHash": d.get("queryShapeHash"),
                                      "hosts": set(), "apps": set(), "readPreferences": set(),
                                      "execCount": 0, "entries": 0, "firstSeen": None, "latestSeen": None,
                                      **{f"{n}_sum": 0 for n in QS_DIST}, **{f"{n}_max": None for n in QS_DIST},
                                      **{f"{n}_n": 0 for n in QS_DIST + QS_COUNT}, **{n: 0 for n in QS_COUNT}})
            m["hosts"].add(host)
            m["apps"].update(a for a in d.get("apps", []) if a)
            m["readPreferences"].update(r for r in d.get("readPreferences", []) if r)
            m["execCount"] += d["execCount"]
            m["entries"] += d["entries"]
            for n in QS_DIST:
                if f"{n}_n" not in d:
                    continue  # captured before this metric was collected: stays "not reported"
                m[f"{n}_sum"] += d[f"{n}_sum"]
                m[f"{n}_n"] += d[f"{n}_n"]
                if d.get(f"{n}_max") is not None:
                    m[f"{n}_max"] = d[f"{n}_max"] if m[f"{n}_max"] is None else max(m[f"{n}_max"], d[f"{n}_max"])
            for n in QS_COUNT:
                if f"{n}_n" not in d:
                    continue
                m[n] += d[n]
                m[f"{n}_n"] += d[f"{n}_n"]
            for f, fn in (("firstSeen", min), ("latestSeen", max)):
                if d.get(f) is not None:
                    m[f] = d[f] if m[f] is None else fn(m[f], d[f])
    return list(merged.values())


def visible_shapes(caps: List[Capture]) -> Tuple[List[Dict[str, Any]], int]:
    """Merged query shapes minus those issued by mongo-survey itself (they carry its appName)."""
    all_shapes = query_shapes(caps)
    shapes = [s for s in all_shapes if not (s["apps"] and all(a.startswith("mongo-survey/") for a in s["apps"]))]
    return shapes, len(all_shapes) - len(shapes)


def index_verdict(u: Dict[str, Any]) -> str:
    """unused: zero ops on every member that should have answered; unknown: zero ops seen,
    but coverage incomplete; secondary_only: used, never on a primary; required: _id_."""
    if u["name"] == "_id_":
        return "required"
    if u["ops"] == 0:
        return "unknown" if u["incomplete"] else "unused"
    if u["primaryOps"] == 0 and u["secondaryOps"] > 0:
        return "secondary_only"
    return "used"


def _metric(m: Dict[str, Any], name: str) -> Optional[float]:
    """Sum of a metric, or None if no entry ever reported it (older server)."""
    return m[f"{name}_sum"] if m[f"{name}_n"] else None


def _shape_text(shape: Dict[str, Any], width: int = 110) -> str:
    from bson import json_util
    body = {k: v for k, v in shape.items() if k not in ("cmdNs", "command")}
    txt = json_util.dumps(body)
    return txt if len(txt) <= width else txt[:width - 1] + "…"


def _ratio(a: Optional[float], b: Optional[float]) -> Optional[float]:
    return None if a is None or not b else a / b


def render_query_stats(caps: List[Capture], top: int) -> List[str]:
    shapes, own = visible_shapes(caps)
    out: List[str] = []
    hosts = {h for c in caps for h in c.query_stats}
    out.append("\n## Query shapes ($queryStats)\n")
    if not hosts:
        out.append("_Not collected (`--no-query-stats`, `cache` command, or an older capture)._\n")
        return out
    if not shapes:
        out.append(f"_{len(hosts)} host(s) returned no query stats. Collection may be disabled "
                   "(`internalQueryStatsRateLimit` 0; see the node/router getParameter records)._\n")
        return out
    hashed = any(c.query_stats_hashed for c in caps)
    out.append(f"{len(shapes)} distinct query shapes from {len(hosts)} host(s). Counters are cumulative since "
               "each shape entered the store (see first/latest seen); the store is a bounded cache, so "
               "rarely-run shapes may have been evicted."
               + (" Identifiers are HMAC-hashed." if hashed else "")
               + (f" {own} shape(s) issued by mongo-survey itself are not shown." if own else "") + "\n\n")
    total_us = sum(s["totalExecMicros_sum"] for s in shapes) or 1

    def row(s):
        ns = s["shape"].get("cmdNs", {})
        execs = s["execCount"]
        t = s["totalExecMicros_sum"]
        return [f"{ns.get('db', '?')}.{ns.get('coll', '?')}", s["shape"].get("command", "?"),
                "`" + _shape_text(s["shape"]).replace("`", "'") + "`",
                num(execs), num(t / 1e6, 1), f"{100 * t / total_us:.1f}%",
                num(_ratio(t / 1000, execs), 2), num((s["totalExecMicros_max"] or 0) / 1000, 1),
                num(_ratio(s["docsReturned_sum"], execs), 1),
                num(_ratio(_metric(s, "docsExamined"), s["docsReturned_sum"] or None), 1),
                num(_ratio(_metric(s, "keysExamined"), s["docsReturned_sum"] or None), 1),
                ", ".join(sorted(s["apps"]))[:40] or "—"]

    headers = ["namespace", "cmd", "shape", "execs", "total s", "share", "avg ms", "max ms",
               "docs ret/exec", "docs exam/ret", "keys exam/ret", "apps"]
    out.append(f"### By total execution time (top {top})\n")
    out.append(table(headers, [row(s) for s in sorted(shapes, key=lambda s: -s["totalExecMicros_sum"])[:top]]))
    out.append(f"\n### By execution count (top {top})\n")
    out.append(table(headers, [row(s) for s in sorted(shapes, key=lambda s: -s["execCount"])[:top]]))
    examined = [s for s in shapes if _metric(s, "docsExamined") is not None]
    if examined:
        out.append(f"\n### Most documents examined (top {top}) — candidates for better indexes\n")
        out.append(table(headers, [row(s) for s in sorted(examined, key=lambda s: -s["docsExamined_sum"])[:top]]))
    else:
        out.append("\n_docsExamined / keysExamined are not reported by this server version (added in 8.0)._\n")
    return out


# ----------------------------------------------------------------------------- render

def _capped(rows: List[List[Any]], limit: Optional[int]) -> Tuple[List[List[Any]], str]:
    if limit is None or len(rows) <= limit:
        return rows, ""
    return rows[:limit], f"\n_Showing the largest {limit} of {len(rows)}; rerun with --full-lists for all._\n"


def render(paths: List[str], top: int = 20, full_lists: bool = False) -> str:
    list_limit = None if full_lists else top * 5
    caps = [load(p) for p in paths]
    a = Analysis(caps)
    out: List[str] = []
    h0 = caps[-1].header
    s0 = h0["summary"]
    out.append(f"# mongo-survey report\n")
    out.append(f"MongoDB {s0['version']} {s0['topology']}, "
               f"{'Atlas' if s0['atlas']['isAtlas'] else 'not Atlas'}, "
               f"{s0['members']} data-bearing members, {s0['namespaces']} namespaces.\n")

    out.append("## Captures\n")
    out.append(table(
        ["file", "command", "started", "cluster access", "sample window", "errors"],
        [[c.path.rsplit("/", 1)[-1], c.header["command"], c.header["startedAt"],
          c.header["summary"]["access"]["mode"],
          f"{c.header['options']['cache_duration']:g}s / {c.header['options']['cache_interval']:g}s",
          len(c.footer["errors"]) if c.footer else "TRUNCATED (no footer)"] for c in caps]))

    out.append("## Coverage\n")
    out.append("Which members actually returned data. An index is never called unused "
               "unless every member that should have answered did.\n\n")
    rows = []
    for c in caps:
        if not c.footer:
            rows.append([c.path.rsplit("/", 1)[-1], "—", "capture truncated; coverage unknown", ""])
            continue
        for kind, k in c.footer["coverage"]["byKind"].items():
            rows.append([c.path.rsplit("/", 1)[-1], kind, f"{k['covered']}/{k['expected']}",
                         ", ".join(g["host"] for g in k["gaps"]) or "—"])
        g = c.footer["coverage"]["indexStatsNamespaceGaps"]
        rows.append([c.path.rsplit("/", 1)[-1], "$indexStats per namespace",
                     f"{len(g)} namespace(s) incomplete", ", ".join(x["ns"] for x in g[:5]) + (" …" if len(g) > 5 else "")])
    out.append(table(["capture", "data", "covered", "missing"], rows))
    errs = [e for c in caps if c.footer for e in c.footer["errors"]]
    if errs:
        out.append("\n### Command errors\n")
        grouped: Dict[Tuple[str, str, Any], int] = defaultdict(int)
        for e in errs:
            grouped[(e["section"] + "/" + e["subsection"], (e.get("error") or {}).get("codeName") or (e.get("error") or {}).get("type"),
                     (e.get("error") or {}).get("message", "")[:120])] += 1
        out.append(table(["command", "error", "message", "count"],
                         [[k[0], k[1], k[2], n] for k, n in sorted(grouped.items(), key=lambda x: -x[1])]))

    out.append("\n## Nodes (point in time, from the node snapshot)\n")
    out.append("One serverStatus per member at capture time (`collect` only). For node-level time "
               "series (cache pressure, eviction, tickets, replication) use FTDC.\n\n")
    out.append(table(["member", "shard", "state", "version", "uptime", "cache max", "cache used", "dirty",
                      "dhandles", "connections"], a.node_rows()))

    sizes = a.collection_sizes()
    out.append(f"\n## Largest collections (top {top})\n")
    out.append(table(["namespace", "docs", "data size", "storage", "indexes", "free (reusable)",
                      "compressor", "shards with data"],
                     [[o["ns"], num(o["count"]), human_bytes(o["size"]), human_bytes(o["storageSize"]),
                       human_bytes(o["totalIndexSize"]), human_bytes(o["freeStorageSize"]), o["compressor"] or "—",
                       len(o["shards"])] for o in sizes[:top]]))

    rates = a.collection_rates()
    out.append(f"\n## Cache churn by collection (top {top} by bytes read into cache)\n")
    out.append("Summed across all members. High read-into-cache with low residency = the working "
               "set does not fit and pages are being evicted and re-read.\n\n")
    out.append(table(["namespace", "in cache now", "read into cache", "written from cache", "pages requested/s"],
                     [[r["ns"], human_bytes(r["inCache"]), human_rate(r["read"].per_sec),
                       human_rate(r["write"].per_sec), num(r["pages"].per_sec, 1)]
                      for r in sorted(rates, key=lambda r: -(r["read"].per_sec or 0))[:top]]))
    out.append(f"\n## Cache residency by collection (top {top})\n")
    out.append(table(["namespace", "in cache now (all members)", "members"],
                     [[r["ns"], human_bytes(r["inCache"]), len(r["hosts"])]
                      for r in sorted(rates, key=lambda r: -r["inCache"])[:top]]))

    out.append(f"\n## Operations by collection (top {top} by reads/s)\n")
    out.append("From per-collection latencyStats. Secondaries count reads served to clients; "
               "replicated writes are not counted as writes there.\n\n")
    def avg_ms(r):
        ops = r["reads"].delta
        return None if not ops else r["readLat"].delta / ops / 1000
    out.append(table(["namespace", "reads/s", "writes/s", "avg read latency (ms)", "collection scans/s"],
                     [[r["ns"], num(r["reads"].per_sec, 1), num(r["writes"].per_sec, 1), num(avg_ms(r), 2),
                       num(r["scans"].per_sec, 2)]
                      for r in sorted(rates, key=lambda r: -(r["reads"].per_sec or 0))[:top]]))
    out.append(f"\n### By writes/s (top {top})\n")
    out.append(table(["namespace", "writes/s", "reads/s"],
                     [[r["ns"], num(r["writes"].per_sec, 1), num(r["reads"].per_sec, 1)]
                      for r in sorted(rates, key=lambda r: -(r["writes"].per_sec or 0))[:top]]))

    irates = a.index_cache_rates()
    out.append(f"\n## Cache churn by index (top {top})\n")
    out.append(table(["namespace", "index", "in cache now", "read into cache", "pages requested/s"],
                     [[r["ns"], r["name"], human_bytes(r["inCache"]), human_rate(r["read"].per_sec),
                       num(r["pages"].per_sec, 1)]
                      for r in sorted(irates, key=lambda r: -(r["read"].per_sec or 0))[:top]]))

    out.extend(render_cumulative(a.cumulative(), top))

    out.extend(render_query_stats(caps, top))

    usage = a.index_usage()
    unused = [u for u in usage if index_verdict(u) == "unused"]
    unknown = [u for u in usage if index_verdict(u) == "unknown"]
    sec_only = [u for u in usage if index_verdict(u) == "secondary_only"]
    out.append("\n## Index usage\n")
    out.append(f"{len(usage)} indexes observed. Ops are $indexStats counters since each member's "
               "restart or the index's creation (the `since` column is the newest such start, i.e. the "
               "shortest observation window). $indexStats counts query use only: an index can show cache "
               "activity from writes (index maintenance) and still have zero ops. Unique and TTL indexes "
               "do work that $indexStats does not count; check the flags column before dropping.\n\n")
    started = max(c.header["startedAt"] for c in caps)
    for u in unused:
        u["days"] = (started - u["since"]).total_seconds() / 86400
    settled = [u for u in unused if u["days"] >= MIN_OBSERVATION_DAYS]
    recent = [u for u in unused if u["days"] < MIN_OBSERVATION_DAYS]
    out.append(f"### Unused on every member for at least {MIN_OBSERVATION_DAYS} days ({len(settled)})\n")
    rows, note = _capped([[u["ns"], u["name"], human_bytes(u["size"]), u["hosts"], f"{u['days']:,.0f}", _flags(u["spec"])]
                          for u in sorted(settled, key=lambda u: -(u["size"] or 0))], list_limit)
    out.append(table(["namespace", "index", "size", "members", "days observed", "flags"], rows) + note)
    if recent:
        out.append(f"\n### Zero ops, but counters too recent to judge ({len(recent)}, "
                   f"{human_bytes(sum(u['size'] or 0 for u in recent))})\n")
        out.append(f"A member holding these restarted (or the index was built) less than {MIN_OBSERVATION_DAYS} days "
                   "before the capture, so its counters cover only that time. Collect again after a full business "
                   "cycle before acting on them.\n\n")
        rows, note = _capped([[u["ns"], u["name"], human_bytes(u["size"]), u["hosts"], f"{u['days']:,.1f}", _flags(u["spec"])]
                              for u in sorted(recent, key=lambda u: -(u["size"] or 0))], list_limit)
        out.append(table(["namespace", "index", "size", "members", "days observed", "flags"], rows) + note)
    if unknown:
        out.append(f"\n### Zero ops but coverage incomplete — not safe to judge ({len(unknown)})\n")
        rows, note = _capped([[u["ns"], u["name"], u["hosts"]] for u in unknown], list_limit)
        out.append(table(["namespace", "index", "members seen"], rows) + note)
    out.append(f"\n### Used only on secondaries ({len(sec_only)}) — dropping these would break secondary reads\n")
    out.append("Member roles are as of capture time; an election since the counters started "
               "can make a former primary's usage appear here.\n\n")
    rows, note = _capped([[u["ns"], u["name"], num(u["secondaryOps"]), ", ".join(u["usedOn"])]
                          for u in sorted(sec_only, key=lambda u: -u["secondaryOps"])], list_limit)
    out.append(table(["namespace", "index", "secondary ops", "used on"], rows) + note)
    out.append(f"\n### Busiest indexes during the sample window (top {top})\n")
    out.append(table(["namespace", "index", "ops in window", "ops total", "size"],
                     [[u["ns"], u["name"], num(u["windowOps"]), num(u["ops"]), human_bytes(u["size"])]
                      for u in sorted(usage, key=lambda u: -u["windowOps"])[:top] if u["windowOps"]]))

    if a.resets:
        out.append(f"\n_Note: {a.resets} counter decrease(s) (member restart between samples) were excluded "
                   "from rate calculations._\n")
    return "\n".join(out)


def render_cumulative(cum: Dict[str, Any], top: int) -> List[str]:
    out = [f"\n## Cache reads since the handle opened (cumulative, top {top})\n"]
    if not cum["collections"]:
        out.append("_No WiredTiger collection statistics in the capture._\n")
        return out
    out.append("WiredTiger's per-table counters as totals, summed across members. They count from when the table's "
               "data handle was last opened: the member's restart, the table's creation, or a reopen after the sweep "
               "server closed it as idle. The node table shows how many handles the sweep closed and how much of the "
               "member's own `bytes read into cache` (since restart) the per-table totals still account for; near "
               "100% means the totals cover the whole uptime. Bytes are uncompressed (in-memory) sizes.\n\n")
    out.append(table(["member", "state", "uptime", "handles closed by sweep", "read into cache (node)",
                      "per-table totals", "share of node"],
                     [[n["host"], n["state"] or "", f"{n['uptimeSec'] / 86400:.1f} d", num(n["sweepDhandlesClosed"]),
                       human_bytes(n["nodeReadIntoCacheBytes"]), human_bytes(n["tablesReadIntoCacheBytes"]),
                       "—" if n["tablesShareOfNode"] is None else f"{n['tablesShareOfNode']:.0%}"]
                      for n in cum["nodes"]]))
    total = sum(r["read"] for r in cum["collections"])
    out.append(f"\n### Collections by bytes read into cache (top {top})\n")
    out.append("`× size` is bytes read into cache on a member divided by the collection's uncompressed data size on "
               "that member, averaged over members: how many times over the collection was read back in. A small "
               "collection with a very large multiple keeps getting evicted between reads.\n\n")
    out.append(table(["namespace", "read into cache", "share", "primary", "secondaries", "× size", "written from cache",
                      "pages read in", "in cache now"],
                     [[r["ns"], human_bytes(r["read"]), f"{r['read'] / total:.1%}" if total else "—",
                       human_bytes(r["readPrimary"]), human_bytes(r["readSecondaries"]),
                       num(r["readPerMemberSizeMultiple"]), human_bytes(r["written"]), num(r["pagesRead"]),
                       human_bytes(r["inCache"])] for r in cum["collections"][:top]]))
    itotal = sum(r["read"] for r in cum["indexes"])
    out.append(f"\n### Indexes by bytes read into cache (top {top})\n")
    out.append(table(["namespace", "index", "read into cache", "share of index reads", "written from cache",
                      "in cache now"],
                     [[r["ns"], r["name"], human_bytes(r["read"]), f"{r['read'] / itotal:.1%}" if itotal else "—",
                       human_bytes(r["written"]), human_bytes(r["inCache"])] for r in cum["indexes"][:top]]))
    return out


def _flags(spec: Dict[str, Any]) -> str:
    f = []
    for k in ("unique", "sparse", "hidden"):
        if spec.get(k):
            f.append(k)
    if "partialFilterExpression" in spec:
        f.append("partial")
    if "expireAfterSeconds" in spec:
        f.append(f"TTL {spec['expireAfterSeconds']}s")
    return ", ".join(f)


# ----------------------------------------------------------------------------- JSON summary

JSON_SCHEMA_VERSION = 1


def summary(paths: List[str]) -> Dict[str, Any]:
    """The report as data (every row, no top-N cut): for tools and agents.

    Units are in the key names (Bytes, Bps = bytes/s, PerSec, Ms, Sec). A metric
    that the source did not report is null, never 0.
    """
    from . import __version__

    caps = [load(p) for p in paths]
    a = Analysis(caps)
    captures, coverage, errors = [], [], []
    for c in caps:
        h, name = c.header, os.path.basename(c.path)
        captures.append({
            "file": name, "command": h["command"], "startedAt": h["startedAt"], "toolVersion": h.get("toolVersion"),
            "topology": h["summary"]["topology"], "version": h["summary"]["version"],
            "isAtlas": h["summary"]["atlas"]["isAtlas"], "access": h["summary"]["access"]["mode"],
            "members": h["summary"]["members"], "namespaces": h["summary"]["namespaces"],
            "cacheDurationSec": h["options"]["cache_duration"], "cacheIntervalSec": h["options"]["cache_interval"],
            "complete": c.footer is not None, "errorCount": len(c.footer["errors"]) if c.footer else None,
        })
        if c.footer is None:
            continue
        cov = c.footer["coverage"]
        for kind, k in cov["byKind"].items():
            coverage.append({"capture": name, "kind": kind, "covered": k["covered"], "expected": k["expected"],
                             "missingHosts": [g["host"] for g in k["gaps"]]})
        coverage.append({"capture": name, "kind": "indexstats_per_namespace",
                         "incompleteNamespaces": [g["ns"] for g in cov["indexStatsNamespaceGaps"]]})
        for e in c.footer["errors"]:
            err = e.get("error") or {}
            errors.append({"capture": name, "command": f"{e['section']}/{e['subsection']}", "host": e.get("host"),
                           "code": err.get("code"), "codeName": err.get("codeName") or err.get("type"),
                           "message": (err.get("message") or "")[:300]})

    def ms_avg(r):
        return None if not r["reads"].delta else r["readLat"].delta / r["reads"].delta / 1000

    heat = [{"ns": r["ns"], "members": len(r["hosts"]), "inCacheBytes": r["inCache"],
             "readIntoCacheBps": r["read"].per_sec, "writtenFromCacheBps": r["write"].per_sec,
             "pagesRequestedPerSec": r["pages"].per_sec, "readsPerSec": r["reads"].per_sec,
             "writesPerSec": r["writes"].per_sec, "avgReadLatencyMs": ms_avg(r),
             "collScansPerSec": r["scans"].per_sec}
            for r in a.collection_rates()]
    iheat = [{"ns": r["ns"], "index": r["name"], "inCacheBytes": r["inCache"], "readIntoCacheBps": r["read"].per_sec,
              "writtenFromCacheBps": r["write"].per_sec, "pagesRequestedPerSec": r["pages"].per_sec}
             for r in a.index_cache_rates()]
    started = max(c.header["startedAt"] for c in caps)
    indexes = [{"ns": u["ns"], "index": u["name"], "key": u["key"], "verdict": index_verdict(u),
                "sizeBytes": u["size"], "ops": u["ops"], "opsInWindow": u["windowOps"], "primaryOps": u["primaryOps"],
                "secondaryOps": u["secondaryOps"], "membersReporting": u["hosts"], "usedOn": u["usedOn"],
                "countingSince": u["since"], "coverageComplete": not u["incomplete"],
                "observedDays": round((started - u["since"]).total_seconds() / 86400, 2) if u["since"] else None,
                "unique": bool(u["spec"].get("unique")), "sparse": bool(u["spec"].get("sparse")),
                "hidden": bool(u["spec"].get("hidden")), "partial": "partialFilterExpression" in u["spec"],
                "ttlSeconds": u["spec"].get("expireAfterSeconds")}
               for u in a.index_usage()]
    shapes, own = visible_shapes(caps)
    qs = [{"ns": f"{s['shape'].get('cmdNs', {}).get('db')}.{s['shape'].get('cmdNs', {}).get('coll')}",
           "command": s["shape"].get("command"), "queryShapeHash": s["queryShapeHash"], "shape": s["shape"],
           "execCount": s["execCount"],
           "totalExecSec": s["totalExecMicros_sum"] / 1e6,
           "avgExecMs": s["totalExecMicros_sum"] / s["execCount"] / 1000 if s["execCount"] else None,
           "maxExecMs": None if s["totalExecMicros_max"] is None else s["totalExecMicros_max"] / 1000,
           "docsReturned": s["docsReturned_sum"], "docsExamined": _metric(s, "docsExamined"),
           "keysExamined": _metric(s, "keysExamined"), "apps": sorted(s["apps"]),
           "readPreferences": sorted(s["readPreferences"]), "hosts": len(s["hosts"]),
           "firstSeen": s["firstSeen"], "latestSeen": s["latestSeen"]}
          for s in sorted(shapes, key=lambda s: -s["totalExecMicros_sum"])]
    return {
        "tool": "mongo-survey", "reportSchemaVersion": JSON_SCHEMA_VERSION, "reportToolVersion": __version__,
        "captures": captures, "coverage": coverage, "errors": errors,
        "nodes": a.node_state(),
        "collections": [{**{k: o[k] for k in ("ns", "count", "size", "storageSize", "totalIndexSize", "freeStorageSize",
                                              "compressor")}, "shardsWithData": sorted(o["shards"])}
                        for o in a.collection_sizes()],
        "collectionHeat": sorted(heat, key=lambda r: -(r["readIntoCacheBps"] or 0)),
        "indexHeat": sorted(iheat, key=lambda r: -(r["readIntoCacheBps"] or 0)),
        "cacheCumulative": _cumulative_json(a.cumulative()),
        "indexes": indexes,
        "queryStats": {"collected": any(c.query_stats for c in caps),
                       "hashedIdentifiers": any(c.query_stats_hashed for c in caps),
                       "excludedOwnShapes": own, "shapes": qs},
        "counterResets": a.resets,
    }


def _cumulative_json(cum: Dict[str, Any]) -> Dict[str, Any]:
    return {
        "nodes": cum["nodes"],
        "collections": [{"ns": r["ns"], "members": r["members"], "readIntoCacheBytes": r["read"],
                         "readIntoCachePrimaryBytes": r["readPrimary"],
                         "readIntoCacheSecondariesBytes": r["readSecondaries"],
                         "readPerMemberSizeMultiple": r["readPerMemberSizeMultiple"],
                         "writtenFromCacheBytes": r["written"], "pagesRequested": r["pagesRequested"],
                         "pagesReadIntoCache": r["pagesRead"], "inCacheBytes": r["inCache"]}
                        for r in cum["collections"]],
        "indexes": [{"ns": r["ns"], "index": r["name"], "readIntoCacheBytes": r["read"],
                     "writtenFromCacheBytes": r["written"], "pagesRequested": r["pagesRequested"],
                     "inCacheBytes": r["inCache"]} for r in cum["indexes"]],
    }


def _iso_dates(v: Any) -> Any:
    if isinstance(v, dt.datetime):
        if v.tzinfo is None:
            v = v.replace(tzinfo=dt.timezone.utc)
        return v.astimezone(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.") + f"{v.microsecond // 1000:03d}Z"
    if isinstance(v, dict):
        return {k: _iso_dates(x) for k, x in v.items()}
    if isinstance(v, (list, tuple)):
        return [_iso_dates(x) for x in v]
    return v


def write_summary(paths: List[str], out_path: str) -> None:
    import json
    from bson import json_util
    from bson.json_util import JSONMode, JSONOptions

    doc = _iso_dates(summary(paths))
    # Dates are ISO-8601 UTC strings; any other BSON-specific value (inside a query shape) stays
    # relaxed Extended JSON.
    text = json_util.dumps(doc, json_options=JSONOptions(json_mode=JSONMode.RELAXED), indent=1)
    json.loads(text)  # must be valid JSON for any consumer
    with open(out_path, "w") as f:
        f.write(text + "\n")
