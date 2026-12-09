import datetime as dt

from mongo_survey.output import CaptureWriter
from mongo_survey.report import Rate, render

T0 = dt.datetime(2026, 1, 1, tzinfo=dt.timezone.utc)


def at(s):
    return T0 + dt.timedelta(seconds=s)


def test_rate_excludes_resets():
    r = Rate()
    r.add_series([(at(0), 100), (at(10), 200), (at(20), 50), (at(30), 150)])
    assert r.delta == 200 and r.seconds == 20 and r.resets == 1
    assert r.per_sec == 10


def test_rate_ignores_missing_points():
    r = Rate()
    r.add_series([(at(0), None), (at(10), 0), (at(20), 40)])
    assert r.per_sec == 4


def _cs(ns, host, t, read, inc, ops, idx_read):
    return {
        "ns": ns, "host": host, "shard": "rs0", "localTime": t,
        "latencyStats": {"reads": {"ops": ops, "latency": ops * 1000}, "writes": {"ops": 0, "latency": 0}},
        "queryExecStats": {"collectionScans": {"total": 0}},
        "storage": {"count": 10, "size": 1000, "storageSize": 500, "totalIndexSize": 100,
                    "freeStorageSize": 0, "indexSizes": {"_id_": 50, "a_1": 50}},
        "blockCompressor": "snappy",
        "wiredTiger": {"cache": {"bytes read into cache": read, "bytes currently in the cache": inc,
                                 "bytes written from cache": 0, "pages requested from the cache": 0,
                                 "pages read into cache": read // 100}},
        "indexes": [{"name": "a_1", "cache": {"bytes read into cache": idx_read,
                                              "bytes currently in the cache": 1,
                                              "bytes written from cache": 0,
                                              "pages requested from the cache": 0}}],
    }


def _idx(host, name, ops):
    return {"name": name, "key": {}, "host": host, "shard": "rs0", "accesses": {"ops": ops, "since": T0}, "spec": {}}


def test_render_end_to_end(tmp_path):
    path = str(tmp_path / "cap.jsonl.gz")
    w = CaptureWriter(path, compress=True)
    members = [{"host": h, "state": s} for h, s in (("p:1", "PRIMARY"), ("s:1", "SECONDARY"))]
    w.write({"type": "header", "command": "collect", "startedAt": T0,
             "options": {"cache_duration": 20, "cache_interval": 10},
             "summary": {"version": "8.0.0", "topology": "replset", "atlas": {"isAtlas": False},
                         "members": 2, "namespaces": 1, "access": {"mode": "direct"}},
             "topology": {"shards": {"rs0": members}, "configServers": []}})
    for sample, secs in enumerate((0, 10, 20)):
        for host in ("p:1", "s:1"):
            w.record("collstats", "full", [_cs("app.c", host, at(secs), read=1000 * secs, inc=5,
                                               ops=10 * secs, idx_read=100 * secs)], sample=sample)
    for phase, ops in (("start", 0), ("end", 0)):
        w.record("indexstats", phase, [_idx("p:1", "_id_", 5), _idx("p:1", "a_1", 0)], ns="app.c")
        w.record("indexstats", phase, [_idx("s:1", "_id_", 0), _idx("s:1", "a_1", ops)], ns="app.c")
    w.write({"type": "footer", "coverage": {"byKind": {}, "indexStatsNamespaceGaps": []}, "errors": []})
    w.close()

    md = render([path], top=5)
    # 2 members x 1000 B/s each
    assert "2.0 KB/s" in md
    # reads: 2 members x 10 ops/s, avg latency 1 ms
    assert "| app.c | 20.0 | 0.0 | 1.00 |" in md
    # a_1 has zero ops on both members and full coverage, but its counters started at T0,
    # the same instant as the capture: too recent to call unused.
    assert "a_1" not in md.split("### Unused on every member")[1].split("###")[0]
    assert "a_1" in md.split("counters too recent to judge")[1].split("###")[0]


def test_secondary_only_index(tmp_path):
    path = str(tmp_path / "cap.jsonl")
    w = CaptureWriter(path, compress=False)
    members = [{"host": "p:1", "state": "PRIMARY"}, {"host": "s:1", "state": "SECONDARY"}]
    w.write({"type": "header", "command": "collect", "startedAt": T0,
             "options": {"cache_duration": 0, "cache_interval": 10},
             "summary": {"version": "8.0.0", "topology": "replset", "atlas": {"isAtlas": False},
                         "members": 2, "namespaces": 1, "access": {"mode": "direct"}},
             "topology": {"shards": {"rs0": members}, "configServers": []}})
    w.record("indexstats", "start", [_idx("p:1", "b_1", 0)], ns="app.c")
    w.record("indexstats", "start", [_idx("s:1", "b_1", 7)], ns="app.c")
    w.write({"type": "footer", "coverage": {"byKind": {}, "indexStatsNamespaceGaps": []}, "errors": []})
    w.close()
    md = render([path])
    sec = md.split("### Used only on secondaries")[1].split("###")[0]
    assert "b_1" in sec and "s:1" in sec
    assert "b_1" not in md.split("### Unused on every member")[1].split("###")[0]


def test_unused_needs_enough_observation_time(tmp_path):
    path = str(tmp_path / "cap.jsonl")
    w = CaptureWriter(path, compress=False)
    w.write({"type": "header", "command": "collect", "startedAt": T0 + dt.timedelta(days=30),
             "options": {"cache_duration": 0, "cache_interval": 10},
             "summary": {"version": "8.0.0", "topology": "replset", "atlas": {"isAtlas": False},
                         "members": 1, "namespaces": 1, "access": {"mode": "direct"}},
             "topology": {"shards": {"rs0": [{"host": "p:1", "state": "PRIMARY"}]}, "configServers": []}})
    old = _idx("p:1", "old_1", 0)                                  # counting since T0: 30 days
    new = _idx("p:1", "new_1", 0)
    new["accesses"]["since"] = T0 + dt.timedelta(days=29)          # 1 day
    w.record("indexstats", "start", [old, new], ns="app.c")
    w.write({"type": "footer", "coverage": {"byKind": {}, "indexStatsNamespaceGaps": []}, "errors": []})
    w.close()
    md = render([path])
    settled = md.split("### Unused on every member")[1].split("###")[0]
    assert "old_1" in settled and "new_1" not in settled
    assert "new_1" in md.split("counters too recent to judge")[1]


def _qs(shape, execs, us, hash_=None):
    d = {"_id": shape, "entries": 1, "execCount": execs, "apps": ["app"], "readPreferences": ["primary"],
         "firstSeen": T0, "latestSeen": T0, "queryShapeHash": hash_}
    for n in ("totalExecMicros", "firstResponseExecMicros", "docsReturned", "keysExamined",
              "docsExamined", "bytesRead", "readTimeMicros", "workingTimeMillis", "cpuNanos"):
        d[f"{n}_sum"] = us if n == "totalExecMicros" else (execs if n == "docsReturned" else 0)
        d[f"{n}_max"] = us
        d[f"{n}_n"] = 0 if n in ("keysExamined", "docsExamined", "bytesRead", "readTimeMicros",
                                 "workingTimeMillis", "cpuNanos") else 1
    for n in ("hasSortStage", "usedDisk", "fromMultiPlanner", "fromPlanCache"):
        d[n] = 0
        d[f"{n}_n"] = 0
    return d


def test_query_shapes_merge_across_hosts_and_keep_field_order(tmp_path):
    from mongo_survey.report import query_shapes, load
    path = str(tmp_path / "cap.jsonl")
    w = CaptureWriter(path, compress=False)
    w.write({"type": "header", "command": "collect", "startedAt": T0,
             "options": {"cache_duration": 0, "cache_interval": 10},
             "summary": {"version": "7.0.0", "topology": "sharded", "atlas": {"isAtlas": True},
                         "members": 0, "namespaces": 0, "access": {"mode": "direct"}},
             "topology": {"shards": {}, "configServers": []}})
    a = {"cmdNs": {"db": "d", "coll": "c"}, "command": "find", "sort": {"x": 1, "y": 1}}
    b = {"cmdNs": {"db": "d", "coll": "c"}, "command": "find", "sort": {"y": 1, "x": 1}}
    w.record("querystats", "shapes", [_qs(a, 10, 1000), _qs(b, 1, 50)], host="m1:1")
    w.record("querystats", "shapes", [_qs(a, 5, 500)], host="m2:1")
    w.write({"type": "footer", "coverage": {"byKind": {}, "indexStatsNamespaceGaps": []}, "errors": []})
    w.close()
    shapes = {str(list(s["shape"]["sort"])): s for s in query_shapes([load(path)])}
    assert len(shapes) == 2                      # different sort order = different shape
    assert shapes["['x', 'y']"]["execCount"] == 15  # summed across mongos
    assert shapes["['x', 'y']"]["hosts"] == {"m1:1", "m2:1"}
    md = render([path])
    assert "not reported by this server version" in md  # docsExamined missing -> not shown as 0


def test_summary_json_verdicts_and_nulls(tmp_path):
    import json
    from mongo_survey.report import summary, write_summary
    path = str(tmp_path / "cap.jsonl.gz")
    w = CaptureWriter(path, compress=True)
    members = [{"host": "p:1", "state": "PRIMARY"}, {"host": "s:1", "state": "SECONDARY"}]
    w.write({"type": "header", "command": "collect", "startedAt": T0, "toolVersion": "0.0.0",
             "options": {"cache_duration": 20, "cache_interval": 10},
             "summary": {"version": "7.0.0", "topology": "replset", "atlas": {"isAtlas": False},
                         "members": 2, "namespaces": 1, "access": {"mode": "direct"}},
             "topology": {"shards": {"rs0": members}, "configServers": []}})
    for sample, secs in enumerate((0, 10, 20)):
        for host in ("p:1", "s:1"):
            w.record("collstats", "full", [_cs("app.c", host, at(secs), read=1000 * secs, inc=5,
                                               ops=10 * secs, idx_read=100 * secs)], sample=sample)
    for host, ops in (("p:1", {"_id_": 3, "a_1": 0, "b_1": 0}), ("s:1", {"_id_": 0, "a_1": 0, "b_1": 4})):
        w.record("indexstats", "start", [_idx(host, n, o) for n, o in ops.items()], ns="app.c")
    w.record("querystats", "shapes", [_qs({"cmdNs": {"db": "app", "coll": "c"}, "command": "find"}, 4, 4000)],
             host="p:1")
    w.write({"type": "footer", "coverage": {"byKind": {"collstats_full": {"covered": 2, "expected": 2, "gaps": []}},
                                            "indexStatsNamespaceGaps": []}, "errors": []})
    w.close()
    d = summary([path])
    v = {(i["index"]): i["verdict"] for i in d["indexes"]}
    assert v == {"_id_": "required", "a_1": "unused", "b_1": "secondary_only"}
    heat = d["collectionHeat"][0]
    assert heat["readIntoCacheBps"] == 2000 and heat["readsPerSec"] == 20
    shape = d["queryStats"]["shapes"][0]
    assert shape["execCount"] == 4 and shape["avgExecMs"] == 1.0
    assert shape["docsExamined"] is None          # not reported by 7.0: null, never 0
    out = tmp_path / "r.json"
    write_summary([path], str(out))
    j = json.loads(out.read_text())
    assert j["reportSchemaVersion"] == 1
    assert j["captures"][0]["startedAt"] == "2026-01-01T00:00:00.000Z"   # dates are plain ISO strings
    assert j["indexes"][0]["countingSince"] == "2026-01-01T00:00:00.000Z"


def _ss(host, read, closed):
    return {"version": "8.0.0", "uptime": 86400 * 2, "localTime": T0,
            "connections": {"current": 1},
            "wiredTiger": {"cache": {"maximum bytes configured": 10_000, "bytes currently in the cache": 1,
                                     "tracked dirty bytes in the cache": 0, "bytes read into cache": read},
                           "data-handle": {"connection data handles currently active": 3,
                                           "connection sweep dhandles closed": closed}}}


def test_cumulative_totals_and_node_share(tmp_path):
    from mongo_survey.report import summary
    path = str(tmp_path / "cap.jsonl")
    w = CaptureWriter(path, compress=False)
    members = [{"host": h, "state": s} for h, s in (("p:1", "PRIMARY"), ("s:1", "SECONDARY"))]
    w.write({"type": "header", "command": "collect", "startedAt": T0,
             "options": {"cache_duration": 10, "cache_interval": 10},
             "summary": {"version": "8.0.0", "topology": "replset", "atlas": {"isAtlas": False},
                         "members": 2, "namespaces": 1, "access": {"mode": "direct"}},
             "topology": {"shards": {"rs0": members}, "configServers": []}})
    w.record("node", "serverStatus", _ss("p:1", read=50_000, closed=0), host="p:1")
    w.record("node", "serverStatus", _ss("s:1", read=200_000, closed=7), host="s:1")
    for sample, secs in enumerate((0, 10)):
        # cumulative: the newest sample counts, earlier ones are not added
        w.record("collstats", "full", [_cs("app.c", "p:1", at(secs), read=40_000 + secs, inc=5, ops=1, idx_read=10_000)],
                 sample=sample)
        w.record("collstats", "full", [_cs("app.c", "s:1", at(secs), read=90_000 + secs, inc=5, ops=1, idx_read=10_000)],
                 sample=sample)
    w.write({"type": "footer", "coverage": {"byKind": {}, "indexStatsNamespaceGaps": []}, "errors": []})
    w.close()

    cum = summary([path])["cacheCumulative"]
    c = cum["collections"][0]
    assert c["readIntoCacheBytes"] == 40_010 + 90_010
    assert c["readIntoCachePrimaryBytes"] == 40_010 and c["readIntoCacheSecondariesBytes"] == 90_010
    # storage.size is 1000 on each member: (40.01 + 90.01) / 2
    assert c["readPerMemberSizeMultiple"] == (40.01 + 90.01) / 2
    nodes = {n["host"]: n for n in cum["nodes"]}
    assert nodes["p:1"]["tablesShareOfNode"] == (40_010 + 10_000) / 50_000
    assert nodes["s:1"]["sweepDhandlesClosed"] == 7 and nodes["s:1"]["tablesShareOfNode"] == 100_010 / 200_000
    assert cum["indexes"][0]["readIntoCacheBytes"] == 20_000
    md = render([path])
    assert "## Cache reads since the handle opened" in md and "| p:1 | PRIMARY | 2.0 d | 0 |" in md
