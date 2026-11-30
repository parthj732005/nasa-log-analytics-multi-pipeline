"""MongoDB pipeline.

The Python side only STREAMS the unchanged raw lines into MongoDB (the analogue
of 'hdfs put') and tags each with its ordinal and batch number. Parsing,
validity, per-batch statistics and ALL three queries run inside MongoDB with
the aggregation framework ($regexFind, $group, $sort, ...).

Design notes (see implementation_plan.md):
  * batch = ceil(n / B), n counts every line (malformed included), Jul95 -> Aug95.
  * Q2 / Q3 use two-stage $group so no single document grows large
    ($addToSet cannot spill to disk), and allowDiskUse is set explicitly.
  * No secondary indexes are created (fairness: no tuning advantages).
"""
import gzip

from pymongo import MongoClient

from orchestrator.runner import PipelineRunner
from orchestrator.spec import HOURS, LOG_RE, MONTH_NUMBERS, MONTHS, REQUEST_RE


def _cap(i):
    """i-th capture group of the record regex."""
    return {"$arrayElemAt": ["$m.captures", i]}


def _only_if_valid(expr):
    return {"$cond": ["$valid", expr, None]}


def _req_token(i):
    tok = {"$arrayElemAt": ["$req.captures", i]}
    return _only_if_valid({"$cond": [{"$eq": [tok, ""]}, None, tok]})


def parse_stages():
    """Aggregation stages that turn raw lines into parsed documents."""
    return [
        {"$addFields": {"m": {"$regexFind": {"input": "$text", "regex": LOG_RE}}}},
        {"$addFields": {"mi": {"$cond": [{"$eq": ["$m", None]}, -1,
                                         {"$indexOfArray": [MONTHS, _cap(2)]}]}}},
        {"$addFields": {"valid": {"$and": [{"$ne": ["$m", None]}, {"$gte": ["$mi", 0]}]}}},
        {"$addFields": {"req": {"$cond": ["$valid",
                                          {"$regexFind": {"input": _cap(8), "regex": REQUEST_RE}},
                                          None]}}},
        {"$project": {
            "batch": 1,
            "valid": 1,
            "host": _only_if_valid(_cap(0)),
            "log_date": _only_if_valid({"$concat": [
                _cap(3), "-", {"$arrayElemAt": [MONTH_NUMBERS, "$mi"]}, "-", _cap(1)]}),
            "ts": _only_if_valid({"$concat": [
                _cap(3), "-", {"$arrayElemAt": [MONTH_NUMBERS, "$mi"]}, "-", _cap(1), " ",
                _cap(4), ":", _cap(5), ":", _cap(6)]}),
            "log_hour": _only_if_valid({"$indexOfArray": [HOURS, _cap(4)]}),
            "method": _req_token(0),
            "path": _req_token(1),
            "protocol": _req_token(2),
            "status_code": _only_if_valid({"$toInt": _cap(9)}),
            "bytes": _only_if_valid({"$cond": [
                {"$regexMatch": {"input": {"$ifNull": [_cap(10), ""]}, "regex": r"^\d+$"}},
                {"$toLong": _cap(10)}, 0]}),
        }},
        {"$out": "parsed"},
    ]


Q1 = [
    {"$match": {"valid": True}},
    {"$group": {"_id": {"d": "$log_date", "s": "$status_code"},
                "request_count": {"$sum": 1}, "total_bytes": {"$sum": "$bytes"}}},
    {"$sort": {"_id.d": 1, "_id.s": 1}},
]

Q2 = [
    {"$match": {"valid": True, "path": {"$ne": None}}},
    {"$group": {"_id": {"p": "$path", "h": "$host"}, "n": {"$sum": 1}, "b": {"$sum": "$bytes"}}},
    {"$group": {"_id": "$_id.p", "request_count": {"$sum": "$n"},
                "total_bytes": {"$sum": "$b"}, "distinct_host_count": {"$sum": 1}}},
    {"$sort": {"request_count": -1, "_id": 1}},
    {"$limit": 20},
]

_IS_ERROR = {"$and": [{"$gte": ["$status_code", 400]}, {"$lte": ["$status_code", 599]}]}
Q3 = [
    {"$match": {"valid": True}},
    {"$addFields": {"err": {"$cond": [_IS_ERROR, 1, 0]}}},
    {"$group": {"_id": {"d": "$log_date", "h": "$log_hour", "x": "$host"},
                "n": {"$sum": 1}, "e": {"$sum": "$err"}}},
    {"$group": {"_id": {"d": "$_id.d", "h": "$_id.h"},
                "total": {"$sum": "$n"}, "errors": {"$sum": "$e"},
                "err_hosts": {"$sum": {"$cond": [{"$gt": ["$e", 0]}, 1, 0]}}}},
    {"$addFields": {"error_rate": {"$divide": ["$errors", "$total"]}}},
    {"$sort": {"_id.d": 1, "_id.h": 1}},
]


class MongoRunner(PipelineRunner):
    name = "mongodb"

    def prepare(self):
        self.client = MongoClient(self.cfg.mongo_uri, serverSelectionTimeoutMS=5000)
        self.client.admin.command("ping")
        self.db = self.client[self.cfg.mongo_db]
        self.db.drop_collection("raw")
        self.db.drop_collection("parsed")

    def load_input(self, files):
        raw = self.db["raw"]
        size = self.batch_size
        n = 0
        batch_no = 0
        buf = []

        def flush():
            nonlocal batch_no
            if self.cancel_requested:                       # INTEGRATION: stop ingesting when cancelled
                raise RuntimeError("cancelled by the user")
            if buf:
                raw.insert_many(buf, ordered=False)
                batch_no += 1
                print("[INFO] Batch %d: %d records ingested" % (batch_no, len(buf)), flush=True)
                buf.clear()

        for path in files:
            opener = gzip.open if str(path).endswith(".gz") else open
            print("[INFO] Reading %s..." % path.name, flush=True)
            with opener(path, "rb") as fh:
                for line in fh:
                    n += 1
                    buf.append({"_id": n, "batch": (n - 1) // size + 1,
                                "text": line.decode("latin-1").rstrip("\r\n")})
                    if len(buf) == size:
                        flush()
        flush()
        return n

    def parse_and_batch(self):
        self.db["raw"].aggregate(parse_stages(), allowDiskUse=True)  # $out executes server-side
        stats = self.db["parsed"].aggregate([
            {"$group": {"_id": "$batch", "record_count": {"$sum": 1},
                        "malformed_count": {"$sum": {"$cond": ["$valid", 0, 1]}}}},
            {"$sort": {"_id": 1}},
        ], allowDiskUse=True)
        return [{"batch_id": d["_id"], "record_count": d["record_count"],
                 "malformed_count": d["malformed_count"]} for d in stats]

    def run_query(self, query_name):
        parsed = self.db["parsed"]
        if query_name == "q1_daily_traffic":
            return [{"log_date": d["_id"]["d"], "status_code": d["_id"]["s"],
                     "request_count": d["request_count"], "total_bytes": d["total_bytes"]}
                    for d in parsed.aggregate(Q1, allowDiskUse=True)]
        if query_name == "q2_top_resources":
            return [{"resource_path": d["_id"], "request_count": d["request_count"],
                     "total_bytes": d["total_bytes"], "distinct_host_count": d["distinct_host_count"]}
                    for d in parsed.aggregate(Q2, allowDiskUse=True)]
        if query_name == "q3_hourly_errors":
            return [{"log_date": d["_id"]["d"], "log_hour": d["_id"]["h"],
                     "error_request_count": d["errors"], "total_request_count": d["total"],
                     "error_rate": d["error_rate"], "distinct_error_hosts": d["err_hosts"]}
                    for d in parsed.aggregate(Q3, allowDiskUse=True)]
        raise ValueError(query_name)

    def cancel(self):
        """INTEGRATION: kill the operations this run has in flight on the MongoDB server (the aggregation
        or the insert), so a long stage stops instead of running to the end. Safe to call repeatedly."""
        self.cancel_requested = True
        client = getattr(self, "client", None)
        if client is None:
            return
        try:
            running = client.admin.command({"currentOp": 1, "active": True,
                                            "ns": {"$regex": "^%s\\." % self.cfg.mongo_db}})["inprog"]
            for op in running:
                client.admin.command("killOp", op=op["opid"])
        except Exception:                      # cancelling is best effort; the stage check still applies
            pass

    def close(self):
        if getattr(self, "client", None):
            self.client.close()
