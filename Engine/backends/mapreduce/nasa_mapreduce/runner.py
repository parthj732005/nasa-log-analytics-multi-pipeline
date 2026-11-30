"""MapReduce backend: Java MapReduce jobs on Hadoop (HDFS + YARN) behind the shared PipelineRunner.

Python only orchestrates. It stages the unchanged raw files in HDFS, submits the Java jobs
(one sub-command of nasa.mr.Driver per ETL stage) and reads the small result files back.
Line numbering, batching, parsing, cleaning and all three queries run inside MapReduce.

    load    hdfs dfs -put (raw .gz, unchanged)  ->  job "ingest" (numbers every raw line)
    parse   job "parse+batch": ordinal n, batch_id = ceil(n/B), shared regex, per-batch counts
    q1      job: (log_date, status_code) -> count, bytes
    q2      job: (path, host) secondary sort -> per-path stats; job: global top 20
    q3      job: (log_date, log_hour, host) secondary sort -> errors, total, rate, error hosts

The runner works from Linux (hadoop on PATH after sourcing env.sh) or from Windows, where every
Hadoop command is sent to a WSL distribution (MR_WSL_DISTRO).
"""
import hashlib
import os
import re
import subprocess
import tempfile
import threading
import time
import uuid
from pathlib import Path, PureWindowsPath

from orchestrator.config import ROOT, _read_env_file
from orchestrator.runner import QUERY_NAMES, PipelineRunner
from orchestrator.spec import MONTHS, PATTERN_FILE

PACKAGE_DIR = Path(__file__).resolve().parent
JAVA_DIR = PACKAGE_DIR / "java"
MAIN_CLASS = "nasa.mr.Driver"

DEFAULTS = {
    # WSL distribution that runs Hadoop when the orchestrator runs on Windows ("" on Linux)
    "MR_WSL_DISTRO": "Ubuntu-nosql" if os.name == "nt" else "",
    # environment file written by start_hadoop.sh (path inside Linux)
    "MR_ENV_SCRIPT": "~/.local/state/nasa-mapreduce/env.sh",
    "MR_HDFS_DIR": "/nasa_mapreduce",      # HDFS working directory (one sub-folder per run)
    "MR_REDUCERS": "2",                    # reducers of the large Q2 per-path job
    "MR_KEEP_HDFS": "0",                   # 1 = keep the run's HDFS folder for inspection
    "MR_VERBOSE": "0",                     # 1 = print every Hadoop log line
}


def setting(name):
    """Environment variable > project .env > default (same precedence as orchestrator.config)."""
    if name in os.environ:
        return os.environ[name]
    return _read_env_file(ROOT / ".env").get(name, DEFAULTS[name])


def linux_path(path, via_wsl):
    """Absolute path as seen by the Hadoop client (C:\\x\\y -> /mnt/c/x/y under WSL)."""
    p = Path(path).resolve()
    if not via_wsl:
        return str(p)
    w = PureWindowsPath(p)
    drive = w.drive.rstrip(":").lower()
    return "/mnt/%s/%s" % (drive, "/".join(w.parts[1:]))


class HadoopError(RuntimeError):
    pass


class HadoopShell:
    """Runs Hadoop CLI commands with the cluster environment (env.sh) loaded."""

    # job id, map/reduce progress, success or failure - the rest goes only to the log file
    _SHOWN = re.compile(r"Running job:|map \d+% reduce \d+%|completed successfully|failed with state"
                        r"|Job failed|Exception|^Error")

    def __init__(self, distro, env_script, verbose=False):
        self.distro = distro
        env = env_script.replace("~/", "$HOME/", 1) if env_script.startswith("~/") else env_script
        self.prefix = ["bash", "-c", '. "%s" && exec "$@"' % env, "nasa-mr"]
        if distro:
            self.prefix = ["wsl", "-d", distro, "-e"] + self.prefix
        self.verbose = verbose
        self.log_path = Path(tempfile.gettempdir()) / "nasa-mapreduce" / (
            "hadoop-%s.log" % time.strftime("%Y%m%d-%H%M%S"))
        self.log_path.parent.mkdir(parents=True, exist_ok=True)

    def _log(self, text):
        with self.log_path.open("a", encoding="utf-8") as fh:
            fh.write(text)

    def run(self, *args, echo=False, check=True):
        """Run one command; return its stdout as bytes. Hadoop's log (stderr) goes to the log file
        and, with echo=True, the job progress lines are printed live."""
        self._log("\n$ %s\n" % " ".join(args))
        proc = subprocess.Popen(self.prefix + list(args), stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        out = []
        reader = threading.Thread(target=lambda: out.append(proc.stdout.read()), daemon=True)
        reader.start()
        tail = []
        for raw in proc.stderr:
            line = raw.decode("utf-8", "replace").replace("\x00", "").rstrip()
            if not line or line.startswith("wsl: "):     # WSL start-up notices (UTF-16 on stderr)
                continue
            self._log(line + "\n")
            tail = (tail + [line])[-25:]
            if self.verbose or (echo and self._SHOWN.search(line)):
                print("  [hadoop] " + line.split(" INFO ", 1)[-1].strip(), flush=True)
        proc.wait()
        reader.join()
        if check and proc.returncode != 0:
            raise HadoopError("command failed (exit %d): %s\n%s\nFull log: %s"
                              % (proc.returncode, " ".join(args), "\n".join(tail[-12:]), self.log_path))
        return out[0] if out else b""

    def ok(self, *args):
        try:
            self.run(*args)
            return True
        except HadoopError:
            return False


class MapReduceRunner(PipelineRunner):
    name = "mapreduce"
    shell = None
    run_dir = None

    # ------------------------------------------------------------------ setup (not timed)
    def prepare(self):
        distro = setting("MR_WSL_DISTRO").strip()
        self.via_wsl = bool(distro)
        self.shell = HadoopShell(distro, setting("MR_ENV_SCRIPT"), setting("MR_VERBOSE") == "1")
        self.reducers = int(setting("MR_REDUCERS"))
        self.keep = setting("MR_KEEP_HDFS") == "1"

        if not self.shell.ok("hdfs", "dfs", "-test", "-d", "/"):
            raise HadoopError("HDFS is not reachable. Start Hadoop first (MapReduce/start_hadoop.sh). "
                              "Log: %s" % self.shell.log_path)
        nodes = self.shell.run("timeout", "60", "yarn", "node", "-list", "-states", "RUNNING", check=False)
        if b"Total Nodes:0" in nodes or b"Total Nodes:" not in nodes:
            raise HadoopError("no running YARN NodeManager. Start Hadoop first (MapReduce/start_hadoop.sh).")

        self.jar = self._ensure_jar()
        tag = "run-%s-%s" % (time.strftime("%Y%m%d-%H%M%S"), uuid.uuid4().hex[:6])
        self.run_dir = "%s/%s" % (setting("MR_HDFS_DIR").rstrip("/"), tag)
        self.shell.run("hdfs", "dfs", "-mkdir", "-p", self.run_dir + "/input")
        print("[INFO] MapReduce: HDFS run folder %s (YARN UI http://127.0.0.1:8088)" % self.run_dir, flush=True)

    def _ensure_jar(self):
        """Compile the Java sources against the cluster's Hadoop once per source version."""
        sources = sorted((JAVA_DIR / "nasa" / "mr").glob("*.java"))
        digest = hashlib.sha256(b"".join(p.read_bytes() for p in sources)).hexdigest()[:12]
        jar = "$MR_STATE_DIR/nasa-mr-%s.jar" % digest
        src = linux_path(JAVA_DIR, self.via_wsl)
        script = (
            'jar_path="%s"; [ -f "$jar_path" ] && { echo "$jar_path"; exit 0; }; '
            'build=$(mktemp -d); '
            'javac -nowarn -encoding UTF-8 -source 8 -target 8 -cp "$(hadoop classpath)" -d "$build" "$1"/nasa/mr/*.java >&2 '
            '&& jar cf "$jar_path" -C "$build" . && rm -rf "$build" && echo "$jar_path"' % jar)
        print("[INFO] MapReduce: checking job jar (built once per source version)...", flush=True)
        out = self.shell.run("bash", "-c", script, "build", src)
        return out.decode().strip().splitlines()[-1]

    # ------------------------------------------------------------------ helpers
    def _job(self, *args):
        return self.shell.run("hadoop", "jar", self.jar, MAIN_CLASS, *args, echo=True).decode("utf-8")

    def _cat(self, hdfs_glob):
        """Read a job's text output; rows are split on LF only (paths may contain U+0085)."""
        data = self.shell.run("hdfs", "dfs", "-cat", hdfs_glob).decode("utf-8")
        return [line.split("\t") for line in data.split("\n") if line]

    # ------------------------------------------------------------------ timed stages
    def load_input(self, files):
        self.file_count = len(files)
        for seq, path in enumerate(files):
            target = "%s/input/%02d_%s" % (self.run_dir, seq, Path(path).name)
            print("[INFO] Staging %s in HDFS (unchanged) ..." % Path(path).name, flush=True)
            # INTEGRATION: `hdfs dfs -put <local path>` cannot read a local path that contains a space
            # (e.g. C:\Users\Parth J\...). The same unchanged bytes are streamed through stdin instead.
            self.shell.run("bash", "-c", 'set -o pipefail; cat "$1" | hdfs dfs -put -f - "$2"', "put-stdin",
                           linux_path(path, self.via_wsl), target)
        print("[INFO] MapReduce job: ingest (number raw lines per file)", flush=True)
        out = self._job("ingest", self.run_dir + "/input", self.run_dir + "/ingest")
        counts = {}
        for line in out.splitlines():
            if line.startswith("NASA_LINES "):
                _, seq, n = line.split()
                counts[int(seq)] = int(n)
        self.file_lines = [counts.get(i, 0) for i in range(len(files))]   # empty file -> 0 lines
        return sum(self.file_lines)

    def parse_and_batch(self):
        offsets, total = [], 0
        for n in self.file_lines:
            offsets.append(total)
            total += n
        print("[INFO] MapReduce job: parse + batch statistics (B=%d)" % self.batch_size, flush=True)
        self._job("parse", self.run_dir + "/ingest", self.run_dir + "/parse", str(self.batch_size),
                  ",".join(map(str, offsets)), linux_path(PATTERN_FILE, self.via_wsl), ",".join(MONTHS))
        rows = self._cat(self.run_dir + "/parse/part-r-*")
        return [{"batch_id": int(b), "record_count": int(r), "malformed_count": int(m)} for b, r, m in rows]

    def run_query(self, query_name):
        if query_name not in QUERY_NAMES:
            raise ValueError(query_name)
        parsed = self.run_dir + "/parse/parsed"
        out = "%s/%s" % (self.run_dir, query_name)
        if query_name == "q1_daily_traffic":
            self._job("q1", parsed, out)
            return [{"log_date": d, "status_code": int(s), "request_count": int(c), "total_bytes": int(b)}
                    for d, s, c, b in self._cat(out + "/part-r-*")]
        if query_name == "q2_top_resources":
            self._job("-D", "nasa.reducers=%d" % self.reducers, "q2", parsed, out)
            return [{"resource_path": p, "request_count": int(c), "total_bytes": int(b),
                     "distinct_host_count": int(h)} for p, c, b, h in self._cat(out + "/top/part-r-*")]
        self._job("q3", parsed, out)
        return [{"log_date": d, "log_hour": int(h), "error_request_count": int(e),
                 "total_request_count": int(t), "error_rate": float(r), "distinct_error_hosts": int(x)}
                for d, h, e, t, r, x in self._cat(out + "/part-r-*")]

    def cancel(self):
        """INTEGRATION: kill every YARN application of the (single-user) cluster. The Hadoop job client that
        is waiting for it then exits with a failure, which the engine records as a cancelled run.
        Safe to call repeatedly."""
        self.cancel_requested = True
        if self.shell is not None:
            self.shell.run(
                "bash", "-c",
                'for a in $(yarn application -list -appStates NEW,SUBMITTED,ACCEPTED,RUNNING 2>/dev/null'
                " | awk '/^application_/ {print $1}'); do yarn application -kill \"$a\" >/dev/null 2>&1; done",
                check=False)

    # ------------------------------------------------------------------ cleanup (not timed)
    def close(self):
        shell, run_dir, self.run_dir = self.shell, self.run_dir, None
        if shell is not None and run_dir and not self.keep:
            shell.run("hdfs", "dfs", "-rm", "-r", "-f", "-skipTrash", run_dir, check=False)
        elif run_dir:
            print("[INFO] MapReduce: HDFS run folder kept: %s" % run_dir, flush=True)
