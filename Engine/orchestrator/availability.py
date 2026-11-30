"""Backend availability checks (setup status, never part of the timed run).

Each check really probes the backend, so the status shown in the CLI / web UI is the actual state:
  mongodb    MongoDB server answers a ping
  pig        Docker daemon is running and the Pig image exists
  hive       HiveServer2 accepts TCP connections on the configured host/port
  mapreduce  the Hadoop environment script exists in the WSL distribution (or locally on Linux)
             and HDFS answers
"""
import os
import socket
import subprocess

from orchestrator.config import load_config
from orchestrator.runner import PIPELINES

PIG_IMAGE_DEFAULT = "nasa-apache-pig:0.18.0"


def _result(name, available, detail):
    return {"name": name, "available": bool(available), "detail": detail}


def check_mysql(cfg=None):
    cfg = cfg or load_config()
    try:
        import pymysql
        con = pymysql.connect(host=cfg.mysql_host, port=cfg.mysql_port, user=cfg.mysql_user,
                              password=cfg.mysql_password, database=cfg.mysql_db, connect_timeout=3)
        con.close()
        return _result("mysql", True, "connected to %s:%d / %s" % (cfg.mysql_host, cfg.mysql_port, cfg.mysql_db))
    except Exception as exc:
        return _result("mysql", False, "MySQL not reachable: %s" % exc)


def check_mongodb(cfg):
    try:
        from pymongo import MongoClient
        client = MongoClient(cfg.mongo_uri, serverSelectionTimeoutMS=2000)
        client.admin.command("ping")
        client.close()
        return _result("mongodb", True, "MongoDB answers on %s" % cfg.mongo_uri)
    except Exception as exc:
        return _result("mongodb", False, "MongoDB not reachable on %s (%s)" % (cfg.mongo_uri, exc.__class__.__name__))


def check_pig(cfg):
    if os.environ.get("PIG_LOCAL") == "1":        # Docker setup: Pig is installed in this container
        import shutil
        found = shutil.which("pig")
        return _result("pig", bool(found), "Pig is installed locally (%s)" % found if found
                       else "PIG_LOCAL=1 but the pig command was not found")
    image = os.environ.get("PIG_IMAGE", PIG_IMAGE_DEFAULT)
    try:
        proc = subprocess.run(["docker", "image", "inspect", image, "--format", "{{.Id}}"],
                              capture_output=True, text=True, timeout=15)
    except FileNotFoundError:
        return _result("pig", False, "Docker is not installed")
    except subprocess.TimeoutExpired:
        return _result("pig", False, "Docker did not answer in time")
    if proc.returncode == 0:
        return _result("pig", True, "Docker is running and image %s exists" % image)
    err = (proc.stderr or "").lower()
    if "daemon" in err or "pipe" in err or "connect" in err:
        return _result("pig", False, "Docker daemon is not running - start Docker Desktop")
    return _result("pig", False, "Pig image %s is missing - build it (see backends/pig/README.md)" % image)


def check_hive(cfg):
    try:
        with socket.create_connection((cfg.hive_host, cfg.hive_port), timeout=2):
            pass
    except OSError:
        return _result("hive", False, "HiveServer2 is not running on %s:%d (start backends/hive/start_local.sh)"
                       % (cfg.hive_host, cfg.hive_port))
    try:
        import pyhive  # noqa: F401
    except ModuleNotFoundError:
        return _result("hive", False, "PyHive is not installed (pip install -r requirements.txt)")
    return _result("hive", True, "HiveServer2 accepts connections on %s:%d" % (cfg.hive_host, cfg.hive_port))


def check_mapreduce(cfg):
    from nasa_mapreduce.runner import HadoopShell, setting
    distro = setting("MR_WSL_DISTRO").strip()
    env_script = setting("MR_ENV_SCRIPT")
    shell = HadoopShell(distro, env_script)
    if distro:
        try:
            listed = subprocess.run(["wsl", "-l", "-q"], capture_output=True, timeout=15).stdout
        except (FileNotFoundError, subprocess.TimeoutExpired):
            return _result("mapreduce", False, "WSL is not available")
        names = [n.strip() for n in listed.decode("utf-16-le", "ignore").replace("\x00", "").splitlines()]
        if distro not in names:
            return _result("mapreduce", False,
                           "WSL distribution '%s' not found (set MR_WSL_DISTRO; found: %s)"
                           % (distro, ", ".join(n for n in names if n) or "none"))
    env_cmd = env_script.replace("~/", "$HOME/", 1) if env_script.startswith("~/") else env_script
    probe = (["wsl", "-d", distro, "-e"] if distro else []) + ["bash", "-c", 'test -f "%s"' % env_cmd]
    try:
        have_env = subprocess.run(probe, capture_output=True, timeout=40).returncode == 0
    except subprocess.TimeoutExpired:
        return _result("mapreduce", False, "WSL did not answer in time")
    if not have_env:
        return _result("mapreduce", False,
                       "Hadoop is not set up (environment script %s missing - run backends/mapreduce/start_hadoop.sh)"
                       % env_script)
    try:
        ok = subprocess.run(shell.prefix + ["hdfs", "dfs", "-test", "-d", "/"], capture_output=True,
                            timeout=60).returncode == 0
    except subprocess.TimeoutExpired:
        return _result("mapreduce", False, "HDFS did not answer in time")
    if not ok:
        return _result("mapreduce", False, "Hadoop is installed but HDFS is not running (start_hadoop.sh)")
    return _result("mapreduce", True, "HDFS answers (distribution '%s')" % (distro or "local"))


CHECKS = {"mongodb": check_mongodb, "pig": check_pig, "hive": check_hive, "mapreduce": check_mapreduce}


def check_backend(name, cfg=None):
    cfg = cfg or load_config()
    if name not in CHECKS:
        raise ValueError("unknown backend '%s'" % name)
    try:
        return CHECKS[name](cfg)
    except Exception as exc:                      # a failing probe must never crash the interface
        return _result(name, False, "availability check failed: %s" % exc)


def check_all(cfg=None):
    """All four probes run in parallel, so the slowest one (e.g. the WSL / HDFS probe) sets the latency."""
    from concurrent.futures import ThreadPoolExecutor
    cfg = cfg or load_config()
    with ThreadPoolExecutor(max_workers=len(PIPELINES)) as pool:
        return list(pool.map(lambda name: check_backend(name, cfg), PIPELINES))
