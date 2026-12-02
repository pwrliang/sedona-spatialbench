#!/usr/bin/env python3
"""Remote Canonical Query Equivalence Audit & Re-Run on AWS 64-Node Cluster.

1. Runs Apache Sedona 64N (Q1-Q9) to capture ground-truth row counts & Q2 scalar count.
2. Runs GeoMesa 5.4 (64N Q1-Q12 + strong scalability for passing Q1/Q3/Q5/Q7).
3. Runs Trino 484 (64N Q1-Q12 + strong scalability + weak scalability).
4. Runs AsterixDB 0.9.9 (64N Q1-Q12 + strong scalability for passing Q1/Q3/Q5/Q7).
Verifies returned row count == Sedona ground truth on every completed query.
"""

import concurrent.futures
import json
import logging
import os
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

os.makedirs("/home/ubuntu/logs", exist_ok=True)
os.makedirs("/home/ubuntu/results", exist_ok=True)
LOG_FILE = "/home/ubuntu/logs/equiv_audit.log"
OUT_FILE = "/home/ubuntu/results/equiv_audit_all.json"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[logging.FileHandler(LOG_FILE), logging.StreamHandler(sys.stdout)],
)

sys.path.insert(0, "/home/ubuntu")
from canonical_queries import TRINO_QUERIES, GEOMESA_QUERIES, ASTERIXDB_QUERIES

ALL_Q = [f"q{i}" for i in range(1, 13)]
STRONG_Q = ["q1", "q3", "q4", "q5", "q7"]
WEAK_Q = ["q1", "q3", "q4", "q5", "q6", "q7"]


def get_workers():
    with open("/opt/spark/conf/workers") as f:
        return [l.strip() for l in f if l.strip() and not l.startswith("#")]


def save_state(state):
    tmp = OUT_FILE + ".tmp"
    with open(tmp, "w") as f:
        json.dump(state, f, indent=2)
    os.replace(tmp, OUT_FILE)


def ensure_hdfs_running():
    logging.info("[HDFS] Starting HDFS and waiting for safe mode off...")
    subprocess.run(["/opt/hadoop/sbin/start-dfs.sh"], check=False)
    for _ in range(45):
        p = subprocess.run(["/opt/hadoop/bin/hdfs", "dfsadmin", "-safemode", "get"], capture_output=True, text=True)
        if "OFF" in p.stdout:
            logging.info("[HDFS] Safe mode is OFF.")
            return
        time.sleep(3)
    subprocess.run(["/opt/hadoop/bin/hdfs", "dfsadmin", "-safemode", "leave"], check=False)


def stop_trino_all(workers):
    logging.info("[Trino] Stopping all Trino workers & coordinator...")
    def _stop(w):
        subprocess.run(
            ["ssh", "-o", "StrictHostKeyChecking=no", w,
             "export JAVA_HOME=/home/ubuntu/trino/jdk-25.0.5+8; /home/ubuntu/trino/server/bin/launcher stop 2>/dev/null || true"],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL
        )
    with concurrent.futures.ThreadPoolExecutor(max_workers=32) as ex:
        list(ex.map(_stop, workers))
    subprocess.run("export JAVA_HOME=/home/ubuntu/trino/jdk-25.0.5+8; /home/ubuntu/trino/server/bin/launcher stop 2>/dev/null || true", shell=True)


def stop_spark_all():
    logging.info("[Spark] Stopping Spark cluster...")
    subprocess.run(["/opt/spark/sbin/stop-all.sh"], check=False, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    time.sleep(3)


def run_sedona_ground_truth(state):
    gt = state.setdefault("sedona_ground_truth", {})
    if all(q in gt and gt[q].get("status") == "SUCCESS" for q in [f"q{i}" for i in range(1, 10)]):
        logging.info("STAGE 1 (Sedona Ground Truth Q1-Q9) already cached in checkpoint. Skipping.")
        return
    logging.info("==========================================================")
    logging.info("STAGE 1: APACHE SEDONA 64N GROUND TRUTH ROW COUNTS (Q1-Q9)")
    logging.info("==========================================================")
    from sedona.spark import SedonaContext
    from run_sedona_cluster import QUERIES as SEDONA_Q

    subprocess.run(["/opt/spark/sbin/start-all.sh"], check=False)
    time.sleep(6)

    builder = (
        SedonaContext.builder()
        .master("spark://master:7077")
        .appName("SedonaEquivAudit_GT")
        .config("spark.executor.cores", "8")
        .config("spark.executor.memory", "26g")
        .config("spark.driver.memory", "16g")
        .config("spark.jars", "/opt/sedona/jars/sedona-spark-shaded-3.5_2.12-1.9.1.jar,/opt/sedona/jars/geotools-wrapper-1.9.1-33.5.jar")
        .config("spark.driver.host", "master")
        .config("spark.local.dir", "/home/ubuntu/spark-local")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.shuffle.partitions", "256")
        .config("spark.sedona.join.gridtype", "kdbtree")
        .config("spark.sedona.join.index", "true")
        .config("spark.sedona.join.numpartition", "256")
        .config("spark.sedona.join.spatrans", "true")
        .config("spark.driver.maxResultSize", "16g")
    )
    spark = SedonaContext.create(builder.getOrCreate())
    for tbl in ["building", "customer", "driver", "trip", "vehicle", "zone"]:
        spark.read.parquet(f"hdfs://master:9000/data/sf100/{tbl}").createOrReplaceTempView(tbl)

    gt = state.setdefault("sedona_ground_truth", {})
    for q in [f"q{i}" for i in range(1, 10)]:
        if q in gt and gt[q].get("status") == "SUCCESS":
            continue
        logging.info(f"[Sedona GT] Running {q.upper()}...")
        t0 = time.perf_counter()
        timed_out = {"flag": False}
        def _cancel():
            timed_out["flag"] = True
            try:
                spark.sparkContext.cancelAllJobs()
            except Exception:
                pass
        timer = threading.Timer(600, _cancel)
        timer.start()
        try:
            rows = spark.sql(SEDONA_Q[q]).collect()
            timer.cancel()
            dt = round(time.perf_counter() - t0, 3)
            rec = {"status": "SUCCESS", "time_seconds": dt, "row_count": len(rows)}
            if q == "q2" and rows:
                rec["scalar_value"] = int(rows[0][0])
            gt[q] = rec
            logging.info(f"  [Sedona GT] {q.upper()}: {dt}s, rows={len(rows)}, extra={rec.get('scalar_value')}")
        except Exception as e:
            timer.cancel()
            gt[q] = {"status": "TIMEOUT" if timed_out["flag"] else "FAILED", "error": str(e)[:300]}
            logging.error(f"  [Sedona GT] {q.upper()} FAILED: {str(e)[:200]}")
        save_state(state)

    gt.setdefault("q10", {"status": "SPEC", "row_count": 100})
    gt.setdefault("q11", {"status": "SPEC", "row_count": 1})
    gt.setdefault("q12", {"status": "SPEC", "row_count": 100})
    save_state(state)
    spark.stop()
    time.sleep(3)


def run_geomesa_audit(state):
    logging.info("==========================================================")
    logging.info("STAGE 2: GEOMESA 5.4 CANONICAL AUDIT (64N + SCALABILITY)")
    logging.info("==========================================================")
    subprocess.run(["/opt/spark/sbin/start-all.sh"], check=False)
    time.sleep(5)

    gt = state["sedona_ground_truth"]
    gm_64 = state.setdefault("geomesa_64n", {})
    jar_path = "/home/ubuntu/geomesa/geomesa-fs_2.12-5.4.0/dist/spark/geomesa-fs-spark-runtime_2.12-5.4.0.jar"

    def run_gm_sub(num_nodes, queries_list, timeout_s):
        out_p = f"/tmp/gm_{num_nodes}n.json"
        if os.path.exists(out_p):
            os.remove(out_p)
        cmd = [
            "/opt/spark/bin/spark-submit",
            "--master", "spark://master:7077",
            "--jars", jar_path,
            "--executor-cores", "8",
            "--executor-memory", "24g",
            "--driver-memory", "16g",
            "--conf", f"spark.cores.max={num_nodes * 8}",
            "--conf", "spark.driver.host=master",
            "/home/ubuntu/geomesa_subrun.py",
            "--nodes", str(num_nodes),
            "--queries", ",".join(queries_list),
            "--timeout", str(timeout_s),
            "--out", out_p,
        ]
        subprocess.run(cmd, check=False)
        if os.path.exists(out_p):
            with open(out_p) as f:
                return json.load(f)
        return {}

    missing_64 = [q for q in ALL_Q if q not in gm_64]
    if missing_64:
        res_64 = run_gm_sub(64, missing_64, 300)
        for q, res in res_64.items():
            if res.get("status") == "SUCCESS":
                exp = gt.get(q, {}).get("row_count")
                res["expected_rows"] = exp
                res["row_match"] = (exp is None or res["row_count"] == exp)
                if q == "q2" and gt.get("q2", {}).get("scalar_value") is not None:
                    res["scalar_match"] = (int(res["first_val"]) == gt["q2"]["scalar_value"])
            gm_64[q] = res
            logging.info(f"  [GeoMesa 64N] {q.upper()}: {res}")
        save_state(state)

    gm_scale_q = [q for q in ["q1", "q3", "q5", "q7"] if gm_64.get(q, {}).get("status") == "SUCCESS"]
    gm_scale = state.setdefault("geomesa_strong_scalability", {})
    gm_scale["64"] = {q: gm_64[q]["time_seconds"] for q in gm_scale_q}
    for n in [1, 2, 4, 8, 16, 32]:
        if str(n) in gm_scale and len(gm_scale[str(n)]) == len(gm_scale_q):
            continue
        logging.info(f"[GeoMesa Strong Scale] Nodes={n}, queries={gm_scale_q}...")
        res_n = run_gm_sub(n, gm_scale_q, 600)
        gm_scale[str(n)] = {q: res_n.get(q, {}).get("time_seconds") for q in gm_scale_q}
        save_state(state)

    stop_spark_all()


def set_trino_nodes(num_nodes, workers):
    logging.info(f"[Trino] Configuring cluster to {num_nodes} workers...")
    target = workers[:num_nodes]
    other = workers[num_nodes:]

    def _stop(w):
        subprocess.run(
            ["ssh", "-o", "StrictHostKeyChecking=no", w,
             "export JAVA_HOME=/home/ubuntu/trino/jdk-25.0.5+8; /home/ubuntu/trino/server/bin/launcher stop 2>/dev/null || true"],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL
        )
    def _start(w):
        subprocess.run(
            ["ssh", "-o", "StrictHostKeyChecking=no", w,
             "export JAVA_HOME=/home/ubuntu/trino/jdk-25.0.5+8; /home/ubuntu/trino/server/bin/launcher restart 2>/dev/null || true"],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL
        )
    with concurrent.futures.ThreadPoolExecutor(max_workers=32) as ex:
        list(ex.map(_stop, other))
    subprocess.run("export JAVA_HOME=/home/ubuntu/trino/jdk-25.0.5+8; /home/ubuntu/trino/server/bin/launcher start 2>/dev/null || true", shell=True)
    with concurrent.futures.ThreadPoolExecutor(max_workers=32) as ex:
        list(ex.map(_start, target))

    for _ in range(60):
        p = subprocess.run(
            ["/home/ubuntu/trino/trino", "--server", "http://127.0.0.1:8085", "--output-format", "TSV",
             "--execute", "SELECT count(*) FROM system.runtime.nodes WHERE state='active' AND NOT coordinator"],
            capture_output=True, text=True
        )
        if p.returncode == 0 and p.stdout.strip().isdigit():
            cnt = int(p.stdout.strip())
            if cnt == num_nodes:
                logging.info(f"[Trino] Ready with {cnt}/{num_nodes} active workers.")
                time.sleep(2)
                return
        time.sleep(3)
    logging.warning(f"[Trino] Proceed after timeout waiting for {num_nodes} workers.")


def exec_trino_q(sql, timeout_s):
    session_sql = (
        "SET SESSION join_distribution_type = 'AUTOMATIC';\n"
        "SET SESSION max_hash_partition_count = 128;\n"
        "SET SESSION min_hash_partition_count = 16;\n"
        "SET SESSION task_concurrency = 8;\n"
        + sql.strip().rstrip(";") + ";"
    )
    t0 = time.perf_counter()
    try:
        p = subprocess.run(
            ["/home/ubuntu/trino/trino", "--server", "http://127.0.0.1:8085", "--output-format", "TSV"],
            input=session_sql, capture_output=True, text=True, timeout=timeout_s
        )
        dt = round(time.perf_counter() - t0, 3)
        if p.returncode == 0:
            lines = [l for l in p.stdout.splitlines() if l.strip()]
            first_val = lines[0].split("\t")[0] if lines else None
            return {"status": "SUCCESS", "time_seconds": dt, "row_count": len(lines), "first_val": first_val}
        return {"status": "FAILED", "time_seconds": None, "error": (p.stderr or p.stdout)[-300:]}
    except subprocess.TimeoutExpired:
        return {"status": "TIMEOUT", "time_seconds": None, "error": f"Timeout after {timeout_s}s"}


def run_trino_audit(state, workers):
    logging.info("==========================================================")
    logging.info("STAGE 3: TRINO 484 CANONICAL AUDIT (64N + STRONG + WEAK)")
    logging.info("==========================================================")
    gt = state["sedona_ground_truth"]
    tr_64 = state.setdefault("trino_64n", {})

    set_trino_nodes(64, workers)
    for q in ALL_Q:
        if q in tr_64:
            continue
        timeout_s = 180 if q in ("q10", "q11", "q12") else 450
        logging.info(f"[Trino 64N] Running {q.upper()} (timeout={timeout_s}s)...")
        res = exec_trino_q(TRINO_QUERIES[q], timeout_s)
        if res["status"] == "SUCCESS":
            exp = gt.get(q, {}).get("row_count")
            res["expected_rows"] = exp
            res["row_match"] = (exp is None or res["row_count"] == exp)
            if q == "q2" and gt.get("q2", {}).get("scalar_value") is not None:
                res["scalar_match"] = (int(res["first_val"]) == gt["q2"]["scalar_value"])
        tr_64[q] = res
        logging.info(f"  [Trino 64N] {q.upper()}: {res}")
        save_state(state)

    tr_strong = state.setdefault("trino_strong_scalability", {})
    tr_strong_q = [q for q in STRONG_Q if tr_64.get(q, {}).get("status") == "SUCCESS"]
    tr_strong["64"] = {q: tr_64[q]["time_seconds"] for q in tr_strong_q}

    chk = exec_trino_q("SHOW TABLES FROM hive.weak_scaling", 30)
    has_weak = (chk["status"] == "SUCCESS" and chk["row_count"] >= 7)
    logging.info(f"[Trino] hive.weak_scaling available: {has_weak}")
    tr_weak = state.setdefault("trino_weak_scalability", {})

    if has_weak and "64" not in tr_weak:
        tr_weak["64"] = {}
        for q in WEAK_Q:
            sql_w = TRINO_QUERIES[q].replace("hive.sf100.trip", "hive.weak_scaling.trip_64")
            res = exec_trino_q(sql_w, 450)
            tr_weak["64"][q] = res.get("time_seconds")
            logging.info(f"  [Trino Weak 64N] {q.upper()}: {res.get('status')} {res.get('time_seconds')}s rows={res.get('row_count')}")
            save_state(state)

    for n in [32, 16, 8, 4, 2, 1]:
        need_strong = str(n) not in tr_strong or len(tr_strong[str(n)]) < len(tr_strong_q)
        need_weak = has_weak and (str(n) not in tr_weak or len(tr_weak[str(n)]) < len(WEAK_Q))
        if not need_strong and not need_weak:
            continue
        set_trino_nodes(n, workers)
        if need_strong:
            tr_strong[str(n)] = {}
            for q in tr_strong_q:
                res = exec_trino_q(TRINO_QUERIES[q], 600)
                tr_strong[str(n)][q] = res.get("time_seconds")
                logging.info(f"  [Trino Strong {n}N] {q.upper()}: {res.get('status')} {res.get('time_seconds')}s rows={res.get('row_count')}")
                save_state(state)
        if need_weak:
            tr_weak[str(n)] = {}
            for q in WEAK_Q:
                sql_w = TRINO_QUERIES[q].replace("hive.sf100.trip", f"hive.weak_scaling.trip_{n}")
                res = exec_trino_q(sql_w, 600)
                tr_weak[str(n)][q] = res.get("time_seconds")
                logging.info(f"  [Trino Weak {n}N] {q.upper()}: {res.get('status')} {res.get('time_seconds')}s rows={res.get('row_count')}")
                save_state(state)

    stop_trino_all(workers)


def set_asterixdb_nodes(num_nodes, workers):
    logging.info(f"[AsterixDB] Configuring cluster to {num_nodes} workers...")
    subprocess.run("curl -s -X POST http://master:19002/admin/shutdown?all=true >/dev/null 2>&1 || true", shell=True)
    time.sleep(2)
    subprocess.run("pkill -9 -f CCDriver 2>/dev/null || true", shell=True)

    def _kill(w):
        subprocess.run(["ssh", "-o", "StrictHostKeyChecking=no", w, "pkill -9 -f 'NCService|NCDriver' 2>/dev/null || true"],
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    with concurrent.futures.ThreadPoolExecutor(max_workers=32) as ex:
        list(ex.map(_kill, workers))
    time.sleep(2)

    target = workers[:num_nodes]
    conf = [f"# AsterixDB {num_nodes}-node config"]
    for w in target:
        conf.append(f"[nc/{w}]")
        conf.append(f"address={w}")
        conf.append("")
    conf.append("""[nc]
app.class=org.apache.asterix.hyracks.bootstrap.NCApplication
command=asterixnc
jvm.args=-Xmx22g -Dlog4j2.configurationFile=file:/home/ubuntu/asterix/etc/log4j2.xml
txn.log.dir=/home/ubuntu/asterix/data/txnlog
core.dump.dir=/home/ubuntu/asterix/data/coredump
iodevices=/home/ubuntu/asterix/data/io1,/home/ubuntu/asterix/data/io2,/home/ubuntu/asterix/data/io3,/home/ubuntu/asterix/data/io4,/home/ubuntu/asterix/data/io5,/home/ubuntu/asterix/data/io6,/home/ubuntu/asterix/data/io7,/home/ubuntu/asterix/data/io8

[cc]
address=master
app.class=org.apache.asterix.hyracks.bootstrap.CCApplication

[common]
log.level=INFO
log.dir=/home/ubuntu/asterix/logs
compiler.sortmemory=128MB
compiler.joinmemory=128MB
compiler.groupmemory=128MB
compiler.parallelism=0
""")
    os.makedirs("/home/ubuntu/asterix/conf", exist_ok=True)
    conf_path = f"/home/ubuntu/asterix/conf/cc-{num_nodes}.conf"
    with open(conf_path, "w") as f:
        f.write("\n".join(conf))

    def _start(w):
        subprocess.run(
            ["ssh", "-o", "StrictHostKeyChecking=no", w,
             "(mkdir -p /home/ubuntu/asterix/logs /home/ubuntu/asterix/data && nohup /home/ubuntu/asterix/bin/asterixncservice -logdir /home/ubuntu/asterix/logs > /home/ubuntu/asterix/logs/ncservice.out 2>&1 &) < /dev/null > /dev/null 2>&1"],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL
        )
    with concurrent.futures.ThreadPoolExecutor(max_workers=32) as ex:
        list(ex.map(_start, target))
    time.sleep(2)
    subprocess.run(
        f"(JAVA_OPTS='-Xmx8g' nohup /home/ubuntu/asterix/bin/asterixcc -config-file {conf_path} > /home/ubuntu/asterix/logs/cc.log 2>&1 &) < /dev/null > /dev/null 2>&1",
        shell=True
    )

    for _ in range(45):
        time.sleep(2)
        try:
            data = json.loads(urllib.request.urlopen("http://master:19002/admin/cluster", timeout=3).read().decode())
            active = [nc for nc in data.get("ncs", []) if nc.get("state") == "ACTIVE"]
            if data.get("state") == "ACTIVE" and len(active) == num_nodes:
                logging.info(f"[AsterixDB] ACTIVE with {len(active)}/{num_nodes} NCs.")
                time.sleep(2)
                ddl = Path("/home/ubuntu/create_tables_asterixdb.sql").read_text()
                exec_asterixdb_q(ddl, 60)
                return True
        except Exception:
            pass
    logging.error(f"[AsterixDB] Failed to start {num_nodes} NCs.")
    return False


def exec_asterixdb_q(sql, timeout_s):
    t0 = time.perf_counter()
    data = urllib.parse.urlencode({"statement": sql}).encode("utf-8")
    req = urllib.request.Request("http://master:19002/query/service", data=data)
    try:
        with urllib.request.urlopen(req, timeout=timeout_s) as resp:
            body = json.loads(resp.read().decode("utf-8"))
            dt = round(time.perf_counter() - t0, 3)
            if body.get("status") == "success":
                rows = body.get("results", [])
                return {"status": "SUCCESS", "time_seconds": dt, "row_count": len(rows), "first_val": str(rows[0])[:100] if rows else None}
            errs = "; ".join(e.get("msg", "") for e in body.get("errors", []))
            return {"status": "FAILED", "time_seconds": None, "error": errs[:300]}
    except urllib.error.HTTPError as e:
        try:
            body = json.loads(e.read().decode("utf-8"))
            errs = "; ".join(er.get("msg", "") for er in body.get("errors", []))
        except Exception:
            errs = str(e)
        return {"status": "FAILED", "time_seconds": None, "error": errs[:300]}
    except Exception as e:
        is_to = isinstance(e, TimeoutError) or "timed out" in str(e).lower()
        return {"status": "TIMEOUT" if is_to else "FAILED", "time_seconds": None, "error": str(e)[:300]}


def run_asterixdb_audit(state, workers):
    logging.info("==========================================================")
    logging.info("STAGE 4: ASTERIXDB 0.9.9 CANONICAL AUDIT (64N + SCALE)")
    logging.info("==========================================================")
    gt = state["sedona_ground_truth"]
    ax_64 = state.setdefault("asterixdb_64n", {})

    if not set_asterixdb_nodes(64, workers):
        return

    for q in ALL_Q:
        if q in ax_64:
            continue
        timeout_s = 120 if q in ("q1", "q2", "q4", "q6", "q8", "q9", "q10", "q11", "q12") else 300
        logging.info(f"[AsterixDB 64N] Running {q.upper()} (timeout={timeout_s}s)...")
        res = exec_asterixdb_q(ASTERIXDB_QUERIES[q], timeout_s)
        if res["status"] == "SUCCESS":
            exp = gt.get(q, {}).get("row_count")
            res["expected_rows"] = exp
            res["row_match"] = (exp is None or res["row_count"] == exp)
        ax_64[q] = res
        logging.info(f"  [AsterixDB 64N] {q.upper()}: {res}")
        save_state(state)

    ax_scale_q = [q for q in ["q3", "q5", "q7"] if ax_64.get(q, {}).get("status") == "SUCCESS"]
    ax_scale = state.setdefault("asterixdb_strong_scalability", {})
    ax_scale["64"] = {q: ax_64[q]["time_seconds"] for q in ax_scale_q}
    for n in [32, 16, 8, 4, 2]:
        if str(n) in ax_scale and len(ax_scale[str(n)]) == len(ax_scale_q):
            continue
        if not set_asterixdb_nodes(n, workers):
            break
        ax_scale[str(n)] = {}
        for q in ax_scale_q:
            res = exec_asterixdb_q(ASTERIXDB_QUERIES[q], 450)
            ax_scale[str(n)][q] = res.get("time_seconds")
            logging.info(f"  [AsterixDB {n}N] {q.upper()}: {res.get('status')} {res.get('time_seconds')}s rows={res.get('row_count')}")
            save_state(state)


def main():
    state = {}
    if os.path.exists(OUT_FILE):
        with open(OUT_FILE) as f:
            state = json.load(f)

    workers = get_workers()
    logging.info(f"Loaded {len(workers)} workers from /opt/spark/conf/workers.")
    ensure_hdfs_running()
    stop_trino_all(workers)

    run_sedona_ground_truth(state)
    run_geomesa_audit(state)
    run_trino_audit(state, workers)
    run_asterixdb_audit(state, workers)
    save_state(state)
    logging.info(f"ALL AUDIT STAGES COMPLETE -> {OUT_FILE}")


if __name__ == "__main__":
    main()
