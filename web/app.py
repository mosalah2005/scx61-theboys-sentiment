"""Web dashboard for the 4-container cluster (runs inside the master container).

  python -m uvicorn web.app:app --host 0.0.0.0 --port 8000      (the entrypoint does this)

What it does:
  * starts serial / MPI / Ray / Spark runs with the SAME commands as the tests (src/runner.py)
  * receives live events from the workers in every container  (POST /api/event)
  * pushes everything to the browser over a WebSocket            (/ws)
"""
import asyncio
import json
import os
import socket
import sys
import time
import urllib.request
import uuid
from pathlib import Path

from fastapi import FastAPI, HTTPException, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from runner import IMPLS, PY, command  # noqa: E402
from sentiment_common import label  # noqa: E402
from vaderSentiment.vaderSentiment import SentimentIntensityAnalyzer  # noqa: E402

CLUSTER = bool(os.environ.get("MPI_HOSTFILE"))
PORT = int(os.environ.get("WEB_PORT", "8000"))
NODES = ["master", "worker1", "worker2", "worker3"] if CLUSTER else [socket.gethostname()]
EVENTS_URL = f"http://{'master' if CLUSTER else '127.0.0.1'}:{PORT}/api/event"
HISTORY_FILE = ROOT / "results" / "runs.jsonl"
RUN_TIMEOUT = 30 * 60

app = FastAPI(title="SCx61 distributed sentiment")
analyzer = SentimentIntensityAnalyzer()


# ---------------------------------------------------------------- live hub
class Hub:
    """Keeps the open browser connections and sends every event to all of them."""

    def __init__(self):
        self.clients = set()

    async def send(self, msg):
        dead = []
        for ws in list(self.clients):
            try:
                await ws.send_text(json.dumps(msg))
            except Exception:
                dead.append(ws)
        for ws in dead:
            self.clients.discard(ws)


hub = Hub()
state = {"busy": False, "run_id": None, "what": None}
lock = asyncio.Lock()


def load_history():
    if not HISTORY_FILE.exists():
        return []
    rows = []
    for line in HISTORY_FILE.read_text().splitlines():
        try:
            rows.append(json.loads(line))
        except json.JSONDecodeError:
            pass
    return rows[-200:]


def save_history(row):
    HISTORY_FILE.parent.mkdir(exist_ok=True)
    with HISTORY_FILE.open("a") as f:
        f.write(json.dumps(row) + "\n")


# ---------------------------------------------------------------- running jobs
async def run_shell(cmd, run_id, extra_env=None, tag="log"):
    """Run a command, stream its output lines to the browser, return (code, lines)."""
    env = dict(os.environ, **(extra_env or {}))
    proc = await asyncio.create_subprocess_shell(
        cmd, cwd=ROOT, env=env,
        stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.STDOUT)
    lines = []

    async def pump():
        async for raw in proc.stdout:
            line = raw.decode(errors="replace").rstrip()
            if not line:
                continue
            lines.append(line)
            await hub.send({"type": tag, "run_id": run_id, "line": line[-500:]})

    try:
        await asyncio.wait_for(pump(), RUN_TIMEOUT)
        code = await proc.wait()
    except asyncio.TimeoutError:
        proc.kill()
        code = -1
        lines.append("timeout")
    return code, lines


def last_json(lines):
    for line in reversed(lines):
        if line.startswith("{") and '"impl"' in line:
            return json.loads(line)
    return None


async def run_one(impl, workers, dataset, group=None):
    run_id = uuid.uuid4().hex[:8]
    state["run_id"] = run_id
    run_env = {"EVENTS_URL": EVENTS_URL, "RUN_ID": run_id}
    cmd = command(impl, workers, dataset, env=dict(os.environ, **run_env))
    await hub.send({"type": "job_start", "run_id": run_id, "impl": impl, "workers": workers,
                    "dataset": dataset, "cmd": cmd, "group": group, "ts": time.time(),
                    "nodes": NODES[:workers] if impl != "serial" else NODES[:1]})
    t0 = time.time()
    code, lines = await run_shell(cmd, run_id, run_env)
    result = last_json(lines) if code == 0 else None
    if result is None:
        await hub.send({"type": "job_error", "run_id": run_id, "impl": impl,
                        "error": "\n".join(lines[-25:])})
        return None
    result.update(run_id=run_id, dataset=dataset, wall=round(time.time() - t0, 2),
                  ts=time.time(), group=group)
    save_history(result)
    await hub.send({"type": "job_done", "run_id": run_id, "result": result})
    return result


async def guarded(what, coro):
    async with lock:
        state.update(busy=True, what=what)
        await hub.send({"type": "busy", "busy": True, "what": what})
        try:
            await coro
        except Exception as e:  # report, never kill the server
            await hub.send({"type": "job_error", "run_id": state["run_id"], "error": repr(e)})
        finally:
            state.update(busy=False, what=None, run_id=None)
            await hub.send({"type": "busy", "busy": False})


async def compare_all(workers, dataset):
    group = uuid.uuid4().hex[:6]
    results = {}
    for impl in IMPLS:
        r = await run_one(impl, 1 if impl == "serial" else workers, dataset, group)
        if r is None:
            break
        results[impl] = r
    ref = results.get("serial")
    rows = []
    for impl, r in results.items():
        same = ref and all(r[k] == ref[k] for k in ("pos", "neg", "neu", "n"))
        rows.append({"impl": impl, "workers": r["workers"], "pos": r["pos"], "neg": r["neg"],
                     "neu": r["neu"], "seconds": r["seconds"], "nodes": r.get("nodes", []),
                     "status": "REF" if impl == "serial" else ("PASS" if same else "FAIL")})
    await hub.send({"type": "compare_done", "group": group, "rows": rows,
                    "all_pass": len(rows) == len(IMPLS) and all(x["status"] != "FAIL" for x in rows)})


async def run_benchmark(dataset, workers, runs):
    run_id = "bench-" + uuid.uuid4().hex[:6]
    state["run_id"] = run_id
    await hub.send({"type": "bench_start", "run_id": run_id})
    env = {"BENCH_DATA": dataset, "BENCH_WORKERS": " ".join(map(str, workers)),
           "BENCH_RUNS": str(runs)}
    code, lines = await run_shell("bash benchmarks/run_benchmarks.sh", run_id, env, tag="bench_log")
    await hub.send({"type": "bench_done", "run_id": run_id, "ok": code == 0,
                    "summary": read_summary()})


# ---------------------------------------------------------------- API
class RunReq(BaseModel):
    impl: str
    workers: int = Field(2, ge=1, le=4)
    dataset: str = "data/sample/reviews_sample.csv"


class CompareReq(BaseModel):
    workers: int = Field(4, ge=1, le=4)
    dataset: str = "data/sample/reviews_sample.csv"


class GenReq(BaseModel):
    n: int = Field(50000, ge=100, le=1_000_000)


class TextReq(BaseModel):
    text: str = Field(..., min_length=1, max_length=5000)


class BenchReq(BaseModel):
    dataset: str = "data/reviews_big.csv"
    workers: list[int] = [1, 2, 4]
    runs: int = Field(3, ge=1, le=5)


def check_dataset(path):
    p = (ROOT / path).resolve()
    if not str(p).startswith(str(ROOT / "data")) or p.suffix != ".csv" or not p.exists():
        raise HTTPException(400, "unknown dataset")
    return str(p.relative_to(ROOT))


def start(what, coro):
    if state["busy"]:
        coro.close()
        raise HTTPException(409, f"busy: {state['what']}")
    state.update(busy=True, what=what)   # reserve now, so two clicks cannot start two jobs
    asyncio.get_running_loop().create_task(guarded(what, coro))


@app.post("/api/run")
async def api_run(req: RunReq):
    if req.impl not in IMPLS:
        raise HTTPException(400, "impl must be one of " + ", ".join(IMPLS))
    ds = check_dataset(req.dataset)
    workers = 1 if req.impl == "serial" else min(req.workers, len(NODES) if CLUSTER else 4)
    start(f"{req.impl} x{workers}", run_one(req.impl, workers, ds))
    return {"ok": True}


@app.post("/api/compare")
async def api_compare(req: CompareReq):
    ds = check_dataset(req.dataset)
    start(f"compare x{req.workers}", compare_all(req.workers, ds))
    return {"ok": True}


@app.post("/api/benchmarks/run")
async def api_bench(req: BenchReq):
    ds = req.dataset
    if not (ds == "data/reviews_big.csv" and not (ROOT / ds).exists()):
        ds = check_dataset(ds)      # (reviews_big.csv is generated by the script if missing)
    ws = sorted({w for w in req.workers if 1 <= w <= 4}) or [1, 2, 4]
    start("benchmark", run_benchmark(ds, ws, req.runs))
    return {"ok": True}


@app.post("/api/event")
async def api_event(event: dict):
    """Called by the workers in every container (see src/events.py)."""
    await hub.send(event)
    return {"ok": True}


@app.get("/api/state")
async def api_state():
    return {"busy": state["busy"], "what": state["what"], "cluster": CLUSTER, "nodes": NODES,
            "impls": IMPLS}


_dataset_cache = {}


def count_rows(p):
    key = (str(p), p.stat().st_mtime)
    if key not in _dataset_cache:
        with p.open("rb") as f:
            _dataset_cache[key] = max(sum(1 for _ in f) - 1, 0)
    return _dataset_cache[key]


@app.get("/api/datasets")
async def api_datasets():
    files = sorted((ROOT / "data" / "sample").glob("*.csv")) + sorted((ROOT / "data").glob("*.csv"))
    out = []
    for p in files:
        out.append({"path": str(p.relative_to(ROOT)), "rows": count_rows(p),
                    "mb": round(p.stat().st_size / 1e6, 1)})
    return out


@app.post("/api/datasets/generate")
async def api_generate(req: GenReq):
    out = f"data/reviews_{req.n}.csv"
    proc = await asyncio.create_subprocess_exec(
        PY, "data/make_sample.py", "--n", str(req.n), "--out", out, cwd=ROOT,
        stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.STDOUT)
    text = (await proc.communicate())[0].decode()
    if proc.returncode:
        raise HTTPException(500, text[-500:])
    return {"path": out}


@app.post("/api/analyze")
async def api_analyze(req: TextReq):
    s = analyzer.polarity_scores(req.text)
    return {**s, "label": label(s["compound"])}


@app.get("/api/history")
async def api_history():
    return load_history()


def read_summary():
    p = ROOT / "benchmarks" / "summary.csv"
    if not p.exists():
        return []
    lines = p.read_text().strip().splitlines()
    head = lines[0].split(",")
    rows = []
    for line in lines[1:]:
        vals = line.split(",")
        rows.append({h: (v if h == "impl" else float(v)) for h, v in zip(head, vals)})
    return rows


@app.get("/api/benchmarks")
async def api_benchmarks():
    return read_summary()


# ---- cluster health: which containers / services are up
_ray_cache = {"t": 0, "nodes": None}


def tcp_up(host, port, timeout=0.4):
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


def ip_of(host):
    try:
        return socket.gethostbyname(host)
    except OSError:
        return None


def spark_workers():
    if not CLUSTER:
        return None
    try:
        with urllib.request.urlopen("http://master:8080/json/", timeout=1) as r:
            data = json.load(r)
        return sorted(w["host"] for w in data.get("workers", []) if w.get("state") == "ALIVE")
    except Exception:
        return []


def ray_nodes():
    if not CLUSTER:
        return None
    if time.time() - _ray_cache["t"] < 20 and _ray_cache["nodes"] is not None:
        return _ray_cache["nodes"]
    import subprocess
    code = ("import ray, json; ray.init(address='auto', logging_level='ERROR', log_to_driver=False);"
            "print(json.dumps(sorted(n['NodeManagerHostname'] for n in ray.nodes() if n['Alive'])))")
    try:
        out = subprocess.run([PY, "-c", code], capture_output=True, text=True, timeout=20)
        nodes = json.loads(out.stdout.strip().splitlines()[-1])
    except Exception:
        nodes = []
    _ray_cache.update(t=time.time(), nodes=nodes)
    return nodes


@app.get("/api/cluster")
async def api_cluster():
    loop = asyncio.get_running_loop()
    if CLUSTER:
        ssh = await asyncio.gather(*[loop.run_in_executor(None, tcp_up, n, 22) for n in NODES])
    else:
        ssh = [True]
    spark = await loop.run_in_executor(None, spark_workers)
    ray_ = await loop.run_in_executor(None, ray_nodes)
    nodes = []
    for name, up in zip(NODES, ssh):
        nodes.append({"name": name, "up": up,
                      "mpi": up,
                      "ray": True if ray_ is None else name in ray_,
                      "spark": True if spark is None else (name in spark or ip_of(name) in spark)})
    return {"cluster": CLUSTER, "nodes": nodes}


@app.websocket("/ws")
async def ws(websocket: WebSocket):
    await websocket.accept()
    hub.clients.add(websocket)
    try:
        await websocket.send_text(json.dumps({"type": "hello", **(await api_state())}))
        while True:
            await websocket.receive_text()   # keep-alive pings from the page
    except WebSocketDisconnect:
        pass
    finally:
        hub.clients.discard(websocket)


STATIC = Path(__file__).parent / "static"
app.mount("/static", StaticFiles(directory=STATIC), name="static")


@app.get("/")
async def index():
    return FileResponse(STATIC / "index.html")
