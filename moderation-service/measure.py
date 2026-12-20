"""One-off benchmark for a fresh Docker Compose stack on a disposable runner."""
import json
import os
import subprocess as sp
import time
from pathlib import Path

import httpx
from playwright.sync_api import sync_playwright

results = Path("measurements")
results.mkdir(exist_ok=True)
compose = ["docker", "compose"]
env = dict(os.environ, MODEL_DELAY_MIN_S="0.05", MODEL_DELAY_MAX_S="0.3")
proc = {}
client = httpx.Client(timeout=8)
api_url = "http://127.0.0.1:8000"
prom_url = "http://127.0.0.1:9090"
data = {}


def run(*args, **kwargs):
    return sp.run(args, check=True, text=True, **kwargs)


def launch(name, *args, **kwargs):
    if name in proc:
        proc[name].terminate()
        proc[name].wait(timeout=12)
    with open(name + ".log", "a") as out:
        proc[name] = sp.Popen(["python", "-m", *args], env=dict(env, **kwargs),
                              stdout=out, stderr=sp.STDOUT)


def api(rate=0, slots=32):
    launch("api", "uvicorn", "main:app", "--host", "0.0.0.0", "--no-access-log",
           MODEL_FAILURE_RATE=str(rate), MODEL_MAX_CONCURRENCY=str(slots))
    for _ in range(50):
        try:
            if client.get(api_url + "/health/ready").is_success:
                time.sleep(6)
                return
        except httpx.HTTPError:
            pass
        time.sleep(0.5)
    raise RuntimeError("API did not start")


def query(expr, end):
    response = client.get(prom_url + "/api/v1/query", params={"query": expr, "time": end})
    rows = response.raise_for_status().json()["data"]["result"]
    return rows[0]["value"][1] if rows else None


def seed(n):
    run("python", "-m", "scripts.seed", "--count", str(n))
    return json.loads(Path("load/items.json").read_text())[0]


def capture(name, url):
    with sync_playwright() as pw:
        browser = pw.chromium.launch()
        page = browser.new_page(viewport={"width": 1720, "height": 2100 if name == "dashboard" else 860})
        page.goto(url, wait_until="domcontentloaded")
        if name == "alert":
            page.get_by_text("SimplePredictErrorBudgetBurn", exact=False).first.wait_for(timeout=20000)
        else:
            page.get_by_text("Cache · hit ratio", exact=False).first.wait_for(timeout=30000)
        page.wait_for_timeout(4500)
        print(page.locator("body").inner_text()[:1400])
        page.screenshot(path=str(results / (name + ".png")))
        browser.close()


def load(name, rate, seconds, cold=True, recover=False):
    if cold:
        run(*compose, "exec", "-T", "redis", "redis-cli", "FLUSHALL")
    print("BEGIN", name)
    start = int(time.time()) - 6
    report = results / (name + ".json")
    cmd = [*compose, "run", "--rm", "--no-deps", "--user", str(os.getuid()),
           "-v", str(results.resolve()) + ":/results", "k6", "run", "--quiet",
           "--summary-export=/results/" + report.name, "-e", f"RATE={rate}",
           "-e", f"DURATION={seconds}s", "/scripts/k6.js"]
    run_result = sp.run(cmd, text=True)
    end_run = time.time()
    if run_result.returncode not in (0, 99):
        raise RuntimeError(run_result.returncode)
    if recover:
        recovery = []
        for _ in range(10):
            response = client.post(api_url + "/simple_predict", json={"item_id": probe})
            recovery.append([round(time.time() - end_run, 3), response.status_code,
                             round(response.elapsed.total_seconds() * 1000, 1)])
            time.sleep(.15)
        data[name + "_recovery"] = recovery
    time.sleep(6)
    end = int(time.time())
    span = end - start
    hit = ('sum(increase(cache_requests_total{job="api",result="hit"}[%ds])) / '
           'sum(increase(cache_requests_total{job="api",result=~"hit|miss"}[%ds]))') % (span, span)
    metrics = json.loads(report.read_text())["metrics"]
    data[name] = {
        "from": start, "to": end, "hit_ratio": query(hit, end),
        "peak_model": query('max_over_time(model_in_flight{job="api"}[%ds])' % span, end),
        "peak_db": query('max_over_time(db_connections_in_use{job="api"}[%ds])' % span, end),
        "peak_cpu": query('max_over_time(rate(process_cpu_seconds_total{job="api"}[15s])[%ds:5s])' % span, end),
        "k6": {k: metrics.get(k) for k in ("http_reqs", "http_req_duration", "http_req_failed",
                                          "available", "within_latency_slo", "successful_ms", "dropped_iterations")},
    }
    print("MEASURE", name, data[name])
    save()
    return start, end


def save():
    (results / "summary.json").write_text(json.dumps(data, ensure_ascii=False, indent=2))


try:
    launch("relay", "jobs.outbox_relay")
    launch("worker", "jobs.moderation_worker")
    probe = seed(20000)
    api(.2)
    print("Targets", client.get(prom_url + "/api/v1/targets").json()["data"]["activeTargets"])
    load("fault", 80, 70)
    data["alert"] = client.get(prom_url + "/api/v1/alerts").json()["data"]["alerts"]
    print("ALERT", data["alert"])
    save()
    capture("alert", prom_url + "/alerts")
    api()
    headers = {"X-Request-ID": "hw6-demo-42"}
    task = client.post(api_url + "/async_predict", json={"item_id": probe}, headers=headers)
    print("task", task.text)
    task_id = task.raise_for_status().json()["task_id"]
    for _ in range(25):
        time.sleep(.5)
        status = client.get(api_url + "/moderation_result/" + str(task_id)).json()
        if status["status"] != "pending":
            break
    data["trace"] = {name: [json.loads(line) for line in Path(name + ".log").read_text().splitlines()
                             if "hw6-demo-42" in line] for name in proc}
    print("TRACE", data["trace"], status)
    run(*compose, "stop", "redis")
    print("REDIS STOP", client.get(api_url + "/health/ready").text,
          client.post(api_url + "/simple_predict", json={"item_id": probe}).status_code)
    run(*compose, "up", "-d", "--wait", "redis")
    print("REDIS START", client.get(api_url + "/health/ready").text,
          [client.post(api_url + "/simple_predict", json={"item_id": probe}).status_code for _ in range(2)])
    for rate in (80, 160, 240, 400):
        start, end = load("rate" + str(rate), rate, 30, recover=rate == 400)
    capture("dashboard", "http://127.0.0.1:3000/d/moderation/moderation?"
            f"from={start*1000}&to={end*1000}&kiosk&theme=dark")
    api(slots=0)
    load("unlimited", 400, 30, recover=True)
    seed(1000)
    api()
    load("cold", 80, 30)
    load("warm", 80, 30, cold=False)
    save()
finally:
    for process in proc.values():
        process.terminate()
