#!/usr/bin/env python3
"""Linux-only, direct Docker network benchmark with sampled cgroup/process metrics."""
import argparse
import json
import os
import pathlib
import platform
import statistics
import subprocess
import threading
import time
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parents[1]
OUT = ROOT / "benchmark-results"
os.chdir(ROOT)

def cmd(*args, env=None):
    return subprocess.check_output(args, text=True, env=env).strip()

def compose(*args, env=None):
    return cmd("docker", "compose", *args, env=env)

def read_number(path):
    try:
        return int(path.read_text().strip())
    except (OSError, ValueError):
        return None

def read_pairs(path):
    try:
        return {key: int(value) for key, value in
                (line.split() for line in path.read_text().splitlines())}
    except (OSError, ValueError):
        return {}

def inspect(service):
    cid = compose("ps", "-q", service)
    return json.loads(cmd("docker", "inspect", cid))[0]

def wait_health(service, info):
    address = next(iter(info["NetworkSettings"]["Networks"].values()))["IPAddress"]
    route = "healthz" if service == "onecable" else "health"
    url = f"http://{address}:8080/{route}"
    for _ in range(60):
        try:
            with urllib.request.urlopen(url, timeout=1) as response:
                if response.status == 200:
                    return
        except OSError:
            time.sleep(1)
    raise RuntimeError("Health timeout: " + service)

def cgroup_for(pid):
    try:
        for line in pathlib.Path(f"/proc/{pid}/cgroup").read_text().splitlines():
            if line.startswith("0::"):
                return pathlib.Path("/sys/fs/cgroup") / line[3:].lstrip("/")
    except OSError:
        pass
    return None

def sample(pid, cg, phase):
    rss = None
    try:
        for line in pathlib.Path(f"/proc/{pid}/status").read_text().splitlines():
            if line.startswith("VmRSS:"):
                rss = int(line.split()[1]) * 1024
    except OSError:
        pass
    memory = read_pairs(cg / "memory.stat") if cg else {}
    cpu = read_pairs(cg / "cpu.stat") if cg else {}
    return {
        "phase": phase, "time": time.monotonic(), "rss_bytes": rss,
        "cgroup_bytes": read_number(cg / "memory.current") if cg else None,
        "anon_bytes": memory.get("anon"), "file_bytes": memory.get("file"),
        "socket_bytes": memory.get("sock"), "cpu_usec": cpu.get("usage_usec"),
    }

def median_metric(samples, phase, key):
    values = [s[key] for s in samples if s["phase"] == phase and s[key] is not None]
    return statistics.median(values) if values else None

def trial(variant, service, engine, count, repeat, buffer_size, hold, routing_mode, room_count, delivery_mode, options):
    env = os.environ.copy()
    env["ONECABLE_READ_BUFFER_BYTES"] = buffer_size
    env["ONECABLE_ROUTING"] = routing_mode
    env["ONECABLE_DELIVERY"] = delivery_mode
    env["ONECABLE_SHARED_HEARTBEAT"] = "0"
    env["LAB_ALLOCATOR_PRELOAD"] = ""
    env["ONECABLE_INTERN_SUBSCRIPTIONS"] = "1" if variant == "onecable-interned-strings" else "0"
    write_buffers = {"onecable-write-default": "", "onecable-write-0": "0", "onecable-write-4k": "4096"}
    env["ONECABLE_WRITE_BUFFER_BYTES"] = write_buffers.get(variant, "")
    allocator = variant.removeprefix('onecable-') if variant in ('onecable-glibc','onecable-jemalloc','onecable-mimalloc') else None
    if allocator:
        from allocator import configure, verify
        configure(env, allocator)
    print(f"TRIAL {variant} n={count} repeat={repeat}", flush=True)
    # Keep the other server stopped while measuring this variant.
    compose("stop", "anycable" if service == "onecable" else "onecable", env=env)
    compose("up", "-d", "--no-deps", "--force-recreate", service, env=env)
    info = inspect(service)
    wait_health(service, info)
    allocator_metadata = verify(info["Id"], allocator) if allocator else None
    pid = info["State"]["Pid"]
    cg = cgroup_for(pid)
    samples = []
    for _ in range(3):
        samples.append(sample(pid, cg, "idle"))
        time.sleep(.5)
    runner_name = f"onecable-bench-{os.getpid()}-{variant}-{count}-{repeat}"
    proc = subprocess.Popen(
        ["docker", "compose", "run", "--rm", "--no-deps", "--name", runner_name, "runner",
         str(count), str(hold), engine, str(room_count), json.dumps(options)],
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, env=env)
    state = {"phase": "connect", "result": None, "publish_start": None, "publish_end": None}
    lock = threading.Lock()
    def consume():
        for line in proc.stdout:
            line = line.strip()
            print(line, flush=True)
            with lock:
                if "Holding active subscriptions" in line:
                    state["phase"] = "hold"
                elif "BENCH_WARMUP_START" in line:
                    state["phase"] = "warmup"
                elif "BENCH_PUBLISH_START" in line:
                    state["phase"] = "publish"
                    state["publish_start"] = sample(pid, cg, "publish_start")
                elif "BENCH_PUBLISH_END" in line:
                    state["phase"] = "finish"
                    state["publish_end"] = sample(pid, cg, "publish_end")
                elif "Fan-out and room isolation passed" in line:
                    state["phase"] = "finish"
                if line.startswith("{"):
                    try:
                        result = json.loads(line)
                        if result.get("engine") == engine:
                            state["result"] = result
                    except ValueError:
                        pass
    thread = threading.Thread(target=consume, daemon=True)
    thread.start()
    started = time.monotonic()
    timed_out = False
    while proc.poll() is None:
        with lock:
            phase = state["phase"]
        samples.append(sample(pid, cg, phase))
        if time.monotonic() - started > (360 if count > 1000 else 120):
            timed_out = True
            subprocess.run(["docker", "rm", "-f", runner_name], check=False, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            proc.kill()
            break
        time.sleep(.25)
    proc.wait()
    thread.join(timeout=5)
    for _ in range(60 if allocator else 6):
        samples.append(sample(pid, cg, "post"))
        time.sleep(.5)
    # The hold marker precedes publication by hold seconds; trim its last second.
    held = [s for s in samples if s["phase"] == "hold"]
    if held:
        hold_start = held[0]["time"]
        for s in held:
            if s["time"] >= hold_start + max(0, hold - 1):
                s["phase"] = "publish"
    end_state = json.loads(cmd("docker", "inspect", info["Id"]))[0]["State"]
    result = {"variant": variant, "count": count, "repeat": repeat,
              "allocator_metadata": allocator_metadata,
              "intern_subscriptions": env["ONECABLE_INTERN_SUBSCRIPTIONS"] == "1",
              "write_buffer_override": env["ONECABLE_WRITE_BUFFER_BYTES"] or None,
              "routing": routing_mode if service == "onecable" else None,
              "delivery": delivery_mode if service == "onecable" else None,
              "options": options, "timed_out": timed_out, "oom_killed": end_state.get("OOMKilled"),
              "server_running": end_state.get("Running"),
              "image_id": info["Image"], "exit": proc.returncode,
              "runner": state["result"], "samples": samples}
    summary = {k: result[k] for k in ("variant", "count", "repeat", "image_id", "exit", "runner", "routing", "delivery", "options", "timed_out", "oom_killed", "server_running", "allocator_metadata", "write_buffer_override", "intern_subscriptions")}
    for key in ("rss_bytes", "cgroup_bytes", "anon_bytes", "socket_bytes"):
        for phase in ("idle", "hold", "post"):
            summary[f"{phase}_{key}"] = median_metric(samples, phase, key)
        post = [s[key] for s in samples if s["phase"] == "post" and s[key] is not None]
        summary[f"post_last_{key}"] = statistics.median(post[-6:]) if post else None
        observed = [s[key] for s in samples if s[key] is not None]
        summary[f"sampled_peak_{key}"] = max(observed) if observed else None
    for phase in ("idle", "hold", "post"):
        points = [s for s in samples if s["phase"] == phase and s["cpu_usec"] is not None]
        summary[f"{phase}_cpu_cores"] = (
            (points[-1]["cpu_usec"] - points[0]["cpu_usec"]) / 1e6 /
            (points[-1]["time"] - points[0]["time"]) if len(points) > 1 else None)
    idle = summary["idle_rss_bytes"]
    held = summary["hold_rss_bytes"]
    summary["rss_delta_per_connection_bytes"] = (
        (held - idle) / (count + 1) if idle is not None and held is not None else None)
    start_cpu = (state["publish_start"] or {}).get("cpu_usec")
    end_cpu = (state["publish_end"] or {}).get("cpu_usec")
    summary["publish_cpu_usec"] = end_cpu - start_cpu if start_cpu is not None and end_cpu is not None else None
    result["summary"] = summary
    (OUT / f"{variant}-{count}-{room_count}-rooms-{repeat}.json").write_text(json.dumps(result, indent=2))
    print("BENCH_RESULT " + json.dumps(summary, separators=(",", ":")), flush=True)
    return summary

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--counts", nargs="+", type=int, default=[10,100,1000])
    parser.add_argument("--repeats", type=int, default=1)
    parser.add_argument("--hold", type=int, default=6)
    parser.add_argument("--suite", choices=["buffer", "routing", "serialization", "scale", "compact", "allocator", "write-buffer", "interning", "small-registry", "profiles"], default="buffer")
    parser.add_argument("--rooms", type=int, default=1)
    parser.add_argument("--rounds", type=int)
    parser.add_argument("--payload-bytes", type=int, default=0)
    parser.add_argument("--warmup", action="store_true")
    parser.add_argument("--batch-size", type=int, default=25)
    parser.add_argument("--interval-ms", type=int, default=0)
    parser.add_argument("--open-loop-rate", type=int, default=0)
    parser.add_argument("--max-inflight", type=int, default=64)
    args = parser.parse_args()
    if platform.system() != "Linux" or not pathlib.Path("/sys/fs/cgroup/cgroup.controllers").exists():
        raise SystemExit("This sampler requires Linux with cgroup v2.")
    if not 4 <= args.hold <= 60 or args.repeats < 1:
        parser.error("hold must be 4..60 seconds; repeats must be positive")
    OUT.mkdir(exist_ok=True)
    metadata = {"commit": cmd("git", "rev-parse", "HEAD"),
                "kernel": platform.release(), "arch": platform.machine(),
                "cpu": cmd("lscpu"), "docker": cmd("docker", "version"),
                "compose": cmd("docker", "compose", "version")}
    (OUT / "environment.json").write_text(json.dumps(metadata, indent=2))
    print("BENCH_ENV " + json.dumps(metadata), flush=True)
    variants = [("onecable-128k", "onecable", "Onecable", "131072"),
                ("onecable-4k", "onecable", "Onecable", "4096"),
                ("anycable-oss", "anycable", "AnyCable", "")]
    if args.suite == "routing":
        variants = [("onecable-global", "onecable", "Onecable", "4096"),
                    ("onecable-indexed", "onecable", "Onecable", "4096"),
                    ("anycable-oss", "anycable", "AnyCable", "")]
    if args.suite == "serialization":
        variants = [("onecable-individual", "onecable", "Onecable", "4096"),
                    ("onecable-shared", "onecable", "Onecable", "4096"),
                    ("anycable-oss", "anycable", "AnyCable", "")]
    if args.suite == "profiles":
        variants = [(name, "onecable", "Onecable", "4096") for name in ("onecable-indexed", "onecable-indexed-compact", "onecable-low-memory")]
    if args.suite == "small-registry":
        variants = [(name, "onecable", "Onecable", "4096") for name in ("onecable-indexed", "onecable-small-registry")]
    if args.suite == "interning":
        variants = [(f"onecable-{name}-strings", "onecable", "Onecable", "4096") for name in ("owned","interned")]
    if args.suite == "write-buffer":
        variants = [(f"onecable-write-{name}", "onecable", "Onecable", "4096") for name in ("default","0","4k")]
    if args.suite == "allocator":
        variants = [(f"onecable-{name}", "onecable", "Onecable", "4096") for name in ("glibc","jemalloc","mimalloc")]
    if args.suite == "compact":
        variants = [("onecable-indexed", "onecable", "Onecable", "4096"),
                    ("onecable-indexed-compact", "onecable", "Onecable", "4096")]
    if args.suite == "scale":
        variants = [("onecable-baseline", "onecable", "Onecable", "4096"),
                    ("onecable-candidate", "onecable", "Onecable", "4096"),
                    ("anycable-oss", "anycable", "AnyCable", "")]
    options = {"payloadBytes": args.payload_bytes, "warmup": args.warmup, "batchSize": args.batch_size, "intervalMs": args.interval_ms, "openLoopRate": args.open_loop_rate, "maxInflight": args.max_inflight}
    if args.rounds is not None:
        options["rounds"] = args.rounds
    if args.open_loop_rate and (args.rounds is None or args.interval_ms):
        parser.error("open-loop requires explicit rounds and no sequential interval")
    if args.rooms < 1 or any(count < args.rooms for count in args.counts):
        parser.error("rooms must be 1..count")
    results = []
    for count in args.counts:
        for repeat in range(1, args.repeats + 1):
            for variant in variants[repeat % len(variants):] + variants[:repeat % len(variants)]:
                try:
                    results.append(trial(*variant[:3], count, repeat, variant[3], args.hold,
                                         "indexed-low-memory" if variant[0] == "onecable-low-memory" else "indexed-small-registry" if variant[0] == "onecable-small-registry" else "indexed-compact" if variant[0] == "onecable-indexed-compact" else ("indexed" if variant[0] in ("onecable-indexed", "onecable-candidate") or args.suite in ("serialization","allocator","write-buffer","interning") else "global"), args.rooms,
                                         "shared" if variant[0] in ("onecable-shared", "onecable-candidate") or args.suite in ("compact","allocator","write-buffer","interning","small-registry","profiles") else "individual", options))
                except Exception as exc:
                    print(f"BENCH_ERROR {variant[0]} {count}: {exc}", flush=True)
                    results.append({"variant":variant[0],"count":count,"repeat":repeat,"error":str(exc)})
    (OUT / f"summary-{args.suite}-{args.rooms}-rooms.json").write_text(json.dumps(results, indent=2))
    if any(r.get("exit") != 0 or not r.get("runner") or r.get("oom_killed") or not r.get("server_running") for r in results):
        raise SystemExit(1)

if __name__ == "__main__":
    main()
