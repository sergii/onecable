#!/usr/bin/env python3
"""Sharded single-node capacity probe; no cross-process latency claims."""
import argparse
import json
import os
import pathlib
import platform
import subprocess
import tempfile
import time
import urllib.request
import uuid
from benchmark import OUT, compose, cmd, inspect, wait_health, cgroup_for, sample, median_metric

def put(path, data):
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(data))
    tmp.replace(path)

def wait_files(control, kind, workers, seconds, samples, pid, cg, phase):
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        errors = list(control.glob("*-error.json"))
        if errors:
            raise RuntimeError("; ".join(p.read_text() for p in errors))
        paths = [control / f"{i}-{kind}.json" for i in range(workers)]
        if all(p.exists() for p in paths):
            return [json.loads(p.read_text()) for p in paths]
        samples.append(sample(pid, cg, phase))
        time.sleep(.5)
    raise RuntimeError(f"Timeout waiting for {kind}: {sum(p.exists() for p in paths)}/{workers}")

def trial(service, count, per_shard, rooms, hold, memory, rate=0, duration=10, routing='indexed', allocator=None, intern=False, active_per_shard=None, shared_heartbeat=False):
    workers = count // per_shard
    active_per_shard = per_shard if active_per_shard is None else active_per_shard
    active_count = workers * active_per_shard
    run_id = "scale-" + uuid.uuid4().hex
    env = dict(os.environ, ONECABLE_READ_BUFFER_BYTES="4096", ONECABLE_ROUTING=routing,
               ONECABLE_DELIVERY="shared", ONECABLE_WRITE_BUFFER_BYTES="", LAB_ALLOCATOR_PRELOAD="", ONECABLE_SHARED_HEARTBEAT="1" if shared_heartbeat else "0", ONECABLE_INTERN_SUBSCRIPTIONS="1" if intern else "0", LAB_SERVER_MEMORY=memory, LAB_SERVER_NOFILE="262144")
    if allocator and service == "onecable":
        from allocator import configure, verify
        configure(env, allocator)
    names = []
    samples = []
    rounds = rate * duration if rate else rooms
    result = {"engine": service, "shared_heartbeat": shared_heartbeat if service == "onecable" else None, "intern_subscriptions": intern if service == "onecable" else None, "routing": routing if service == "onecable" else None, "rate": rate, "rounds": rounds, "subscribers": active_count, "idle_connections": count - active_count, "shards": workers,
              "expected_connections": count + workers, "expected_deliveries": sum(active_count // rooms + (seq % rooms < active_count % rooms) for seq in range(rounds)),
              "server_memory_limit": memory, "status": "failed"}
    with tempfile.TemporaryDirectory(prefix="onecable-shards-") as directory:
        control = pathlib.Path(directory)
        control.chmod(0o777)
        try:
            compose("stop", "anycable" if service == "onecable" else "onecable", env=env)
            compose("up", "-d", "--no-deps", "--force-recreate", service, env=env)
            info = inspect(service)
            result["image_id"] = info["Image"]
            result["memory_limit_bytes"] = info["HostConfig"]["Memory"]
            wait_health(service, info)
            if allocator and service == "onecable":
                result["allocator_metadata"] = verify(info["Id"], allocator)
            pid = info["State"]["Pid"]
            cg = cgroup_for(pid)
            for _ in range(4):
                samples.append(sample(pid, cg, "idle"))
                time.sleep(.5)
            start = time.monotonic()
            for i in range(workers):
                name = f"{run_id}-{i}"
                names.append(name)
                compose("run", "-d", "--no-deps", "--name", name,
                        "-v", f"{control}:/control", "--entrypoint", "node",
                        "runner", "capacity-worker.mjs", f"ws://{service}:8080/cable",
                        str(i), str(per_shard), str(rooms), run_id, str(active_per_shard), env=env)
            ready = wait_files(control, "ready", workers, 180, samples, pid, cg, "connect")
            result["connections"] = sum(x["connections"] for x in ready)
            result["connect_ms"] = (time.monotonic() - start) * 1000
            if result["connections"] != count + workers or sum(x["subscribers"] for x in ready) != active_count:
                raise RuntimeError("Connection count mismatch")
            end = time.monotonic() + hold
            while time.monotonic() < end:
                samples.append(sample(pid, cg, "hold"))
                time.sleep(.5)
            address = next(iter(info["NetworkSettings"]["Networks"].values()))["IPAddress"]
            port = 8080 if service == "onecable" else 8090
            if rate:
                publisher_name = f"{run_id}-publisher"
                names.append(publisher_name)
                compose("run", "-d", "--no-deps", "--name", publisher_name,
                        "-v", f"{control}:/control", "--entrypoint", "node", "runner",
                        "capacity-publisher.mjs", f"http://{service}:{port}/_broadcast",
                        run_id, str(rooms), str(rate), str(rounds), env=env)
                deadline = time.monotonic() + duration + 30
                while not (control / "publisher.json").exists():
                    if time.monotonic() >= deadline:
                        raise RuntimeError("Publisher result timeout")
                    samples.append(sample(pid, cg, "publish"))
                    time.sleep(.25)
                publication = json.loads((control / "publisher.json").read_text())
                accepted = publication.pop("accepted")
                result["publisher"] = publication
                result["accepted_publications"] = len(accepted)
                result["accepted_deliveries"] = sum(active_count // rooms + (seq % rooms < active_count % rooms) for seq in accepted)
                put(control / "done.json", {"rounds": rounds, "accepted": accepted})
            else:
                result["accepted_deliveries"] = result["expected_deliveries"]
                for seq in range(rooms):
                    body = json.dumps({"stream": f"{run_id}-{seq}", "data": json.dumps(
                        {"run": run_id, "seq": seq, "text": "x" * 256})}).encode()
                    req = urllib.request.Request(f"http://{address}:{port}/_broadcast",
                        data=body, headers={"Content-Type": "application/json"}, method="POST")
                    with urllib.request.urlopen(req, timeout=10) as response:
                        if not 200 <= response.status < 300:
                            raise RuntimeError(f"HTTP {response.status}")
                    samples.append(sample(pid, cg, "publish"))
                    time.sleep(.05)
                put(control / "done.json", {"rounds": rooms})
            reports = wait_files(control, "result", workers, 30, samples, pid, cg, "drain")
            result["worker_results"] = reports
            for key in ("received", "missing", "unexpected", "duplicates", "wrongRoom", "disconnected", "idleWithoutHeartbeat", "totalHeartbeats", "withoutHeartbeat"):
                result[key] = sum(x[key] for x in reports)
            result["drain_timed_out"] = any(x["drainTimedOut"] for x in reports)
            state = json.loads(cmd("docker", "inspect", info["Id"]))[0]["State"]
            result["oom_killed"] = state.get("OOMKilled")
            result["server_running"] = state.get("Running")
            result["unserved_expected_deliveries"] = result["expected_deliveries"] - result["received"]
            if (result["received"] == result["expected_deliveries"] and not any(result.get("publisher", {}).get(k, 0) for k in ("skipped", "httpErrors")) and not any(result[k] for k in
                ("missing","unexpected","duplicates","wrongRoom","disconnected","drain_timed_out","oom_killed","idleWithoutHeartbeat"))
                and result["server_running"]):
                result["status"] = "passed"
            put(control / "release.json", {})
            for name in names:
                if cmd("docker", "wait", name) != "0":
                    result["status"] = "failed"
            for _ in range(60 if allocator else 6):
                samples.append(sample(pid, cg, "post"))
                time.sleep(.5)
        except Exception as exc:
            result["error"] = str(exc)
            if "info" in locals():
                try:
                    state = json.loads(cmd("docker", "inspect", info["Id"]))[0]["State"]
                    result["oom_killed"] = state.get("OOMKilled")
                    result["server_running"] = state.get("Running")
                except Exception:
                    pass
        finally:
            for name in names:
                subprocess.run(["docker","rm","-f",name],check=False,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
    for key in ("rss_bytes","cgroup_bytes","anon_bytes","socket_bytes"):
        for phase in ("idle","hold","post"):
            result[f"{phase}_{key}"] = median_metric(samples,phase,key)
        post = [x[key] for x in samples if x["phase"] == "post" and x[key] is not None]
        if post:
            import statistics
            result[f"post_last_{key}"] = statistics.median(post[-6:])
        values = [x[key] for x in samples if x[key] is not None]
        result[f"sampled_peak_{key}"] = max(values) if values else None
    for phase in ("idle", "hold", "publish", "post"):
        points = [s for s in samples if s["phase"] == phase and s["cpu_usec"] is not None]
        result[f"{phase}_cpu_cores"] = ((points[-1]["cpu_usec"] - points[0]["cpu_usec"]) / 1e6 / (points[-1]["time"] - points[0]["time"])) if len(points) > 1 else None
    (OUT / f"capacity-{service}-{count}-{rate}-{routing}-{allocator or 'default'}-{int(intern)}-{active_per_shard}-{int(shared_heartbeat)}.json").write_text(json.dumps({"result":result,"samples":samples},indent=2))
    print("CAPACITY_RESULT "+json.dumps(result),flush=True)
    return result

def main():
    parser=argparse.ArgumentParser()
    parser.add_argument("--count",type=int,required=True)
    parser.add_argument("--per-shard",type=int,default=5000)
    parser.add_argument("--rooms",type=int,default=100)
    parser.add_argument("--hold",type=int,default=15)
    parser.add_argument("--memory",default="2g")
    parser.add_argument("--rate",type=int,default=0)
    parser.add_argument("--duration",type=int,default=10)
    parser.add_argument("--engine",choices=["onecable","anycable","both"],default="both")
    parser.add_argument("--routing",choices=["indexed","indexed-compact","indexed-lazy","indexed-small-registry","indexed-low-memory"],default="indexed")
    parser.add_argument("--allocator",choices=["glibc","jemalloc","mimalloc"])
    parser.add_argument("--intern-subscriptions",action="store_true")
    parser.add_argument("--active-per-shard",type=int)
    parser.add_argument("--shared-heartbeat",action="store_true")
    args=parser.parse_args()
    if not (1<=args.per_shard<=10000 and args.per_shard<=args.count<=100000 and args.count%args.per_shard==0 and 1<=args.rooms<=args.count and 5<=args.hold<=60):
        parser.error("Invalid capacity configuration")
    if args.active_per_shard is not None and not 0 <= args.active_per_shard <= args.per_shard:
        parser.error("active-per-shard must be 0..per-shard")
    if platform.system()!="Linux" or not pathlib.Path("/sys/fs/cgroup/cgroup.controllers").exists():
        raise SystemExit("Linux cgroup v2 required")
    if not (0 <= args.rate <= 1000 and 1 <= args.duration <= 30 and args.rate * args.duration <= 30000):
        parser.error("Invalid publication rate or duration")
    if args.rate and args.rate * args.duration * ((args.count + args.rooms - 1) // args.rooms) > 2000000:
        parser.error("Receipt budget exceeded")
    OUT.mkdir(exist_ok=True)
    (OUT/"capacity-environment.json").write_text(json.dumps({"commit":cmd("git","rev-parse","HEAD"),"cpu":cmd("lscpu"),"kernel":platform.release(),"docker":cmd("docker","version"),"host_memory":pathlib.Path("/proc/meminfo").read_text()},indent=2))
    results=[trial(service,args.count,args.per_shard,args.rooms,args.hold,args.memory,args.rate,args.duration,args.routing,args.allocator,args.intern_subscriptions,args.active_per_shard,args.shared_heartbeat) for service in (("onecable","anycable") if args.engine=="both" else (args.engine,))]
    if any(r["status"]!="passed" for r in results):
        raise SystemExit(1)

if __name__=="__main__":
    main()
