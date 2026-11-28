#!/usr/bin/env python3
"""Run real Rails variants on the same Linux host; report per-component RSS and CPU."""
import argparse, json, os, pathlib, resource, secrets, signal, socket, statistics, subprocess, time, threading

ROOT = pathlib.Path(__file__).resolve().parents[1]
OUT = ROOT / "benchmark-results" / "rails"
OUT.mkdir(parents=True, exist_ok=True)
ARGS = argparse.ArgumentParser()
ARGS.add_argument("--counts", nargs="+", type=int, default=[100,1000])
ARGS.add_argument("--rounds", type=int, default=20)
ARGS.add_argument("--hold", type=int, default=6)
ARGS.add_argument("--repeats", type=int, default=1)
ARGS.add_argument("--shard-size", type=int, default=0)
args = ARGS.parse_args()
# All host processes inherit the same raised descriptor limit.
soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
required = max(args.counts) * 2 + 1024
if args.shard_size and not 1 <= args.shard_size <= 10000:
    ARGS.error("shard size must be 1..10000")
if hard != resource.RLIM_INFINITY and hard < required:
    raise SystemExit(f"Insufficient hard file-descriptor limit: {hard}, need {required}")
target = max(required, soft) if soft != resource.RLIM_INFINITY else soft
resource.setrlimit(resource.RLIMIT_NOFILE, (target, hard))
redis_image = os.environ.get("RAILS_BENCH_REDIS_IMAGE", "redis:7.4-alpine")
anycable_image = os.environ.get("RAILS_BENCH_ANYCABLE_IMAGE", "anycable/anycable-go:1.6")
cores = sorted(os.sched_getaffinity(0))
server_cores = cores[:2]
client_cores = cores[2:] or cores
affinity = ",".join(map(str,server_cores))
client_affinity = ",".join(map(str,client_cores))
ticks = os.sysconf("SC_CLK_TCK")
page = os.sysconf("SC_PAGE_SIZE")
def cmd(*a, **kw):
    return subprocess.check_output(a, text=True, **kw).strip()
def start(command, env, log):
    return subprocess.Popen(["taskset","-c",affinity,*command], cwd=ROOT, env=env, stdout=log, stderr=subprocess.STDOUT, start_new_session=True)
def ready(port, proc=None):
    for _ in range(300):
        if proc and proc.poll() is not None: raise RuntimeError("process exited before readiness")
        try:
            with socket.create_connection(("127.0.0.1",port), timeout=.25): return
        except OSError: time.sleep(.1)
    raise RuntimeError(f"port {port} not ready")
def snapshot(pid):
    # The fixture uses single-process Ruby/Puma, single Go and Rust processes.
    # CPU includes all threads, RSS counts shared resident pages per process.
    s = pathlib.Path(f"/proc/{pid}/stat").read_text().rsplit(")",1)[1].split()
    return {"rss_bytes": int(s[21])*page, "cpu_seconds": (int(s[11])+int(s[12]))/ticks}
def docker_pid(name):
    return int(cmd("docker","inspect","-f","{{.State.Pid}}",name))
def stop(proc):
    if proc and proc.poll() is None:
        os.killpg(proc.pid, signal.SIGTERM)
        try: proc.wait(timeout=5)
        except subprocess.TimeoutExpired: os.killpg(proc.pid,signal.SIGKILL);proc.wait()
def rm(name):
    subprocess.run(["docker","rm","-f",name],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
def trial(engine,count,repeat):
    name=f"rails-{engine}-{count}-{repeat}"
    print("RAILS_COMPARISON_START "+json.dumps({"engine":engine,"count":count,"repeat":repeat}),flush=True)
    env=dict(os.environ, RAILS_ENV="test", REFERENCE_ENGINE="native" if engine=="native" else "rpc",
        REFERENCE_BENCHMARK="1",REFERENCE_SECRET_KEY_BASE=secrets.token_hex(64),
        REFERENCE_EVENTS_PATH=str(OUT/(name+".events")),ANYCABLE_REDIS_URL="redis://127.0.0.1:6379",
        ANYCABLE_BROADCAST_ADAPTER="redis",ONECABLE_REDIS_URL="redis://127.0.0.1:6379",
        ONECABLE_RAILS_RPC_URL="http://127.0.0.1:50051",ONECABLE_ALLOWED_ORIGIN="http://localhost")
    pids={}; processes=[]; samples=[]; phase="setup"; done=threading.Event()
    def sampler():
        while not done.is_set():
            try: samples.append((phase,{k:snapshot(p) for k,p in pids.items()}))
            except (OSError,ValueError): pass
            done.wait(.25)
    worker=None
    log_path=OUT/(name+".log")
    try:
        rm("onecable-rails-broker");rm("onecable-rails-anycable")
        cmd("docker","run","-d","--name","onecable-rails-broker","--network","host","--cpuset-cpus",affinity,"--ulimit",f"nofile={required}:{required}",redis_image,"redis-server","--bind","127.0.0.1","--save","","--appendonly","no")
        ready(6379);pids["broker"]=docker_pid("onecable-rails-broker")
        with log_path.open("w") as log:
            if engine=="native":
                p=start(["bash","-c","cd examples/rails-reference && exec bundle exec puma -t 4:4 -b tcp://127.0.0.1:8082 config.ru"],env,log)
                processes.append(p);ready(8082,p);pids["rails_transport"]=p.pid
            else:
                # Match the verified RPC fixture; the separate publisher uses Redis.
                rpc_env=dict(env,ANYCABLE_BROADCAST_ADAPTER="http",ANYCABLE_RPC_POOL_SIZE="30",ANYCABLE_RPC_MAX_WAITING_REQUESTS="64",ANYCABLE_LOG_LEVEL="info")
                p=start(["examples/rails-reference/bin/rpc"],rpc_env,log)
                processes.append(p);ready(50051,p);pids["rails_rpc"]=p.pid
                if engine=="onecable":
                    p=start(["crates/onecable-grpc/target/release/onecable-grpc"],env,log)
                    processes.append(p);ready(8082,p);pids["transport"]=p.pid
                else:
                    cmd("docker","run","-d","--name","onecable-rails-anycable","--network","host","--cpuset-cpus",affinity,
                        "-e","ANYCABLE_HOST=127.0.0.1","-e","ANYCABLE_PORT=8082","-e","ANYCABLE_RPC_HOST=127.0.0.1:50051",
                        "-e","ANYCABLE_BROADCAST_ADAPTER=redis","-e","ANYCABLE_REDIS_URL=redis://127.0.0.1:6379",
                        "-e","ANYCABLE_ALLOWED_ORIGINS=localhost","--ulimit",f"nofile={required}:{required}",anycable_image)
                    ready(8082);pids["transport"]=docker_pid("onecable-rails-anycable")
            script = "lab/rails-sharded-workload.mjs" if args.shard_size else "lab/rails-workload.mjs"
            workload = ["taskset","-c",client_affinity,"node",script,"ws://127.0.0.1:8082/cable",str(count),str(args.rounds),str(args.hold),affinity]
            if args.shard_size: workload.append(str(args.shard_size))
            p=subprocess.Popen(workload,cwd=ROOT,env=env,stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=log,text=True,start_new_session=True)
            processes.append(p);result=None;before=None;after=None
            for line in p.stdout:
                print(line.rstrip(),flush=True)
                if line.startswith("RAILS_BENCH_PUBLISHER_PID "):
                    pids["publisher"]=int(line.split()[1])
                    snapshot(pids["publisher"])
                    worker=threading.Thread(target=sampler,daemon=True);worker.start()
                elif line.startswith("RAILS_BENCH_HOLD_BEGIN"): phase="hold"
                elif line.startswith("RAILS_BENCH_PUBLISH_BEGIN"):
                    phase="publish";before={k:snapshot(v) for k,v in pids.items()}
                    p.stdin.write("PUBLISH_BEGIN_ACK\n");p.stdin.flush()
                elif line.startswith("RAILS_BENCH_PUBLISH_END"):
                    after={k:snapshot(v) for k,v in pids.items()};phase="after"
                    p.stdin.write("PUBLISH_END_ACK\n");p.stdin.flush()
                elif line.startswith("RAILS_BENCH_RESULT "): result=json.loads(line.split(" ",1)[1])
            if p.wait()!=0 or result is None or before is None or after is None:
                raise RuntimeError("workload failed; see "+name+".log")
            held=[s for phase_name,s in samples if phase_name=="hold"]
            if not held: raise RuntimeError("no hold samples")
            component={k:{"hold_rss_bytes":statistics.median([s[k]["rss_bytes"] for s in held]),
                "peak_sampled_rss_bytes":max(s[k]["rss_bytes"] for _,s in samples),
                "publish_cpu_seconds":after[k]["cpu_seconds"]-before[k]["cpu_seconds"]} for k in pids}
            servers={k:v for k,v in component.items() if k!="publisher"}
            result.update(engine=engine,repeat=repeat,components=component,
                total_hold_rss_bytes=sum(v["hold_rss_bytes"] for v in servers.values()),
                total_publish_cpu_seconds=sum(v["publish_cpu_seconds"] for v in servers.values()),
                full_hold_rss_bytes=sum(v["hold_rss_bytes"] for v in component.values()),
                full_publish_cpu_seconds=sum(v["publish_cpu_seconds"] for v in component.values()),
                server_cores=server_cores,client_cores=client_cores,
                nofile_required=required,redis_image=redis_image,anycable_image=anycable_image)
            (OUT/(name+".json")).write_text(json.dumps(result,indent=2))
            print("RAILS_COMPARISON_RESULT "+json.dumps(result),flush=True)
    finally:
        done.set()
        if worker: worker.join(timeout=2)
        for p in reversed(processes): stop(p)
        with (OUT/(name+".docker.log")).open("w") as log:
            subprocess.run(["docker","logs","onecable-rails-anycable"],stdout=log,stderr=log)
        rm("onecable-rails-anycable");rm("onecable-rails-broker")
failures=[]
for count in args.counts:
    for repeat in range(args.repeats):
        engines=["native","anycable","onecable"]
        engines=engines[repeat%3:]+engines[:repeat%3]
        for engine in engines:
            try: trial(engine,count,repeat)
            except Exception as e:
                print("RAILS_COMPARISON_ERROR "+json.dumps({"engine":engine,"count":count,"error":str(e)}),flush=True)
                failures.append((engine,count))
                for suffix in (".log",".docker.log"):
                    path=OUT/(f"rails-{engine}-{count}-{repeat}"+suffix)
                    if path.exists():
                        print("DIAGNOSTIC "+str(path),flush=True)
                        print("\n".join(path.read_text(errors="replace").splitlines()[-35:]),flush=True)
if failures: raise SystemExit(1)
