"""Isolated 900-second 500RPS probe in a common four-CPU pool.

Run: python3 scripts/task-10/task10-load-15min.py
All runtime containers including generator/telemetry share cpuset 0-3, with
NO per-role CPU quotas. Assigned memory maxima <= 7GiB, monitored stop at 5GiB.
9000s work budget, 7200s drain, 10GiB disk guard, 20GiB host free floor.
Primary node-nest containers/volumes are never stopped or recreated.
"""
import datetime
import hashlib
import gzip
import json
import os
from pathlib import Path
import re
import shutil
import socket
import subprocess
import tempfile
import threading
import time
import uuid

ROOT = Path(__file__).resolve().parents[2]
RUN = "task10-15min-" + uuid.uuid4().hex[:10]
COPY = Path(tempfile.mkdtemp(prefix=RUN + "-"))
STAMP = datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
EVIDENCE = ROOT / "docs/task-10-evidence" / ("load-15min-" + STAMP + ".txt")
CHECK_ONLY = os.environ.get("TASK10_PUBLISHER_CHECK") == "1"
RATE = int(os.environ.get("TASK10_LOAD_RATE", "500"))
SECONDS = int(os.environ.get("TASK10_LOAD_SECONDS", "900"))
SPLIT_CPU = os.environ.get("TASK10_LOAD_SPLIT_CPU") == "1"
DEDICATED_API_CPU = os.environ.get("TASK10_LOAD_DEDICATED_API_CPU") == "1"
assert not DEDICATED_API_CPU or SPLIT_CPU
API_CPUSET = "0" if DEDICATED_API_CPU else "0-3"
BACKEND_CPUSET = "1-3" if DEDICATED_API_CPU else "0-3"
GENERATOR_CPUSET = "4" if SPLIT_CPU else "0-3"
PROBE_CPUSET = "5" if SPLIT_CPU else "0-3"
assert 1 <= RATE <= 500 and 1 <= SECONDS <= 900
LIMITS = dict(work_seconds=9000, drain_seconds=7200, stage_seconds=SECONDS,
              max_disk_bytes=10 * 1024**3, min_host_free_bytes=20 * 1024**3,
              max_memory_bytes=5 * 1024**3, max_inflight=2048)
START = time.monotonic()
ABORT = threading.Event()
FINISHED = threading.Event()
READY = threading.Event()
LOCK = threading.Lock()
LOG = EVIDENCE.open("x", buffering=1)
METRICS = []
FAILURES = []
ENV = dict(os.environ)
for key in set(re.findall(r"\$\{([A-Z_][A-Z0-9_]*)", (ROOT / "docker-compose.yml").read_text())) | {k for k in ENV if k.startswith("COMPOSE_")}:
    ENV.pop(key, None)
ENV.update(COMPOSE_PROJECT_NAME=RUN, MESSENGER_RUNTIME_IMAGE=RUN + ":runtime",
           MESSENGER_MIGRATE_IMAGE=RUN + ":migrate", BUILDKIT_PROGRESS="plain")
COMPOSE = ["docker", "compose", "-f", "docker-compose.yml", "-f", "load-limits.json"]


def emit(kind, **data):
    row = dict(at=datetime.datetime.now(datetime.timezone.utc).isoformat(),
               elapsed_seconds=round(time.monotonic() - START, 3), kind=kind, **data)
    with LOCK:
        LOG.write(json.dumps(row, ensure_ascii=False) + "\n")
    if kind not in ("command", "output", "snapshot"):
        print(json.dumps(row, ensure_ascii=False), flush=True)


def stop(reason):
    if not ABORT.is_set():
        FAILURES.append(reason)
        emit("guard-stop", reason=reason)
    ABORT.set()


def command(args, source=None, timeout=30, guarded=True, check=True, cwd=COPY):
    emit("command", argv=args, stdin=source)
    p = subprocess.Popen(args, cwd=cwd, env=ENV, stdin=subprocess.PIPE if source else subprocess.DEVNULL,
                         stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    began = time.monotonic()
    pending = source
    generator_stop_requested = False
    while True:
        try:
            output, _ = p.communicate(input=pending, timeout=.5)
            break
        except subprocess.TimeoutExpired:
            pending = None
            if guarded and ABORT.is_set() and "--name" in args and "-loadgen-" in args[args.index("--name") + 1]:
                if not generator_stop_requested:
                    subprocess.run(["docker", "exec", args[args.index("--name") + 1], "node", "-e",
                                    "require('fs').writeFileSync('/tmp/load-stop','stop')"], timeout=10, capture_output=True)
                    generator_stop_requested = True
                if time.monotonic() - began <= timeout:
                    continue
            if (guarded and ABORT.is_set()) or time.monotonic() - began > timeout:
                p.terminate()
                try:
                    output, _ = p.communicate(timeout=5)
                except subprocess.TimeoutExpired:
                    p.kill()
                    output, _ = p.communicate()
                emit("output", code=p.returncode, text=output)
                raise RuntimeError("Command stopped by guard/timeout: " + " ".join(args))
    emit("output", code=p.returncode, text=output)
    if check and p.returncode:
        raise RuntimeError("Command failed: " + " ".join(args))
    return output


def app(source, timeout=30):
    output = command(COMPOSE + ["exec", "-T", "api", "node", "--input-type=module", "-"], source, timeout, guarded=False)
    return json.loads(next(line[7:] for line in reversed(output.splitlines()) if line.startswith("RESULT ")))


DB = """
import { prisma } from './dist/src/db/prisma.js';
import { connectMongo, closeMongo } from './dist/src/mongo/client.js';
const db=await connectMongo();
"""
CLOSE = "await Promise.all([prisma.$disconnect(),closeMongo()]);"


def primary_state():
    ids = subprocess.check_output(["docker", "ps", "-aq", "--filter", "label=com.docker.compose.project=node-nest"], text=True).split()
    if not ids:
        return {}
    data = json.loads(subprocess.check_output(["docker", "inspect", *ids], text=True))
    return {d["Id"]: dict(name=d["Name"], image=d["Image"], started=d["State"]["StartedAt"],
                         running=d["State"]["Running"], restarts=d["RestartCount"],
                         mounts=sorted((m["Type"], m.get("Name", ""), m["Destination"]) for m in d["Mounts"])) for d in data}


def bytes_value(value):
    number, unit = re.match(r"([0-9.]+)([A-Za-z]+)", value.strip()).groups()
    return int(float(number) * {"B": 1, "KiB": 1024, "MiB": 1024**2, "GiB": 1024**3,
                               "kB": 1000, "MB": 1000**2, "GB": 1000**3}[unit])


def monitor(initial_free):
    while not FINISHED.is_set():
        try:
            free = shutil.disk_usage(ROOT).free
            if time.monotonic() - START > LIMITS["work_seconds"]:
                stop("9000-second work budget exceeded")
            if free < LIMITS["min_host_free_bytes"] or initial_free - free > LIMITS["max_disk_bytes"]:
                stop("Host free-space/incremental 10GiB disk guard exceeded")
            listed = command(["docker", "ps", "--format", "{{.ID}} {{.Names}}", "--filter", "label=com.docker.compose.project=" + RUN], guarded=False).splitlines()
            ids = [line.split()[0] for line in listed if "-loadgen-" not in line]
            generator_ids = [line.split()[0] for line in listed if "-loadgen-" in line]
            if ids:
                # Core containers remain until cleanup. Sample the ephemeral --rm
                # generator separately so its normal exit cannot invalidate core stats.
                stats_text = command(["docker", "stats", "--no-stream", "--format", "{{json .}}"], guarded=False)
                all_sample = [json.loads(line) for line in stats_text.splitlines() if line.startswith("{")]
                stats = [d for d in all_sample if d["Name"].startswith(RUN + "-")]
                if not stats:
                    raise RuntimeError("No core container stats available")
                memory = sum(bytes_value(d["MemUsage"].split("/")[0]) for d in stats)
                disk = {}
                if any(d["Name"] == RUN + "-postgres-1" for d in stats):
                    vm_df = command(["docker", "exec", RUN + "-postgres-1", "df", "-Pk", "/var/lib/postgresql/data"], guarded=False)
                    vm_available = int(vm_df.splitlines()[-1].split()[3]) * 1024
                    if vm_available < LIMITS["min_host_free_bytes"]:
                        stop("Docker VM free filesystem below 20GiB")
                for role, path in [("postgres", "/var/lib/postgresql/data"), ("mongo", "/data/db"), ("kafka", "/var/lib/kafka/data"), ("publisher", "/var/lib/messenger-publisher")]:
                    name = RUN + "-" + role + "-1"
                    if any(d["Name"] == name for d in stats):
                        result = command(["docker", "exec", name, "du", "-sk", path], guarded=False, check=False)
                        if re.match(r"\d+\s", result):
                            disk[role] = int(result.split()[0]) * 1024
                row = dict(host_free_bytes=free, host_free_drop_bytes=initial_free-free,
                           volume_allocated_bytes=disk, volume_total_bytes=sum(disk.values()),
                           test_memory_bytes=memory, stats=stats)
                METRICS.append(row)
                emit("resources", **row)
                total_memory = sum(bytes_value(d["MemUsage"].split("/")[0]) for d in all_sample)
                vm_memory = int(command(["docker", "info", "--format", "{{.MemTotal}}"], guarded=False).strip())
                emit("global-memory", used_bytes=total_memory, vm_bytes=vm_memory)
                if total_memory > vm_memory - 768 * 1024**2:
                    stop("Docker VM less than 768MiB memory headroom")
                if memory > LIMITS["max_memory_bytes"]:
                    stop("Test memory exceeds 5GiB")
                if sum(disk.values()) > LIMITS["max_disk_bytes"]:
                    stop("Test volume allocation exceeds 10GiB")
            else:
                emit("resources-prestart", host_free_bytes=free)
        except Exception as error:
            stop("Resource monitor failed: " + str(error))
        FINISHED.wait(5)


LOAD = """
import { monitorEventLoopDelay } from 'node:perf_hooks';
import {existsSync} from 'node:fs';
const target=TARGET, seconds=SECONDS, maxInflight=MAXINFLIGHT;
const loopDelay=monitorEventLoopDelay({resolution:10});loopDelay.enable();
const cpuBefore=process.cpuUsage(), loopBefore=performance.eventLoopUtilization();
const chats=CHATS, senderId=SENDER;
const began=performance.now(),wallBegan=new Date().toISOString(); let planned=0, skipped=0, inflight=0;
const accepted=[], errors=[], latencies=[], statuses={}, dispatchLateness=[];
const buckets=Array.from({length:Math.ceil(seconds/60)+1},()=>({accepted:0,errors:0,dispatched:0,skipped:0,statuses:{},latencies:[],allLatencies:[]}));
const bucket=ms=>buckets[Math.min(buckets.length-1,Math.floor(ms/60000))];
function skip(index){skipped++;bucket(index*1000/target).skipped++;}
let dispatchedWithinWindow=0, lastDispatchAtMs=0, maxInflightObserved=0;
const requests=new Set();
function send(index){
 inflight++;maxInflightObserved=Math.max(maxInflightObserved,inflight);
 const started=performance.now();lastDispatchAtMs=started-began;bucket(lastDispatchAtMs).dispatched++;
 if(lastDispatchAtMs<=seconds*1000)dispatchedWithinWindow++;
 dispatchLateness.push(Math.max(0,lastDispatchAtMs-index*1000/target));
 const work=(async()=>{
  let clientPhase="fetch",headersStatus;
  try{
   const r=await fetch('http://api:3000/messages',{
    method:'POST',headers:{'Content-Type':'application/json','X-Request-Id':'task10-'+index},
    body:JSON.stringify({chatId:chats[index%chats.length],senderId,text:('load-'+target+'-'+index+' ').padEnd(256,'x')}),
    signal:AbortSignal.timeout(10000)});
   headersStatus=r.status;clientPhase="json";const body=await r.json(); const ended=performance.now(),duration=ended-started,b=bucket(ended-began);
   statuses[r.status]=(statuses[r.status]??0)+1;b.statuses[r.status]=(b.statuses[r.status]??0)+1;b.allLatencies.push(duration);
   if(r.status===201){accepted.push({id:body.id,index,atMs:ended-began,latencyMs:duration});latencies.push(duration);b.accepted++;b.latencies.push(duration);}
   else {errors.push({index,status:r.status,error:body.error,messageId:body.id,commitConfirmed:body.commitConfirmed,atMs:ended-began,latencyMs:duration});b.errors++;}
  }catch(e){const ended=performance.now(),b=bucket(ended-began);errors.push({index,error:e.name,clientPhase,headersStatus,atMs:ended-began,latencyMs:ended-started});b.errors++;b.allLatencies.push(ended-started);}
  finally{inflight--;}
 })(); requests.add(work);work.finally(()=>requests.delete(work));
}
const end=began+seconds*1000;
while(performance.now()<end && !existsSync('/tmp/load-stop')){
 const due=Math.min(target*seconds,Math.floor((performance.now()-began)/1000*target));
 while(planned<due){const index=planned++;if(inflight>=maxInflight){skip(index);continue;}send(index);}
 await new Promise(resolve=>setTimeout(resolve,5));
}
while(planned<target*seconds && !existsSync('/tmp/load-stop')){const index=planned++;if(inflight>=maxInflight){skip(index);continue;}send(index);}
await Promise.all([...requests]);const elapsedMs=performance.now()-began;
latencies.sort((a,b)=>a-b);dispatchLateness.sort((a,b)=>a-b);
loopDelay.disable();
const cpu=process.cpuUsage(cpuBefore), loop=performance.eventLoopUtilization(loopBefore);
const late=p=>dispatchLateness[Math.min(dispatchLateness.length-1,Math.ceil(p*dispatchLateness.length)-1)]??null;
const percentile=p=>latencies.length?latencies[Math.min(latencies.length-1,Math.ceil(p*latencies.length)-1)]:null;
const pct=(a,p)=>{a.sort((x,y)=>x-y);return a[Math.min(a.length-1,Math.ceil(p*a.length)-1)]??null;};
const intervals=buckets.map((b,i)=>({fromMs:i*60000,toMs:Math.min((i+1)*60000,seconds*1000),
 accepted:b.accepted,acceptedRps:i*60<seconds?b.accepted/Math.min(60,seconds-i*60):null,errors:b.errors,dispatched:b.dispatched,skipped:b.skipped,statuses:b.statuses,
 p95SuccessMs:pct(b.latencies,.95),p99SuccessMs:pct(b.latencies,.99),p95AllMs:pct(b.allLatencies,.95),p99AllMs:pct(b.allLatencies,.99)}));
console.log('RESULT '+JSON.stringify({target,seconds,wallBegan,interrupted:existsSync('/tmp/load-stop'),planned,dispatched:planned-skipped,skipped,
 intervals,acceptedRecords:accepted,acceptedIds:accepted.map(r=>r.id),accepted:accepted.length,acceptedWithinWindow:accepted.filter(r=>r.atMs<=seconds*1000).length,
 actual201Rps:accepted.length/(elapsedMs/1000),window201Rps:accepted.filter(r=>r.atMs<=seconds*1000).length/seconds,
 elapsedMs,statuses,errors,dispatchedWithinWindow,lastDispatchAtMs,maxInflightObserved,
 skipReasons:{inflightLimit:skipped},dispatchLatenessP95Ms:late(.95),dispatchLatenessP99Ms:late(.99),dispatchLatenessMaxMs:dispatchLateness.at(-1)??null,
 generatorCpuSeconds:(cpu.user+cpu.system)/1e6,generatorCpuFractionOfOneCore:(cpu.user+cpu.system)/1000/elapsedMs,
 eventLoopUtilization:loop.utilization,eventLoopDelayP99Ms:loopDelay.percentile(99)/1e6,eventLoopDelayMaxMs:loopDelay.max/1e6,
 p50Ms:percentile(.5),p95Ms:percentile(.95),p99Ms:percentile(.99),maxMs:latencies.at(-1)??null}));
"""


ACTIVE_WORK_SOURCE = """
async function activeWorkSnapshot() {
 const jobs=db.collection('notification_jobs');
 const index={status:1,nextAttemptAt:1,_id:1,leaseUntil:1};
 const exists=async status=>(await jobs.find({status},{projection:{_id:0,status:1}})
   .hint(index).limit(1).toArray()).length>0;
 const [pendingOutbox,pendingJobs,failedJobs]=await Promise.all([
  prisma.$queryRaw`SELECT "createdAt", id FROM "OutboxEvent"
   WHERE status='PENDING' ORDER BY "createdAt", id LIMIT 1`,
  exists('pending'),exists('failed')]);
 return {hasPendingOutbox:pendingOutbox.length>0,
   hasPendingJobs:pendingJobs,hasFailedJobs:failedJobs,
   pending:null,messages:null,events:null,notifications:null,jobCounts:null};
}
"""


def snapshot(chats, expected, full=False):
    # Existence probes only. Exact historical totals are measured once at final reconciliation.
    return app(DB + ACTIVE_WORK_SOURCE + "console.log('RESULT '+JSON.stringify(await activeWorkSnapshot()));" + CLOSE)


def kafka_lags(kafka):
    result = {}
    for group in kafka["groups"]:
        offsets = {p["partition"]: int(p["offset"]) for topic in group["offsets"] for p in topic["partitions"]}
        known = all(int(h["low"]) <= offsets.get(h["partition"], -1) <= int(h["high"]) for h in kafka["high"])
        result[group["groupId"]] = sum(int(h["high"]) - offsets[h["partition"]] for h in kafka["high"]) if known else None
    return result


def quiet_signature(state, kafka, lag):
    # This is only a candidate, never proof of completion. Require known offsets in both groups.
    if state["hasPendingOutbox"] or state["hasPendingJobs"] or state["hasFailedJobs"]:
        return None
    if set(lag) != {"messenger-analytics", "messenger-notifications"} or any(v != 0 for v in lag.values()):
        return None
    return tuple(sorted((h["partition"], h["high"]) for h in kafka["high"]))


def final_reconcile_source():
    # Extend the existing final verifier in the isolated copy only; no application changes.
    source = (ROOT / "scripts/task-10/task10-reconcile.mjs").read_text()
    source = source.replace('name === "notifications"', '["notifications", "jobPairs"].includes(name)')
    anchor = '  results.pendingOutbox = await'
    assert source.count(anchor) == 1
    source = source.replace(anchor, """  await check(
    "jobPairs",
    db.collection("notification_jobs").find({ status: "sent" })
      .project({ messageId: 1, userId: 1 }).batchSize(1000),
    x => `${x.messageId}:${x.userId}`,
    k => wanted.has(k.slice(0, 36)) && recipients.includes(k.slice(37)),
  );
""" + anchor)
    source = source.replace('["outbox", "events", "notifications"].every', '["messages", "outbox", "events", "notifications", "jobPairs"].every')
    return source


FLOW_SOURCE = DB + ACTIVE_WORK_SOURCE + """
import {createKafka,messageSentTopic} from './dist/src/kafka/client.js';
const admin=createKafka().admin();let stopping=false;
process.on('SIGTERM',()=>{stopping=true;});
try {
 await admin.connect();
 while(!stopping){
  const began=Date.now();
  try {
   const high=await admin.fetchTopicOffsets(messageSentTopic);
   const groups=[];for(const groupId of ['messenger-analytics','messenger-notifications'])groups.push({groupId,offsets:await admin.fetchOffsets({groupId,topics:[messageSentTopic]})});
   const work=await activeWorkSnapshot();
   const pgActivity=await prisma.$queryRawUnsafe(`SELECT application_name,state,wait_event_type,wait_event,count(*)::int AS n,count(*) FILTER(WHERE cardinality(pg_blocking_pids(pid))>0)::int AS blocked FROM pg_stat_activity WHERE datname=current_database() GROUP BY 1,2,3,4`);
   const mongoStatus=await db.command({serverStatus:1});
   const mongoOps=mongoStatus.opLatencies;
   const statements=await prisma.$queryRawUnsafe(`SELECT left(query,220) AS query,calls::text,total_exec_time,mean_exec_time,max_exec_time,rows::text,shared_blks_hit::text,shared_blks_read::text FROM pg_stat_statements ORDER BY total_exec_time DESC LIMIT 8`);
   console.log('FLOW '+JSON.stringify({pgActivity,statements,mongoOps,beganAt:new Date(began),observedAt:new Date(),...work,high,groups}));
  } catch(e){console.log('FLOW_ERROR '+JSON.stringify({error:e.message}));}
  await new Promise(r=>setTimeout(r,Math.max(0,1000-(Date.now()-began))));
 }
} finally {await admin.disconnect();}
""" + CLOSE


def validate_budget():
    ids = command(["docker", "ps", "-aq", "--filter", "label=com.docker.compose.project=" + RUN]).split()
    values = json.loads(command(["docker", "inspect", *ids]))
    primary_volumes = {m[1] for d in before.values() for m in d["mounts"] if m[0] == "volume"}
    actual_volumes = {m["Name"] for d in values for m in d["Mounts"] if m["Type"] == "volume"}
    assert not actual_volumes & primary_volumes, "Test mounts overlap primary volumes"
    emit("actual-volume-isolation", test_volumes=sorted(actual_volumes), primary_overlap=[])
    budget = []
    for d in values:
        h = d["HostConfig"]
        role = d["Config"].get("Labels", {}).get("com.docker.compose.service")
        expected_cpuset = PROBE_CPUSET if d["Name"].endswith("-flowprobe") else API_CPUSET if role == "api" else BACKEND_CPUSET
        assert h["CpusetCpus"] == expected_cpuset, d["Name"]
        assert h["NanoCpus"] == 0 and h["CpuQuota"] in [0, -1], d["Name"]
        budget.append(dict(name=d["Name"], cpuset=h["CpusetCpus"], quota=h["CpuQuota"], nano_cpus=h["NanoCpus"], memory=h["Memory"]))
    running_memory = sum(d["HostConfig"]["Memory"] for d in values if d["State"]["Running"])
    # Include future generator cap; even with migrate counted, this is <=8GiB.
    assert running_memory + 768*1024**2 <= 8*1024**3
    emit("budget-verification", containers=budget, future_generator_cpuset=GENERATOR_CPUSET, future_generator_memory=768*1024**2,
         aggregate_memory_with_generator=running_memory+768*1024**2,
         note=f"Server union cpuset0-3 (API {API_CPUSET}, others {BACKEND_CPUSET}); generator cpuset{GENERATOR_CPUSET}; flowprobe cpuset{PROBE_CPUSET}. Primary placement is managed and verified by the external restoration guard.")


def start_flow_probe():
    global PROBE, PROBE_READER
    args = ["docker", "run", "--rm", "-i", "--name", RUN + "-flowprobe",
            "--label", "com.docker.compose.project="+RUN, "--label", "com.docker.compose.service=flowprobe",
            "--network", RUN+"_default", "--cpuset-cpus", PROBE_CPUSET, "--memory", "256m",
            "--log-driver", "json-file", "--log-opt", "max-size=5m", "--log-opt", "max-file=2",
            "--env", "DATABASE_URL=postgresql://messenger:messenger@postgres:5432/messenger?schema=public",
            "--env", "MONGODB_URL=mongodb://mongo:27017", "--env", "MONGODB_DB=messenger",
            "--env", "KAFKA_BROKERS=kafka:29092", "--entrypoint", "node", RUN+":runtime", "--input-type=module", "-"]
    emit("command", argv=args, stdin=FLOW_SOURCE)
    PROBE = subprocess.Popen(args, cwd=COPY, env=ENV, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    PROBE.stdin.write(FLOW_SOURCE)
    PROBE.stdin.close()
    def read():
        for line in PROBE.stdout:
            if line.startswith("FLOW "):
                emit("flow-sample", **json.loads(line[5:]))
            else:
                emit("flow-probe-output", text=line.rstrip())
    PROBE_READER = threading.Thread(target=read, daemon=True)
    PROBE_READER.start()
    time.sleep(.5)
    validate_budget()


before = primary_state()
initial_free = shutil.disk_usage(ROOT).free
old_hashes = {str(p): hashlib.sha256(p.read_bytes()).hexdigest() for p in (ROOT / "docs/task-10-evidence").glob("*") if p.is_file() and p != EVIDENCE}
thread = None
PROBE = None
PROBE_READER = None
API_LOG = None
API_READER = None
OTHER_LOGS = []
results = []
try:
    assert initial_free >= 25 * 1024**3, "Need at least 25GiB host free space"
    for port in [13000, 15432, 16379, 17017, 19092]:
        with socket.socket() as sock:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            sock.bind(("127.0.0.1", port))
    if SPLIT_CPU:
        cpu_count = int(command(["docker", "info", "--format", "{{.NCPU}}"], guarded=False).strip())
        assert cpu_count >= 6, "Need CPUs0-5 for disjoint server/generator/probe sets"
        allowed = command(["docker", "run", "--rm", "--cpuset-cpus", "0-5", "--entrypoint", "sh",
                           "node:22.22.0-bookworm-slim", "-c", "sed -n '/Cpus_allowed_list/p' /proc/self/status"], guarded=False)
        emit("cpu-preflight", docker_cpus=cpu_count, allowed=allowed.strip(), server_cpuset="0-3", api_cpuset=API_CPUSET, backend_cpuset=BACKEND_CPUSET,
             generator_cpuset=GENERATOR_CPUSET, flowprobe_cpuset=PROBE_CPUSET)
    commit = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()
    emit("harness", path=str(Path(__file__).relative_to(ROOT)), sha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest())
    emit("setup", commit=commit, project=RUN, limits=LIMITS, primary=before,
         note=f"Fresh isolated working-tree copy/volumes, 20 chats and two offline recipients, 256-byte text. Server stack cpuset0-3, generator cpuset{GENERATOR_CPUSET}, telemetry cpuset{PROBE_CPUSET}, NO individual CPU quotas. Generator max2048 inflight; {SECONDS}s offered{RATE}RPS; peak criterion stays500RPS/900s. Completion and reconciliation required. Build preparation is outside the measured CPU pool.")
    emit("preflight", host_free_bytes=initial_free,
         docker_info=command(["docker", "info", "--format", "{{.NCPU}} CPUs {{.MemTotal}} bytes"], guarded=False),
         primary_stats=command(["docker", "stats", "--no-stream", "--format", "{{json .}}"], guarded=False))
    tracked = subprocess.check_output(["git", "ls-files", "--cached", "--others", "--exclude-standard", "-z"], cwd=ROOT).decode().split("\0")
    for relative in filter(None, tracked):
        if relative.startswith("docs/task-10-evidence/"):
            continue
        source = ROOT / relative
        if source.is_file():
            target = COPY / relative
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(source, target)
    emit("source-state", status=command(["git", "status", "--short"], cwd=ROOT),
         hashes={r: hashlib.sha256((ROOT/r).read_bytes()).hexdigest() for r in tracked if r and not r.startswith("docs/task-10-evidence/") and (ROOT/r).is_file()})
    compose = (COPY / "docker-compose.yml").read_text()
    for old, new in [("5432:5432", "15432:5432"), ("6379:6379", "16379:6379"), ("27017:27017", "17017:27017"), ("9092:9092", "19092:9092"), ("3000:3000", "13000:3000"), ("EXTERNAL://127.0.0.1:9092", "EXTERNAL://127.0.0.1:19092")]:
        compose = compose.replace(old, new)
    (COPY / "docker-compose.yml").write_text(compose)
    resources = {"postgres": 1024, "redis": 128, "mongo": 1536,
                 "kafka": 1536, "api": 768, "publisher": 256,
                 "analytics": 384, "notifications": 512, "migrate": 512}
    override = {"services": {role: dict(mem_limit=str(mem) + "m", cpuset=API_CPUSET if role == "api" else BACKEND_CPUSET,
                logging=dict(driver="json-file", options={"max-size": "5m", "max-file": "2"})) for role, mem in resources.items()}}
    override["services"]["postgres"]["command"] = ["postgres","-c","shared_preload_libraries=pg_stat_statements","-c","track_io_timing=on"]
    for role in ["api","publisher","analytics","notifications"]:
        override["services"][role]["environment"]={"TASK10_DB_ROLE":role}
    for role in ["api","publisher","analytics","notifications"]:override["services"][role]["environment"]["TASK10_DIAGNOSTICS"]="true"
    if os.environ.get("TASK10_LOAD_ADMISSION_LIMIT"):
        admission_limit = int(os.environ["TASK10_LOAD_ADMISSION_LIMIT"])
        assert admission_limit >= 1
        override["services"]["api"]["environment"]["API_ADMISSION_LIMIT"] = str(admission_limit)
    override["services"]["kafka"]["environment"] = {"KAFKA_HEAP_OPTS": "-Xms256m -Xmx512m"}
    (COPY / "load-limits.json").write_text(json.dumps(override))
    emit("test-config", overrides=override, ports=[13000, 15432, 16379, 17017, 19092],
         note=f"Server union cpuset0-3 (API {API_CPUSET}, others {BACKEND_CPUSET}), generator cpuset{GENERATOR_CPUSET}, flowprobe cpuset{PROBE_CPUSET}, NanoCPUs/CpuQuota=0; memory service caps 6GiB plus generator768MiB and telemetry256MiB (7GiB total); startup migrate not concurrent with app services. Shared Docker base/layer cache retained. Disk guard uses allocated data volumes + independent host free-space guard; container logs capped 10MiB each.")
    (COPY / "scripts/task-10/task10-reconcile.mjs").write_text(final_reconcile_source())
    emit("reconcile-source", source=(COPY / "scripts/task-10/task10-reconcile.mjs").read_text())
    resolved = json.loads(command(COMPOSE + ["config", "--format", "json"]))
    test_volumes = {v["name"] for v in resolved.get("volumes", {}).values()}
    primary_volumes = {m[1] for d in before.values() for m in d["mounts"] if m[0] == "volume"}
    primary_networks = {n for d in json.loads(command(["docker", "inspect", *before]))
                        for n in d["NetworkSettings"]["Networks"]}
    test_networks = {n["name"] for n in resolved.get("networks", {}).values()}
    assert all(name.startswith(RUN + "_") for name in test_volumes | test_networks)
    assert not test_volumes & primary_volumes and not test_networks & primary_networks
    emit("prestart-isolation", test_volumes=sorted(test_volumes), test_networks=sorted(test_networks),
         primary_volumes=sorted(primary_volumes), primary_networks=sorted(primary_networks))
    thread = threading.Thread(target=monitor, args=(initial_free,), daemon=True)
    thread.start()
    command(COMPOSE + ["up", "-d", "--build"], timeout=300)
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        data = app("""import {createKafka,messageSentTopic} from './dist/src/kafka/client.js';
const a=createKafka().admin();try{await a.connect();await a.fetchTopicOffsets(messageSentTopic);const d=await a.describeGroups(['messenger-analytics','messenger-notifications']);const health=await fetch('http://127.0.0.1:3000/health');console.log('RESULT '+JSON.stringify({...d,ready:health.ok}));}catch(e){console.log('RESULT '+JSON.stringify({groups:[],ready:false,error:e.message}));}finally{await a.disconnect().catch(()=>{});}""", timeout=10)
        if data.get("ready") and data["groups"] and all(g["state"] == "Stable" and len(g["members"]) == 1 for g in data["groups"]):
            break
        time.sleep(1)
    else:
        raise RuntimeError("Groups did not become stable")
    # Verify the compiled API entry point on an ephemeral port before feed; one existing pool.
    pool_preflight = app("""process.env.PORT='0';
await import('./dist/src/http/server.js');
const {prisma,databasePool}=await import('./dist/src/db/prisma.js');
try {
 const show=await prisma.$queryRaw`SHOW statement_timeout`;
 const migration=await prisma.$queryRaw`SELECT migration_name FROM "_prisma_migrations"
  WHERE migration_name='20261201170000_message_outbox_function' AND finished_at IS NOT NULL AND rolled_back_at IS NULL`;
 const fn=await prisma.$queryRaw`SELECT prosrc FROM pg_proc WHERE oid='public.send_message_with_outbox(text,text,text,text,text,boolean,integer)'::regprocedure`;
 console.log('RESULT '+JSON.stringify({max:databasePool.options.max,
  connectionTimeoutMillis:databasePool.options.connectionTimeoutMillis,
  statement_timeout:databasePool.options.statement_timeout,show,migration,
  functionStrict:fn.length===1 && fn[0].prosrc.includes('INTO STRICT'),
  scope:'same compiled API entry point, ephemeral-port preflight process before feed'}));
} finally {process.kill(process.pid,'SIGTERM');}""", timeout=20)
    assert pool_preflight["max"] == 10 and pool_preflight["connectionTimeoutMillis"] == 2000
    assert pool_preflight["statement_timeout"] == 5000 and pool_preflight["show"] == [{"statement_timeout":"5s"}]
    assert len(pool_preflight["migration"]) == 1 and pool_preflight["functionStrict"]
    emit("api-function-preflight", **pool_preflight)
    emit("vm-disk", output=command(COMPOSE + ["exec", "-T", "postgres", "df", "-k", "/var/lib/postgresql/data"]))
    command(COMPOSE + ["exec", "-T", "postgres", "psql", "-U", "messenger", "-d", "messenger", "-c", "CREATE EXTENSION IF NOT EXISTS pg_stat_statements"])
    API_LOG = subprocess.Popen(["docker","logs","--follow",RUN+"-api-1"],stdout=subprocess.PIPE,stderr=subprocess.STDOUT,text=True)
    api_log_path=EVIDENCE.with_name(EVIDENCE.stem+"-api.txt")
    def api_read():
        with api_log_path.open("x",buffering=1) as dest:
            for line in API_LOG.stdout: dest.write(line)
    API_READER=threading.Thread(target=api_read,daemon=True);API_READER.start()
    for role in ["publisher","analytics","notifications","postgres"]:
        log_process=subprocess.Popen(["docker","logs","--follow",RUN+"-"+role+"-1"],stdout=subprocess.PIPE,stderr=subprocess.STDOUT,text=True)
        path=EVIDENCE.with_name(EVIDENCE.stem+"-"+role+".txt")
        def read_role(proc=log_process,destination=path):
            with destination.open("x",buffering=1) as dest:
                for line in proc.stdout:dest.write(line)
        reader=threading.Thread(target=read_role,daemon=True);reader.start();OTHER_LOGS.append((log_process,reader))
    emit("api-trace-stream",path=api_log_path.name,note="Full requestId/phase/result stream; Docker capped log is not the sole retained source.")
    READY.set()
    start_flow_probe()
    if CHECK_ONLY:
        # Controlled ACK-then-rollback: nextval survives rollback, so only the
        # first PUBLISHED update fails. No production hook or payload flag.
        command(COMPOSE + ["stop", "publisher"])
        sql="""CREATE SEQUENCE task10_ack_gap;
CREATE FUNCTION task10_ack_gap() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
 IF OLD.status='PENDING' AND NEW.status='PUBLISHED' AND nextval('task10_ack_gap')=1
 THEN RAISE EXCEPTION 'task10 forced DB failure after Kafka ACK'; END IF;
 RETURN NEW; END $$;
CREATE TRIGGER task10_ack_gap BEFORE UPDATE ON "OutboxEvent" FOR EACH ROW EXECUTE FUNCTION task10_ack_gap();"""
        command(COMPOSE + ["exec","-T","postgres","psql","-v","ON_ERROR_STOP=1","-U","messenger","-d","messenger"],sql)
        check_fixture=app(DB + """import {randomUUID} from 'node:crypto';
const users=[randomUUID(),randomUUID(),randomUUID()],chats=Array.from({length:40},randomUUID);
await prisma.user.createMany({data:users.map(id=>({id,username:id,email:id+'@example.invalid'}))});
for(const id of chats)await prisma.chat.create({data:{id,type:'GROUP',members:{create:users.map(userId=>({userId}))}}});
const accepted=[];let n=0;
await Promise.all(Array.from({length:10},async()=>{for(;;){const i=n++;if(i>=300)return;
 const r=await fetch('http://127.0.0.1:3000/messages',{method:'POST',headers:{'Content-Type':'application/json','X-Request-Id':'publisher-check-'+i},body:JSON.stringify({chatId:chats[i%chats.length],senderId:users[0],text:'publisher-check-'+i})});
 if(r.status!==201)throw new Error('Publisher fixture HTTP '+r.status);accepted.push((await r.json()).id);
}}));console.log('RESULT '+JSON.stringify({users,chats,accepted}));""" + CLOSE,timeout=60)
        app("import {writeFileSync} from 'node:fs';writeFileSync('/tmp/load-accepted-ids.json',JSON.stringify("+json.dumps(check_fixture["accepted"])+"));console.log('RESULT true');")
        command(COMPOSE + ["up","-d","--no-build","--no-deps","--scale","publisher=3","publisher"])
        ids=command(COMPOSE+["ps","-q","publisher"]).split();assert len(ids)==3
        emit("publisher-replicas",inspect=json.loads(command(["docker","inspect",*ids])))
        deadline=time.monotonic()+180
        while time.monotonic()<deadline and not ABORT.is_set():
            state=snapshot(check_fixture["chats"],check_fixture["accepted"])
            emit("publisher-check-progress",state=state)
            if not state["hasPendingOutbox"] and not state["hasPendingJobs"] and not state["hasFailedJobs"]:break
            time.sleep(1)
        else:raise RuntimeError("Publisher correctness drain deadline")
        command(["docker","cp",str(COPY/"scripts/task-10/task10-publisher-wire.mjs"),RUN+"-api-1:/tmp/task10-publisher-wire.mjs"])
        wire=command(COMPOSE+["exec","-T","api","node","/tmp/task10-publisher-wire.mjs",RUN],timeout=90)
        command(["docker","cp",str(COPY/"scripts/task-10/task10-reconcile.mjs"),RUN+"-api-1:/tmp/task10-reconcile.mjs"])
        keyed=command(COMPOSE+["exec","-T","api","node","/tmp/task10-reconcile.mjs","/tmp/load-accepted-ids.json",json.dumps(check_fixture["users"][1:])],timeout=90)
        emit("publisher-check-result",passed=True,wire=wire,reconciliation=keyed,
             scope="Real Kafka, three Publisher processes, forced ACK then PG rollback; repeats on wire, no Mongo duplicates. Separate from peak run.")
        command(COMPOSE+["exec","-T","postgres","psql","-v","ON_ERROR_STOP=1","-U","messenger","-d","messenger","-c",'DROP TRIGGER task10_ack_gap ON "OutboxEvent"; DROP FUNCTION task10_ack_gap(); DROP SEQUENCE task10_ack_gap;'])
    for rate in ([] if CHECK_ONLY else [RATE]):
        if ABORT.is_set():
            break
        fixture_source = "const users=[randomUUID(),randomUUID(),randomUUID()],chats=Array.from({length:20},randomUUID);"
        fixture_path = os.environ.get("TASK10_LOAD_FIXTURE")
        baseline_path = os.environ.get("TASK10_LOAD_BASELINE")
        assert not (fixture_path and baseline_path), "Choose fixture or baseline, not both"
        if fixture_path or baseline_path:
            if fixture_path:
                fixed = json.loads(Path(fixture_path).read_text())
            else:
                with Path(baseline_path).open() as baseline:
                    fixed = next(row["fixture"] for line in baseline
                                 if (row := json.loads(line)).get("kind") == "stage-start")
            assert len(fixed["users"]) == 3 and len(fixed["chats"]) == 20
            assert len(set(fixed["users"] + fixed["chats"])) == 23
            for value in fixed["users"] + fixed["chats"]:
                uuid.UUID(value)
            fixture_source = "const {users,chats}=" + json.dumps(fixed) + ";"
            emit("baseline-fixture", source=fixture_path or baseline_path, fixture=fixed)
        fixture = app(DB + "import {randomUUID} from 'node:crypto';\n" + fixture_source + """

await prisma.$transaction([prisma.user.createMany({data:users.map(id=>({id,username:id,email:id+'@example.invalid'}))}),
 ...chats.map(id=>prisma.chat.create({data:{id,type:'GROUP',members:{create:users.map(userId=>({userId}))}}}))]);
console.log('RESULT '+JSON.stringify({users,chats}));""" + CLOSE)
        emit("stage-start", rate=rate, fixture=fixture)
        stage_start = time.monotonic()
        source = LOAD.replace("TARGET", str(rate)).replace("SECONDS", str(LIMITS["stage_seconds"])).replace("MAXINFLIGHT", str(LIMITS["max_inflight"])).replace("CHATS", json.dumps(fixture["chats"])).replace("SENDER", json.dumps(fixture["users"][0]))
        generator_output = command([
            "docker", "run", "--rm", "-i", "--name", RUN + "-loadgen-" + str(rate),
            "--label", "com.docker.compose.project=" + RUN,
            "--label", "com.docker.compose.service=loadgen",
            "--network", RUN + "_default", "--cpuset-cpus", GENERATOR_CPUSET, "--memory", "768m",
            "--log-driver", "json-file", "--log-opt", "max-size=5m", "--log-opt", "max-file=2",
            "--entrypoint", "node", RUN + ":runtime", "--input-type=module", "-",
        ], source, timeout=LIMITS["stage_seconds"]+30)
        load = json.loads(next(line[7:] for line in reversed(generator_output.splitlines()) if line.startswith("RESULT ")))
        records = load.pop("acceptedRecords")
        client_path = EVIDENCE.with_name(EVIDENCE.stem + "-client-records.json.gz")
        with gzip.open(client_path, "wt") as dest:
            json.dump(dict(accepted=records,errors=load["errors"],intervals=load["intervals"]),dest)
        emit("client-records",path=client_path.name,sha256=hashlib.sha256(client_path.read_bytes()).hexdigest(),count=len(records))
        emit("http-result", **load)
        app("import {writeFileSync} from 'node:fs';writeFileSync('/tmp/load-accepted-ids.json',JSON.stringify(" + json.dumps(load["acceptedIds"]) + "));console.log('RESULT true');")
        drain_start = time.monotonic()
        peak_pending, peak_lag = None, 0
        caught = False
        drain_candidate = False
        previous_quiet = None
        quiet_samples = 0
        while time.monotonic() - drain_start < LIMITS["drain_seconds"] and not ABORT.is_set():
            state = snapshot(fixture["chats"], load["acceptedIds"])
            kafka = app("""import {createKafka,messageSentTopic} from './dist/src/kafka/client.js';
const a=createKafka().admin();try{await a.connect();const high=await a.fetchTopicOffsets(messageSentTopic);
const groups=[];for(const groupId of ['messenger-analytics','messenger-notifications'])groups.push({groupId,offsets:await a.fetchOffsets({groupId,topics:[messageSentTopic]})});
console.log('RESULT '+JSON.stringify({high,groups}));}finally{await a.disconnect();}""")
            lag = kafka_lags(kafka)
            peak_lag = max([peak_lag] + [v for v in lag.values() if v is not None])
            signature = quiet_signature(state, kafka, lag)
            quiet_samples = quiet_samples + 1 if signature is not None and signature == previous_quiet else (1 if signature is not None else 0)
            previous_quiet = signature
            emit("stage-progress", rate=rate, since_load_end=round(time.monotonic()-drain_start, 3), state=state, kafka=kafka, lag=lag)
            if quiet_samples >= 2:
                drain_candidate = True
                break
            time.sleep(1)
        command(["docker", "cp", str(COPY / "scripts/task-10/task10-reconcile.mjs"), RUN + "-api-1:/tmp/task10-reconcile.mjs"], guarded=False)
        reconciled = command(COMPOSE + ["exec", "-T", "api", "node", "/tmp/task10-reconcile.mjs", "/tmp/load-accepted-ids.json", json.dumps(fixture["users"][1:])], timeout=300, guarded=False, check=False)
        final = json.loads(next(line for line in reversed(reconciled.splitlines()) if line.startswith('{')))
        keys_ok = final["ok"] and final["messages"]["extra"] == 0
        caught = drain_candidate and keys_ok
        result = dict(rate=rate, http=load, caught_up=caught, drain_observed_seconds=round(time.monotonic()-drain_start, 3),
                      stage_elapsed_seconds=round(time.monotonic()-stage_start, 3), peak_pending_observed_after_load=peak_pending,
                      peak_lag_observed_after_load=peak_lag, keys_ok=keys_ok, final=final)
        results.append(result)
        emit("stage-result", **result)
        if load["errors"] or load["skipped"] or load["accepted"] != rate*LIMITS["stage_seconds"] or load.get("interrupted", False):
            stop(f"Offered{rate}/s for{LIMITS['stage_seconds']}s profile failed: inspect errors, skipped slots and accepted count; peak criterion remains500/s for900s")
        if not caught or not keys_ok:
            stop("Drain deadline or messageId reconciliation failed; do not proceed to another stage")
            break
except Exception as error:
    stop(str(error))
finally:
    FINISHED.set()
    if thread:
        thread.join(timeout=20)
    for log_process,reader in OTHER_LOGS:
        log_process.terminate();log_process.wait(timeout=10);reader.join(timeout=10)
    if API_LOG is not None:
        API_LOG.terminate()
        API_LOG.wait(timeout=10)
        API_READER.join(timeout=10)
    if PROBE is not None:
        command(["docker", "stop", "--time", "8", RUN + "-flowprobe"], guarded=False, check=False)
        try:
            PROBE.wait(timeout=12)
        except subprocess.TimeoutExpired:
            PROBE.terminate()
        if PROBE_READER:
            PROBE_READER.join(timeout=5)
    try:
        command(COMPOSE + ["ps", "-a"], guarded=False, check=False)
        command(COMPOSE + ["logs", "--no-color", "--tail", "25"], guarded=False, check=False)
        command(COMPOSE + ["down", "--remove-orphans"], timeout=45, guarded=False, check=False)
        for tag in [RUN + ":runtime", RUN + ":migrate"]:
            command(["docker", "image", "rm", tag], guarded=False, check=False)
        assert primary_state() == before, "Primary container identity/start/restart/mount state changed"
        for path, digest in old_hashes.items():
            assert hashlib.sha256(Path(path).read_bytes()).hexdigest() == digest, path
        emit("summary", failures=FAILURES, publisher_check_only=CHECK_ONLY, stage_count=len(results),
             offered_profile_passed=bool(results) and all(r["caught_up"] and r["keys_ok"] and r["http"]["accepted"] == r["http"]["target"]*r["http"]["seconds"] and not r["http"]["errors"] and not r["http"]["skipped"] and not r["http"].get("interrupted",False) for r in results),
             peak_requirement_passed=bool(results) and all(r["caught_up"] and r["keys_ok"] and r["http"]["target"] == 500 and r["http"]["seconds"] == 900 and r["http"]["accepted"] == 450000 and not r["http"]["errors"] and not r["http"]["skipped"] and not r["http"].get("interrupted",False) for r in results),
             peak_test_memory_bytes=max((m["test_memory_bytes"] for m in METRICS), default=0),
             peak_volume_allocated_bytes=max((m["volume_total_bytes"] for m in METRICS), default=0),
             peak_host_free_drop_bytes=max((m["host_free_drop_bytes"] for m in METRICS), default=0),
             primary_unchanged=True, retained_volumes_project=RUN,
             service_limit_result=("INDETERMINATE FOR SERVICE LIMIT" if not results or any(r["http"]["skipped"] for r in results) else "No generator skips; bounded profile only, not maximum service capacity"),
             evidence=str(EVIDENCE.relative_to(ROOT)),
             limitations=f"Offered{RATE}RPS for{SECONDS}s only; server cpuset0-3, generator cpuset{GENERATOR_CPUSET}, flowprobe cpuset{PROBE_CPUSET}, no per-role CPU quotas, max2048 inflight; peak criterion remains500RPS/900s, lower profiles cannot satisfy it. Flow sampled about1s by separate probe; resources about5-10s, no continuous peak guarantee; no strict byte cap between polls.")
    finally:
        shutil.rmtree(COPY)
        LOG.close()
if FAILURES:
    raise SystemExit(1)
