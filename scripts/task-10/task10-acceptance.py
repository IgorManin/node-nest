"""Run scenarios against the dedicated task10-accept-final Compose project."""
import concurrent.futures
import json
import os
from pathlib import Path
import subprocess
import sys
import threading
import time
import urllib.request
import uuid

PROJECT = "task10-accept-final"
COMPOSE = ["docker", "compose", "--env-file", "/dev/null", "-p", PROJECT]
ENV = dict(os.environ, MESSENGER_RUNTIME_IMAGE=PROJECT+":runtime", MESSENGER_MIGRATE_IMAGE=PROJECT+":migrate")
for override in (
    "MESSENGER_DATABASE_URL",
    "MESSENGER_POSTGRES_PASSWORD",
    "MONGODB_DB",
    "KAFKA_CONSUMER_GROUP_PREFIX",
    "KAFKA_LEGACY_END_OFFSETS",
):
    ENV.pop(override, None)
ROLES = ["api", "publisher", "analytics", "notifications"]
WORKERS = ROLES[1:]
DIRECTORY = Path("docs/task-10-evidence")
LOG = None
SEEN = set()

def say(*args):
    print(*args, file=LOG, flush=True)

def command(args, source=None, echo=True, env=ENV, timeout=300, combined=False):
    key = (tuple(args), source)
    if echo or key not in SEEN:
        say("$", subprocess.list2cmdline(args))
        if source:
            say(source)
        SEEN.add(key)
    result = subprocess.run(args, input=source, text=True, capture_output=True, env=env, timeout=timeout)
    if echo or result.returncode:
        say(result.stdout, result.stderr)
    result.check_returncode()
    return result.stdout + result.stderr if combined else result.stdout

def compose(*args, **kwargs):
    return command(COMPOSE+list(args), **kwargs)

def app(source, echo=True):
    return compose("exec", "-T", "api", "node", "--input-type=module", "-", source=source, echo=echo)

DB = """
import { prisma } from './dist/src/db/prisma.js';
import { connectMongo, closeMongo } from './dist/src/mongo/client.js';
const db = await connectMongo();
"""

def fixture():
    chat = str(uuid.uuid4())
    users = [chat+"-"+str(i) for i in range(4)]
    app(DB+f"""
const users = {json.dumps(users)}, chatId = {json.dumps(chat)};
await prisma.$transaction([
 prisma.user.createMany({{data:users.map(id=>({{id,username:id,email:id+'@example.invalid'}}))}}),
 prisma.chat.create({{data:{{id:chatId,type:'GROUP',members:{{create:users.map(userId=>({{userId}}))}}}}}})
]);
console.log(JSON.stringify({{chatId,users}}));
await Promise.all([prisma.$disconnect(),closeMongo()]);
""")
    presence = compose("exec","-T","redis","redis-cli","EXISTS",*["presence:"+u for u in users])
    assert int(presence)==0
    return chat, users

def post(chat, users, text):
    payload = json.dumps(dict(chatId=chat,senderId=users[0],text=text)).encode()
    req = urllib.request.Request("http://127.0.0.1:3000/messages",payload,{"Content-Type":"application/json"})
    start = time.monotonic()
    with urllib.request.urlopen(req,timeout=8) as r:
        assert r.status == 201
        return json.load(r)["id"], round(time.monotonic()-start,4)

def load(chat, users, n, clients=1, delay=0, started=None):
    def send(i):
        if started is not None and i == 9:
            started.set()
        if delay:
            time.sleep(delay)
        return post(chat, users, f"acceptance-{i}")
    with concurrent.futures.ThreadPoolExecutor(max_workers=clients) as pool:
        result = list(pool.map(send,range(n)))
    return result

def check(chat, users, ids, failed=None, echo=True):
    return json.loads(app(DB+f"""
const chatId={json.dumps(chat)}, users={json.dumps(users)}, ids={json.dumps(ids)}, failed={json.dumps(failed)};
const msgs=await prisma.message.findMany({{where:{{chatId}},select:{{id:true,text:true}}}});
const outbox=await prisma.outboxEvent.findMany({{where:{{chatId}},select:{{aggregateId:true,status:true,chatSequence:true}}}});
const events=await db.collection('events').find({{chatId,type:'message.sent'}}).toArray();
const notifications=await db.collection('notifications').find({{chatId}}).toArray();
const jobs=await db.collection('notification_jobs').find({{chatId}}).toArray();
const unread=await prisma.chatMember.findMany({{where:{{chatId}},select:{{userId:true,unreadCount:true}}}});
const equal=(a,b)=>JSON.stringify(a.sort())===JSON.stringify(b.sort());
const text=new Map(msgs.map(m=>[m.id,m.text]));
const seq=new Map(outbox.map(o=>[o.aggregateId,o.chatSequence]));
const expected=ids.filter(id=>id!==failed).flatMap(id=>users.slice(1).map(u=>id+':'+u));
const order=users.slice(1).every(u=>{{
 const ordered=jobs.filter(j=>j.userId===u&&j.status==='sent').sort((a,b)=>seq.get(a.messageId)<seq.get(b.messageId)?-1:1);
 return ordered.every((j,i)=>i===0||j.completedAt>=ordered[i-1].completedAt);
}});
console.log(JSON.stringify({{
 messages:msgs.length,outbox:outbox.length,published:outbox.filter(o=>o.status==='PUBLISHED').length,
 events:events.length,notifications:notifications.length,unread,
 pgKeys:equal(msgs.map(m=>m.id),[...ids]),outboxKeys:equal(outbox.map(m=>m.aggregateId),[...ids]),
 eventKeys:equal(events.map(e=>e.messageId),[...ids]),notificationKeys:equal(notifications.map(n=>n.messageId+':'+n.userId),expected),
 eventFields:events.every(e=>e.userId===users[0]&&e.createdAt instanceof Date&&e.meta?.textLength===text.get(e.messageId)?.length&&e.meta?.attachmentCount===0),
 notificationFields:notifications.every(n=>n.createdAt instanceof Date&&String(n.chatSequence)===String(seq.get(n.messageId))),
 sentJobs:jobs.filter(j=>j.status==='sent').length,order,
 failedJobs:jobs.filter(j=>j.messageId===failed).map(j=>({{userId:j.userId,status:j.status,history:j.history,completedAt:j.completedAt}}))
}}));await Promise.all([prisma.$disconnect(),closeMongo()]);
""",echo=echo))

def complete(data, count, failed=False):
    return (all(data[key] for key in ("pgKeys","outboxKeys","eventKeys","notificationKeys","eventFields","notificationFields"))
            and data["published"]==count and data["sentJobs"]==3*(count-int(failed)))

def wait_check(chat, users, ids, limit, start=None, failed=None):
    start = time.monotonic() if start is None else start
    while True:
        data=check(chat,users,ids,failed,echo=False)
        elapsed=time.monotonic()-start
        if complete(data,len(ids),failed is not None) or elapsed>=limit:
            say(json.dumps(data), "seconds", round(elapsed,3), "expected messages",len(ids))
            assert complete(data,len(ids),failed is not None), data
            return data,elapsed
        time.sleep(.2)

def stable(replicas=1, timeout=145):
    deadline=time.monotonic()+timeout
    while time.monotonic()<deadline:
        try:
            d=json.loads(compose("exec","-T","api","node","dist/src/ops/task10.js",echo=False))
            if all(g["membership"].get("state")=="Stable" and g["membership"].get("activeMembers")==replicas
                   for g in d["kafka"]["groups"]):
                say(json.dumps(d))
                return
        except (subprocess.CalledProcessError,KeyError,json.JSONDecodeError):
            pass
        time.sleep(1)
    raise AssertionError("Consumer groups did not become stable")

def up(*services, replicas=1, env=ENV):
    scale=[arg for worker in WORKERS for arg in ("--scale",f"{worker}={replicas}")] if replicas>1 else []
    compose("up","-d","--no-recreate",*scale,*services,env=env)

def s2():
    say("Ожидается 1 событие, 3 уведомления и unreadCount=1 у получателей за ≤5 с.")
    stable()
    chat,users=fixture()
    start=time.monotonic()
    mid,latency=post(chat,users,"main path")
    say("POST /messages HTTP 201",mid,latency)
    data,elapsed=wait_check(chat,users,[mid],5,start)
    assert elapsed<=5
    assert {u["userId"]:u["unreadCount"] for u in data["unread"]}==dict(zip(users,[0,1,1,1]))

def s3():
    say("Ожидается 50 событий и 150 уведомлений за ≤60 с от команды запуска.")
    chat,users=fixture()
    compose("stop",*WORKERS)
    result=load(chat,users,50)
    say("HTTP 201",len(result),"max seconds",max(t for _,t in result))
    ids=[i for i,_ in result]
    before=check(chat,users,ids)
    assert before["pgKeys"] and before["published"]==0 and before["events"]==0
    start=time.monotonic()
    up(*WORKERS)
    _,elapsed=wait_check(chat,users,ids,90,start)
    assert elapsed<=60, elapsed

def s4():
    say("Ожидаются 10 HTTP 201 за ≤2 с каждый и доставка ≤90 с от запуска Kafka.")
    chat,users=fixture()
    compose("stop","kafka")
    result=load(chat,users,10)
    say("HTTP 201 latencies",result)
    ids=[i for i,_ in result]
    before=check(chat,users,ids)
    assert before["pgKeys"] and before["published"]==0
    compose("restart",*ROLES)
    assert check(chat,users,ids)["pgKeys"]
    start=time.monotonic()
    compose("start","kafka")
    _,elapsed=wait_check(chat,users,ids,110,start)
    assert max(t for _,t in result)<=2 and elapsed<=90

def crash(replicas):
    say("Ожидаются 300 HTTP 201, 300 событий и 900 уведомлений, 10 клиентов, три SIGKILL.")
    up(*WORKERS,replicas=replicas)
    stable(replicas)
    chat,users=fixture()
    result=[]
    for wave in range(4):
        started=threading.Event()
        with concurrent.futures.ThreadPoolExecutor(max_workers=1) as control:
            task=control.submit(load,chat,users,75,10,.20,started)
            if wave<3:
                assert started.wait(5)
                assert not task.done()
                compose("kill","-s","SIGKILL",*WORKERS)
                say("HTTP wave still active at end of SIGKILL command",not task.done())
                time.sleep(3)
                compose("start",*WORKERS)
            result.extend(task.result())
    ids=[i for i,_ in result]
    say("HTTP 201",len(ids),"unique",len(set(ids)),"max seconds",max(t for _,t in result))
    data,_=wait_check(chat,users,ids,180)
    assert len(ids)==300 and data["order"]
    stable(replicas)

def s7():
    say("Ожидаются возрастающие интервалы retry, терминальный отказ, успешная аналитика и карантин.")
    env=dict(ENV,NOTIFICATION_RETRY_INITIAL_MS="1000",NOTIFICATION_RETRY_MAX_MS="4000",
             NOTIFICATION_RETRY_MAX_ATTEMPTS="3")
    compose("up","-d","--scale","publisher=1","--scale","analytics=1","--scale","notifications=1",*WORKERS,env=env)
    stable()
    chat,users=fixture()
    other,other_users=fixture()
    first,_=post(chat,users,"ordinary before")
    failed,_=post(chat,users,"!fail acceptance")
    last,_=post(chat,users,"ordinary after")
    independent,_=post(other,other_users,"independent while retrying")
    compose("exec","-T","kafka","/opt/kafka/bin/kafka-console-producer.sh","--bootstrap-server","kafka:29092",
            "--topic","message.sent",source="{acceptance broken json\n")
    after_poison,_=post(other,other_users,"ordinary after malformed Kafka")
    data,_=wait_check(chat,users,[first,failed,last],35,failed=failed)
    wait_check(other,other_users,[independent,after_poison],35)
    assert len(data["failedJobs"])==3
    for j in data["failedJobs"]:
        from datetime import datetime
        assert j["status"]=="failed" and len(j["history"])==3
        history=[datetime.fromisoformat(h["at"]) for h in j["history"]]
        assert (history[2]-history[1])>(history[1]-history[0])
    app(DB+f"""
const failed={json.dumps(failed)}, independent={json.dumps(independent)};
const failures=await db.collection('notification_jobs').find({{messageId:failed,status:'failed'}}).toArray();
const independentJobs=await db.collection('notification_jobs').find({{messageId:independent,status:'sent'}}).toArray();
const quarantine=await db.collection('consumer_dead_letters').find({{value:Buffer.from('{{acceptance broken json').toString('base64')}}).toArray();
console.log(JSON.stringify({{failures,independentJobs,quarantine}}));
if (quarantine.length!==2 || independentJobs.length!==3 || independentJobs.some(j=>j.completedAt>=failures[0].completedAt)) process.exitCode=1;
await Promise.all([prisma.$disconnect(),closeMongo()]);
""")

def s8():
    say("Ожидаются ≤10 с, коды выхода без 137 и сохранение всех HTTP 201.")
    chat,users=fixture()
    finish=threading.Event()
    ids=[]
    failures=[]
    def traffic():
        while not finish.is_set():
            try:
                ids.append(post(chat,users,"shutdown workload")[0])
            except OSError as error:
                failures.append(type(error).__name__)
            time.sleep(.04)
    containers=compose("ps","-q",*ROLES).split()
    with concurrent.futures.ThreadPoolExecutor(max_workers=10) as pool:
        for _ in range(10):
            pool.submit(traffic)
        try:
            deadline=time.monotonic()+15
            while len(ids)<20 and time.monotonic()<deadline:
                time.sleep(.05)
            assert len(ids)>=20
            start=time.monotonic()
            compose("stop")
            elapsed=time.monotonic()-start
        finally:
            finish.set()
    states=command(["docker","inspect","--format","{{.Name}} {{.State.ExitCode}} {{.State.FinishedAt}}",*containers])
    say("stop seconds",elapsed,"HTTP 201",len(ids),"interrupted requests",len(failures))
    up()
    # A request interrupted after commit may legitimately exist without a client response.
    app(DB+f"""
const ids={json.dumps(ids)};
const messages=await prisma.message.count({{where:{{id:{{in:ids}}}}}});
const outbox=await prisma.outboxEvent.count({{where:{{aggregateId:{{in:ids}}}}}});
console.log(JSON.stringify({{acknowledged:ids.length,messages,outbox}}));
if (messages!==ids.length||outbox!==ids.length) process.exitCode=1;
await Promise.all([prisma.$disconnect(),closeMongo()]);
""")
    assert elapsed<=10 and all(line.split()[1]!="137" for line in states.splitlines())

def s9():
    say("Ожидаются ≤30 с и CACHED для npm ci. Временно меняется одна строка комментария.")
    path=Path("src/shutdown.ts")
    original=path.read_bytes()
    try:
        path.write_bytes(original.replace(b"  let stopping",b"  // Acceptance rebuild probe\n  let stopping",1))
        start=time.monotonic()
        output=compose("--progress","plain","build",env=dict(ENV,BUILDKIT_PROGRESS="plain"),combined=True)
        elapsed=time.monotonic()-start
        say("build seconds",elapsed)
        import re
        assert len(re.findall(r"(?m)^(#\d+) .* RUN npm ci[^\n]*\n\1 CACHED",output))>=2
        assert elapsed<=30
    finally:
        path.write_bytes(original)
        say("Original bytes restored",path.read_bytes()==original)

def s10():
    say("Ожидается non-root runtime без .env, .git, компиляторов и линтеров.")
    image=ENV["MESSENGER_RUNTIME_IMAGE"]
    command(["docker","history","--no-trunc",image])
    user=command(["docker","run","--rm","--entrypoint","id",image])
    assert "uid=0(" not in user
    command(["docker","run","--rm","--entrypoint","sh",image,"-ec",
             "find /app -name '.env*' -o -name .git; test -z \"$(find /app -name '.env*' -o -name .git)\"; "
             "for pkg in prisma typescript tsx eslint prettier; do test ! -e /app/node_modules/$pkg; done; "
             "for tool in gcc make python3; do ! command -v \"$tool\"; done; echo runtime-audit-ok"])
    command(["docker","images",image])
    command(["docker","image","inspect","--format","{{.Size}}",image])

def s11():
    say("Ожидаются ненулевой lag, состояние участников, PENDING и ручной разбор за ≤60 с.")
    stable()
    compose("stop","analytics")
    chat,users=fixture()
    post(chat,users,"lag probe")
    deadline=time.monotonic()+15
    while True:
        d=json.loads(compose("exec","-T","api","node","dist/src/ops/task10.js",echo=False))
        if any(int(p["lag"] or 0)>0 for p in d["kafka"]["groups"][0]["offsets"]["partitions"]):
            break
        assert time.monotonic()<deadline
        time.sleep(.3)
    compose("stop","publisher")
    post(chat,users,"outbox probe")
    start=time.monotonic()
    d=json.loads(compose("exec","-T","api","node","dist/src/ops/task10.js"))
    elapsed=time.monotonic()-start
    say("CLI seconds",elapsed)
    try:
        assert elapsed<=60 and d["postgres"]["pending"]>=1
        a,n=d["kafka"]["groups"]
        assert a["membership"]["activeMembers"]==0 and n["membership"]["activeMembers"]>=1
        assert any(int(p["lag"] or 0)>0 for p in a["offsets"]["partitions"])
        assert d["mongo"]["notificationJobs"]["failed"]>=3 and d["mongo"]["deadLetters"]>=2
    finally:
        up(*WORKERS)

def s12():
    say("Ожидается ≤3 GB после 120 секунд простоя.")
    stable()
    start=time.monotonic()
    time.sleep(120)
    containers=compose("ps","-q").split()
    stats=command(["docker","stats","--no-stream","--format","{{.Name}} {{.MemUsage}}",*containers])
    import re
    factors={"B":1,"KiB":1024,"MiB":1024**2,"GiB":1024**3}
    total=sum(float(value)*factors[unit] for value,unit in re.findall(r"([0-9.]+)([KMG]?i?B) /",stats))
    say("idle seconds",time.monotonic()-start,"container count",len(containers),"sum bytes",round(total))
    assert len(containers)>=8 and 0<total<=3_000_000_000

SCENARIOS={2:s2,3:s3,4:s4,5:lambda:crash(1),6:lambda:crash(2),7:s7,8:s8,9:s9,10:s10,11:s11,12:s12}

if __name__=="__main__":
    labels=subprocess.check_output(COMPOSE+["ps","-aq"],text=True,env=ENV).split()
    if not labels:
        raise SystemExit("Dedicated acceptance project must already be initialized")
    had_failures = False
    for number in map(int,sys.argv[1:]):
        SEEN.clear()
        with (DIRECTORY/f"S{number}.txt").open("w") as LOG:
            say("Compose project",PROJECT,"environment file /dev/null")
            try:
                SCENARIOS[number]()
                say("PASS")
                print(f"S{number} PASS",flush=True)
            except Exception as error:
                had_failures = True
                import traceback
                say(traceback.format_exc())
                say("FAIL:",repr(error))
                print(f"S{number} FAIL: {error!r}",flush=True)
    raise SystemExit(1 if had_failures else 0)
