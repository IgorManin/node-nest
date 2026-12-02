"""Build this checkout and verify one POST on fresh isolated PostgreSQL/Redis.

Run from the exported index to test exactly the proposed commit. No host ports
or primary volumes are used. Test volumes/images are retained for inspection.
Only this invocation's containers/network are removed in finally.
"""
import json
from pathlib import Path
import subprocess
import time
import uuid

ROOT = Path(__file__).resolve().parents[2]
RUN = "task10-commit-" + uuid.uuid4().hex[:10]
PG = "postgres:16@sha256:be01cf82fc7dbba824acf0a82e150b4b360f3ff93c6631d7844af431e841a95c"
REDIS = "redis:7-alpine@sha256:ff02b58f971e7d7d156a1267e283fcbbeee91773b6aa36c49dac28ecfe28eadf"
containers = []


def run(args, source=None, timeout=300, check=True):
    result = subprocess.run(args, cwd=ROOT, input=source, text=True,
                            capture_output=True, timeout=timeout)
    if check and result.returncode:
        raise RuntimeError(f"Command failed: {args}\n{result.stdout}\n{result.stderr}")
    return result.stdout


def primary():
    ids = run(["docker", "ps", "-aq", "--filter", "label=com.docker.compose.project=node-nest"]).split()
    values = json.loads(run(["docker", "inspect", *ids])) if ids else []
    return {d["Id"]: {"pid": d["State"]["Pid"], "started": d["State"]["StartedAt"],
            "restarts": d["RestartCount"], "cpuset": d["HostConfig"]["CpusetCpus"],
            "volumes": sorted(m["Name"] for m in d["Mounts"] if m["Type"] == "volume"),
            "running": d["State"]["Running"]} for d in values}


before = primary()
network_created = False
database_url = "postgresql://messenger:messenger@postgres:5432/task10_commit_smoke"
try:
    for target in ["runtime", "migrate"]:
        run(["docker", "build", "--target", target, "-t", RUN + ":" + target, "."], timeout=600)
    run(["docker", "network", "create", RUN])
    network_created = True
    for name in ["postgres", "redis"]:
        volume = RUN + "_" + name
        run(["docker", "volume", "create", volume])
        assert volume not in {v for d in before.values() for v in d["volumes"]}
        containers.append(RUN + "-" + name)
        args = ["docker", "run", "-d", "--name", containers[-1], "--network", RUN,
                "--network-alias", name, "--cpuset-cpus", "0-3", "--memory", "512m"]
        if name == "postgres":
            args += ["-e", "POSTGRES_USER=messenger", "-e", "POSTGRES_PASSWORD=messenger",
                     "-e", "POSTGRES_DB=task10_commit_smoke", "-v", volume + ":/var/lib/postgresql/data", PG]
        else:
            args += ["-v", volume + ":/data", REDIS]
        run(args)
    deadline = time.monotonic() + 60
    while True:
        result = subprocess.run(["docker", "exec", RUN + "-postgres", "pg_isready", "-U", "messenger"], capture_output=True)
        if result.returncode == 0:
            break
        assert time.monotonic() < deadline, "PostgreSQL readiness timeout"
        time.sleep(.2)
    migrations = run(["docker", "run", "--rm", "--network", RUN, "--cpuset-cpus", "0-3",
                      "--memory", "512m", "-e", "DATABASE_URL=" + database_url, RUN + ":migrate"])
    assert "All migrations have been successfully applied" in migrations
    print(json.dumps({"kind": "migrations", "command": "prisma migrate deploy", "output": migrations}), flush=True)
    containers.append(RUN + "-api")
    run(["docker", "run", "-d", "--name", containers[-1], "--network", RUN, "--network-alias", "api",
         "--cpuset-cpus", "0-3", "--memory", "768m", "-e", "DATABASE_URL=" + database_url,
         "-e", "REDIS_URL=redis://redis:6379", "-e", "TASK10_DIAGNOSTICS=true", RUN + ":runtime"])
    check = r'''
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { prisma, databasePool, configureApiDatabasePool } from './dist/src/db/prisma.js';
configureApiDatabasePool();
try {
 let healthy=false;
 for(let n=0;n<100;n++) {
  try { healthy=(await fetch('http://api:3000/health')).status===200; } catch {}
  if(healthy)break;
  await new Promise(r=>setTimeout(r,100));
 }
 assert(healthy);
 const users=[randomUUID(),randomUUID()],chat=randomUUID();
 await prisma.user.createMany({data:users.map(id=>({id,username:id,email:id+'@example.invalid'}))});
 await prisma.chat.create({data:{id:chat,type:'GROUP',members:{create:users.map(userId=>({userId}))}}});
 const response=await fetch('http://api:3000/messages',{method:'POST',headers:{'content-type':'application/json','x-request-id':'commit-smoke'},body:JSON.stringify({chatId:chat,senderId:users[0],text:'Commit smoke 🙂'})});
 const body=await response.json();assert.equal(response.status,201);assert.deepEqual(Object.keys(body),['id']);
 // This checker has its own connection, independent of the API process.
 const messages=await prisma.message.findMany({where:{chatId:chat}});
 const outbox=await prisma.outboxEvent.findMany({where:{chatId:chat}});
 assert.equal(messages.length,1);assert.equal(messages[0].id,body.id);
 assert.equal(outbox.length,1);assert.equal(outbox[0].aggregateId,body.id);
 assert.deepEqual(outbox[0].payload.recipientIds,[users[1]]);
 const c=await prisma.chat.findUnique({where:{id:chat}});assert.equal(c.messageSequence,1n);
 const members=await prisma.chatMember.findMany({where:{chatId:chat}});
 assert.equal(members.find(m=>m.userId===users[1]).unreadCount,1);
 assert.equal(members.find(m=>m.userId===users[0]).unreadCount,0);
 const applied=await prisma.$queryRaw`SELECT migration_name FROM "_prisma_migrations" WHERE finished_at IS NOT NULL AND rolled_back_at IS NULL`;
 assert(applied.some(m=>m.migration_name==='20261201170000_message_outbox_function'));
 const timeout=await prisma.$queryRaw`SHOW statement_timeout`;
 assert.equal(timeout[0].statement_timeout,'5s');
 console.log(JSON.stringify({kind:'smoke',ok:true,httpStatus:response.status,body,health:200,messages:1,outbox:1,sequence:'1',recipientUnread:1,senderUnread:0,recipientIds:outbox[0].payload.recipientIds,checkerPoolUsingApiConfiguration:{max:databasePool.options.max,connectionTimeoutMillis:databasePool.options.connectionTimeoutMillis,statementTimeout:timeout[0].statement_timeout}}));
} finally { await prisma.$disconnect(); }
'''
    print(run(["docker", "run", "--rm", "-i", "--network", RUN, "--cpuset-cpus", "0-3", "--memory", "512m",
               "-e", "DATABASE_URL=" + database_url, "--entrypoint", "node", RUN + ":runtime", "--input-type=module", "-"], check), flush=True)
    deadline = time.monotonic() + 5
    trace = None
    while trace is None:
        logs = run(["docker", "logs", RUN + "-api"])
        traces = [json.loads(line) for line in logs.splitlines() if line.startswith('{')]
        trace = next((r for r in traces if r.get('requestId') == 'commit-smoke' and r.get('kind') == 'http-trace'), None)
        assert trace is not None or time.monotonic() < deadline, "API trace timeout"
        if trace is None:
            time.sleep(.05)
    assert trace['status'] == 201 and trace['commitConfirmed'] is True
    print(json.dumps({"kind": "api-confirmation", "commitConfirmed": trace['commitConfirmed'], "status": trace['status']}), flush=True)
finally:
    for name in reversed(containers):
        run(["docker", "rm", "-f", name], check=False)
    if network_created:
        run(["docker", "network", "rm", RUN], check=False)
    after = primary()
    assert after == before, json.dumps({"error": "Primary container state changed", "before": before, "after": after})
    print(json.dumps({"kind": "cleanup", "primaryUnchanged": True, "retainedVolumesPrefix": RUN + "_"}), flush=True)
