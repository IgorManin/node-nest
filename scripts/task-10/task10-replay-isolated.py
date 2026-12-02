"""Boundary/retention check in its own Compose project; requires Docker + npm ci.
Run: python3 scripts/task-10/task10-replay-isolated.py
Keeps named volumes and evidence; removes only its own containers/network.
"""
import datetime
import json
import os
from pathlib import Path
import shutil
import socket
import subprocess
import tempfile
import uuid

ROOT = Path(__file__).resolve().parents[2]
RUN = 'task10-replay-' + uuid.uuid4().hex[:10]
STAMP = datetime.datetime.now(datetime.timezone.utc).strftime('%Y%m%dT%H%M%SZ')
LOG = ROOT / 'docs/task-10-evidence' / ('replay-14d-' + STAMP + '.txt')
ENV = dict(os.environ)
ENV.update(DATABASE_URL='postgresql://messenger:messenger@127.0.0.1:25432/task10_replay_boundary?schema=public',
           MONGODB_URL='mongodb://127.0.0.1:27018', MONGODB_DB='task10_replay_boundary',
           KAFKA_BROKERS='127.0.0.1:1')
# Pinned images from the production Compose; independent ports and volumes.
compose = dict(services={
    'postgres': dict(image='postgres:16@sha256:be01cf82fc7dbba824acf0a82e150b4b360f3ff93c6631d7844af431e841a95c',
                     environment=dict(POSTGRES_USER='messenger', POSTGRES_PASSWORD='messenger', POSTGRES_DB='task10_replay_boundary'),
                     ports=['127.0.0.1:25432:5432'], volumes=['postgres_data:/var/lib/postgresql/data'],
                     mem_limit='512m', cpuset='0-3',
                     healthcheck=dict(test=['CMD', 'pg_isready', '-U', 'messenger', '-d', 'task10_replay_boundary'], interval='2s', timeout='2s', retries=30)),
    'mongo': dict(image='mongo:8@sha256:5211c51171f57ae60842b11664bb244628971b3d35325762a97888337b9bb0db',
                  ports=['127.0.0.1:27018:27017'], volumes=['mongo_data:/data/db'], mem_limit='768m', cpuset='0-3',
                  healthcheck=dict(test=['CMD', 'mongosh', '--quiet', '--eval', 'quit(db.adminCommand({ping:1}).ok===1?0:1)'], interval='2s', timeout='3s', retries=30))},
    volumes=dict(postgres_data={}, mongo_data={}))
with tempfile.TemporaryDirectory(prefix=RUN) as directory, LOG.open('x', buffering=1) as log:
    config = Path(directory) / 'compose.json'
    config.write_text(json.dumps(compose))
    base = ['docker', 'compose', '--env-file', '/dev/null', '-p', RUN, '-f', str(config)]

    def run(args, timeout=120):
        log.write('$ ' + ' '.join(args) + '\n')
        result = subprocess.run(args, cwd=ROOT, env=ENV, capture_output=True, text=True, timeout=timeout)
        log.write(result.stdout + result.stderr + '\nEXIT ' + str(result.returncode) + '\n')
        log.flush()
        if result.returncode:
            raise RuntimeError('Command failed: ' + ' '.join(args))
        return result.stdout

    assert shutil.disk_usage(ROOT).free > 20 * 1024**3
    for port in [25432, 27018]:
        with socket.socket() as sock:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            sock.bind(('127.0.0.1', port))
    log.write(json.dumps(dict(project=RUN, config=compose, environment={k: ENV[k] for k in ['DATABASE_URL','MONGODB_URL','MONGODB_DB','KAFKA_BROKERS']}, host_free=shutil.disk_usage(ROOT).free)) + '\n')
    try:
        run(base + ['up', '-d', '--wait'])
        run(['npx', 'prisma', 'migrate', 'deploy'])
        run(['node', '--import', 'tsx', 'scripts/task-10/task10-replay-indexes.ts', '--apply'])
        run(['node', '--import', 'tsx', 'scripts/task-10/task10-replay-boundary.ts'])
        run(['node', '--import', 'tsx', 'scripts/task-10/task10-replay-indexes.ts'])
        run(['node', '--import', 'tsx', 'scripts/task-10/task10-publisher-heads.ts'])
        run(['node', '--import', 'tsx', 'scripts/task-10/task10-http-boundaries.ts'])
        run(['node', '--import', 'tsx', 'scripts/task-10/task10-pool-timeout.ts'])
        run(['node', '--import', 'tsx', 'scripts/task-10/task10-rollback-failure.ts'])
        run(['node', '--import', 'tsx', 'scripts/task-10/task10-admission.ts'])
        query = 'SELECT md5(string_agg(row_to_json(o)::text, chr(10) ORDER BY id)) FROM "OutboxEvent" o;'
        sql = base + ['exec', '-T', 'postgres', 'psql', '-U', 'messenger', '-d', 'task10_replay_boundary', '-Atqc', query]
        before = run(sql)
        run(base + ['restart'])
        run(base + ['up', '-d', '--wait'])
        after = run(sql)
        assert before == after, 'Outbox changed after restart'
        log.write('PASS all source fields hash unchanged across PostgreSQL/MongoDB restart: ' + before)
        run(['node', '--import', 'tsx', 'scripts/task-10/task10-history-audit.ts'])
        log.write('Synthetic boundary/source persistence only. No proof of real 14-day history or target VPS capacity. Volumes retained for inspection: ' + RUN + '\n')
    finally:
        run(base + ['down'])
print(LOG)
