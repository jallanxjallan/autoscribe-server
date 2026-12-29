"""Admission and lease management owned by the execution worker."""
from contextlib import closing, contextmanager
import json
import os
from pathlib import Path
import threading
import time

from .ids import validate_worker_job_id
from .ledger import connect
from .models.call import Plan, RuntimeStore
from .worker_wire import KEY, SHA, digest, matches, record, require

TTL = int(os.environ.get('AUTOSCRIBE_PLAN_TTL_SECONDS', '900'))
require(30 <= TTL <= 86400, 'invalid_plan_ttl')


def plan_key(runtime):
    require(matches(r'[0-9a-f]{32}', runtime), 'invalid_runtime_id')
    return 'asc:plan:' + runtime


def validate(snapshot):
    from .plan_promotion import checksum, validate_components
    from .worker import load_registry
    require(set(snapshot) == {'schema','job_id','owner_id','runtime_id','approval','versions','plan'}
            and snapshot['schema'] == 'asc.snapshot.v1' and matches(SHA, snapshot['approval'])
            and matches(KEY, snapshot['owner_id']), 'invalid_snapshot')
    validate_worker_job_id(snapshot['job_id'])
    plan_key(snapshot['runtime_id'])
    plan = Plan.model_validate(snapshot['plan'])
    require(matches(r'[0-9a-f]{40}', plan.revision), 'invalid_revision')
    release = Path(os.environ['AUTOSCRIBE_RELEASE_ROOT']).resolve(strict=True)
    registry = load_registry(release / 'extensions/registry.json')
    declared = json.loads((release / 'manifest.json').read_text())['script_dependencies']
    components = {entry['component']:entry for entry in declared}
    require(len(components) == len(declared), 'ambiguous_component_version')
    versions = snapshot['versions']
    require(isinstance(versions, dict), 'invalid_versions')
    for index, step in enumerate(plan.steps, 1):
        require(step.position == index and step.source_commit == plan.revision
                and matches(SHA, step.content_sha256), 'invalid_graph')
        for item in step.instructions:
            require(item.source_commit == plan.revision and item.kind == item.component
                    and item.kind in ('role','context','task')
                    and digest(item.body.encode()) == item.content_sha256, 'invalid_instruction')
        path = registry.get(step.component)
        observed = None
        if path and path.resolve().is_relative_to(release) and path.is_file() and os.access(path, os.X_OK):
            observed = checksum(path)
        entry = components.get(step.component, {})
        available = (observed is not None and entry.get('sha256') == observed
                     and entry.get('enabled', True) is True
                     and (release / entry['packaged_path']).resolve() == path.resolve())
        expected = versions.get(step.component)
        if not available or not matches(SHA, expected) or expected != observed:
            raise ComponentMismatch(dict(code='component_version_mismatch',step=step.id,
                                         component=step.component,required=expected,observed=observed))
    require(validate_components(plan, release)['components'] == versions, 'component_contract_mismatch')
    return plan


class ComponentMismatch(ValueError):
    pass


def admit(ledger, frame, client=None):
    require(set(frame) == {'type','snapshot','digest'} and frame['type'] == 'snapshot'
            and isinstance(frame['snapshot'], str), 'invalid_snapshot_frame')
    raw = frame['snapshot']
    fingerprint = digest(raw.encode())
    require(fingerprint == frame['digest'], 'snapshot_digest_mismatch')
    snapshot = record(raw.encode() + b'\n')
    plan = validate(snapshot)
    runtime = snapshot['runtime_id']
    binding = (runtime, snapshot['job_id'], snapshot['owner_id'], plan.id, plan.revision, fingerprint)
    with closing(connect(ledger)) as db, db:
        db.execute('BEGIN IMMEDIATE')
        db.execute("""CREATE TABLE IF NOT EXISTS runtime_bindings(
          runtime TEXT PRIMARY KEY, job TEXT, owner TEXT, slug TEXT, revision TEXT,
          fingerprint TEXT, UNIQUE(job,slug))""")
        db.execute('INSERT OR IGNORE INTO runtime_bindings VALUES(?,?,?,?,?,?)', binding)
        row = db.execute('SELECT * FROM runtime_bindings WHERE runtime=?', (runtime,)).fetchone()
        require(row and tuple(row) == binding, 'runtime_conflict')
    redis = RuntimeStore(client).client
    ok = redis.command('EVAL', """
        local old = redis.call('GET',KEYS[1])
        if old and old ~= ARGV[1] then return 0 end
        redis.call('SET',KEYS[1],ARGV[1],'EX',ARGV[2])
        return 1
    """, 1, plan_key(runtime), raw, TTL)
    require(ok == 1, 'snapshot_conflict')
    return dict(runtime_id=runtime, digest=fingerprint)


def resolve(notice, group, client, replay=None):
    key = plan_key(group['runtime_id'])
    raw = client.command('GET', key)
    if raw is None and replay:
        replay(group)
        raw = client.command('GET', key)
    require(raw and digest(raw.encode()) == group['snapshot_digest'], 'snapshot_unavailable')
    snapshot = json.loads(raw)
    require(all(snapshot[k] == notice[k] for k in ('job_id','owner_id'))
            and snapshot['runtime_id'] == group['runtime_id']
            and snapshot['plan']['id'] == group['plan_id']
            and snapshot['plan']['revision'] == group['control_revision'], 'foreign_snapshot')
    return validate(snapshot)


def preflight(notice):
    client = RuntimeStore().client
    for group in notice['groups']:
        resolve(notice, group, client)


@contextmanager
def lease(ledger, notice, client, worker):
    def replay(group):
        frame = record(worker.snapshot(notice['job_id'], group['runtime_id']))
        require(frame['digest'] == group['snapshot_digest'], 'replay_digest_mismatch')
        admit(ledger, frame, client)

    def renew():
        for group in notice['groups']:
            if not client.command('EXPIRE', plan_key(group['runtime_id']), TTL):
                replay(group)

    stop = threading.Event()
    failed = threading.Event()

    def maintain():
        while not stop.wait(min(240, TTL // 3)):
            try:
                renew()
            except Exception:
                failed.set()
                return

    renew()
    thread = threading.Thread(target=maintain, daemon=True)
    thread.start()
    try:
        def select(group):
            require(not failed.is_set(), 'snapshot_renewal_failed')
            return resolve(notice, group, client, replay)
        yield select
    finally:
        stop.set()
        thread.join(timeout=2)


def renew_queued(ledger):
    """Bound pre-execution renewal independently of the finite unit."""
    client = RuntimeStore().client
    with closing(connect(ledger)) as db:
        rows = db.execute("""SELECT metadata FROM client_submissions
            WHERE state='worker-claimed' AND location LIKE 'worker:%' AND submitted_at>?""",
            (time.time() - 86400,)).fetchall()
    for row in rows:
        for group in json.loads(row[0])['notice'].get('groups', []):
            client.command('EXPIRE', plan_key(group['runtime_id']), TTL)
