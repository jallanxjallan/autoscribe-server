"""Admission and lease management owned by the execution worker."""
from contextlib import closing
import json
import os
from pathlib import Path
from hashlib import file_digest

from .ids import validate_worker_job_id
from .ledger import connect
from .models.call import Plan
from biznet_common.redis import RedisClient
from .component_io import validate_script
from .retention import inventory, write
from .worker_wire import KEY, SHA, digest, matches, record, require

def redis_client():
    return RedisClient(os.environ.get('AUTOSCRIBE_REDIS_HOST', '127.0.0.1'),
                       int(os.environ.get('AUTOSCRIBE_REDIS_PORT', '16380')))


def plan_key(runtime):
    require(matches(r'[0-9a-f]{32}', runtime), 'invalid_runtime_id')
    return 'asc:plan:' + runtime


def validate(snapshot):
    from .worker import load_registry
    require(set(snapshot) == {'schema','job_id','owner_id','runtime_id','approval','versions','plan'}
            and snapshot['schema'] == 'asc.snapshot.v1' and matches(SHA, snapshot['approval'])
            and matches(KEY, snapshot['owner_id']), 'invalid_snapshot')
    validate_worker_job_id(snapshot['job_id'])
    plan_key(snapshot['runtime_id'])
    plan = Plan.model_validate(snapshot['plan'])
    release = Path(os.environ['AUTOSCRIBE_RELEASE_ROOT']).resolve(strict=True)
    registry = load_registry(release / 'extensions/registry.json')
    declared = json.loads((release / 'manifest.json').read_text())['script_dependencies']
    components = {entry['component']:entry for entry in declared}
    require(len(components) == len(declared), 'ambiguous_component_version')
    versions = snapshot['versions']
    require(isinstance(versions, dict), 'invalid_versions')
    for index, step in enumerate(plan.steps, 1):
        require(step.position == index
                and matches(SHA, step.content_sha256), 'invalid_graph')
        for item in step.instructions:
            require(item.kind == item.component
                    and item.kind in ('role','context','task')
                    and digest(item.body.encode()) == item.content_sha256, 'invalid_instruction')
        path = registry.get(step.component)
        observed = None
        if path and path.resolve().is_relative_to(release) and path.is_file() and os.access(path, os.X_OK):
            with path.open('rb') as executable:
                observed = file_digest(executable, 'sha256').hexdigest()
        entry = components.get(step.component, {})
        available = (observed is not None and entry.get('sha256') == observed
                     and entry.get('enabled', True) is True
                     and (release / entry['packaged_path']).resolve() == path.resolve())
        expected = versions.get(step.component)
        if not available or not matches(SHA, expected) or expected != observed:
            raise ComponentMismatch(dict(code='component_version_mismatch',step=step.id,
                                         component=step.component,required=expected,observed=observed))
        if step.engine_kind == 'llm':
            from biznet_common.llm import _validate, resolve_model
            models = json.loads((release / 'manifest.json').read_text())['model_catalogue']
            require(step.engine == 'chatgpt' and step.component in (models.keys() | set(models.values())),
                    'unsupported_model')
            resolve_model('autoscribe-worker', step.component)
            _validate('autoscribe-worker', step.args, 120)
            import openai
            require(bool(openai.__version__), 'provider_sdk_unavailable')
        elif step.engine_kind == 'rag':
            require(False, 'retrieval_candidate_not_qualified')
        else:
            validate_script(step.component, step.args, {s.position for s in plan.steps if s.position < step.position})
    require(set(versions) == {step.component for step in plan.steps}, 'component_contract_mismatch')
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
    inventory(ledger, snapshot['job_id'], runtime, plan_key(runtime))
    with closing(connect(ledger)) as db, db:
        db.execute('BEGIN IMMEDIATE')
        db.execute("""CREATE TABLE IF NOT EXISTS runtime_bindings(
          runtime TEXT PRIMARY KEY, job TEXT, owner TEXT, slug TEXT, revision TEXT,
          fingerprint TEXT, UNIQUE(job,slug))""")
        created = db.execute('INSERT OR IGNORE INTO runtime_bindings VALUES(?,?,?,?,?,?)', binding).rowcount
        row = db.execute('SELECT * FROM runtime_bindings WHERE runtime=?', (runtime,)).fetchone()
        require(row and tuple(row) == binding, 'runtime_conflict')
    result = write(client or redis_client(), snapshot['job_id'], runtime, (plan_key(runtime),), """
        local old = redis.call('GET',KEYS[3])
        if old then return old == ARGV[1] and 1 or -1 end
        if ARGV[2] ~= '1' then return 0 end
        redis.call('SET',KEYS[3],ARGV[1],'EXAT',expiry())
        return 1
    """, raw, created)
    require(result != 0, 'snapshot_expired_or_unconfirmed')
    require(result == 1, 'snapshot_conflict')
    return dict(runtime_id=runtime, digest=fingerprint)


def resolve(notice, group, client):
    key = plan_key(group['runtime_id'])
    raw = client.command('GET', key)
    require(raw is not None, 'snapshot_expired_or_missing')
    require(digest(raw.encode()) == group['snapshot_digest'], 'snapshot_digest_mismatch')
    snapshot = json.loads(raw)
    require(all(snapshot[k] == notice[k] for k in ('job_id','owner_id'))
            and snapshot['runtime_id'] == group['runtime_id']
            and snapshot['plan']['id'] == group['plan_id'], 'foreign_snapshot')
    return validate(snapshot)


def preflight(notice):
    client = redis_client()
    for group in notice['groups']:
        resolve(notice, group, client)


