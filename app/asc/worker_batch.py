"""Native ASC parent for one Worker batch of single-document Calls."""
from dataclasses import dataclass
from hashlib import sha256
import json
import os
from pathlib import Path

from . import worker_intake as intake
from .control import materialize_plan
from .enqueue import enqueue_record
from .ids import call_identity, new_submission_id, worker_call_identity
from .ledger import record_call
from .models.call import Call, ErrorInfo, RuntimeStore
from .preprocess import prepare
from .worker import load_registry, run_plan
from .worker_wire import LINE, PIPELINE, TRANSFER, canonical, digest, opaque_runtime, require

RETENTION = 30 * 86400


def batch_key(identity):
    # A typed ASC aggregate in the existing Redis runtime, distinct from
    # RuntimeStore's single-document asc.call.v1 records.
    return 'asc:worker-batch:' + identity


@dataclass(frozen=True)
class Batch:
    identity: str
    job: str
    children: dict[str, str]

    @classmethod
    def allocate(cls, ledger, client, notice, manifest):
        identity = worker_call_identity(notice['job_id'])
        require(opaque_runtime(identity), 'invalid_runtime_redis_id')
        children = {item['slug']: new_submission_id() for item in manifest['files']}
        batch = cls(identity, notice['job_id'], children)
        value = dict(schema='asc.worker-batch.v1', call_id=identity, worker_job_id=batch.job,
                     origin_id=notice['origin_id'],
                     source_commit_sha=notice['source_commit_sha'], package_sha256=notice['package_sha256'],
                     plan=manifest['plan'], children=[dict(slug=slug, submission_id=child, call_id=call_identity(child))
                                                       for slug, child in children.items()])
        require(client.command('SET', batch_key(identity), canonical(value).decode(), 'NX') == 'OK',
                'worker_batch_already_allocated')
        # The Redis record already exists. An interruption before either
        # ledger write is recoverable for inspection by the existing identity.
        return batch

    def register(self, ledger, plan):
        record_call(ledger, self.identity, {'runtime': batch_key(self.identity)})
        intake.record_batch(ledger, self.job, self.identity, plan)

    def run(self, ledger, control, client, plan_id, manifest, folder):
        registry_path = Path(os.environ['AUTOSCRIBE_EXTENSION_REGISTRY'])
        require(registry_path.is_absolute(), 'invalid_extension_registry_path')
        registry = load_registry(registry_path)
        results = {}
        for item in manifest['files']:
            slug = item['slug']
            submission = self.children[slug]
            work = folder / slug
            work.mkdir(mode=0o700)
            body = (folder / item['body']).read_bytes().decode()
            staged = prepare(dict(schema='autoscribe.input.v3', submission_id=submission, source_format='markdown',
                                  raw_markdown=body, source={'slug': slug}, routing={'plan_id': plan_id},
                                  baggage={'worker': {'job_id': self.job, 'parent_call_id': self.identity,
                                                      'slug': slug}}), work_dir=work)
            with (work / 'prepared.json').open('xb') as evidence:
                evidence.write(canonical(staged) + b'\n')
                evidence.flush()
                os.fsync(evidence.fileno())
            require(staged.get('plan') == plan_id and staged['source'].get('slug') == slug and staged['status'] == 'ready',
                    'worker_preparation_failed')
            # Worker bodies are already frontmatter-free. A leading delimiter
            # in a body is content, not a second envelope.
            staged.update(content=body, content_sha256=digest(body.encode()))
            child = enqueue_record(record=staged, control_db=control, ledger_db=ledger, client=client, legacy_export=False)
            require(child.created and child.call_id == call_identity(submission), 'worker_child_already_allocated')
            call = Call.load(child.call_id, client)
            try:
                if not call.terminal:
                    call = run_plan(call, client, registry)
            except Exception as exc:
                latest = Call.load(child.call_id, client)
                if not latest.terminal:
                    latest.evolve(error=ErrorInfo(code='worker_component_error', message=str(exc) or type(exc).__name__,
                                                  stage='execution', uncertain=True).model_dump()).save(client)
                raise
            require(call.terminal and not call.error, 'worker_processing_failed')
            # A slug is an identity, never an output path supplied by a model.
            require(call.source.identity == slug, 'worker_result_slug_mismatch')
            path = work / 'processed.md'
            with path.open('xb') as file:
                file.write(call.final_result.delivery_text.encode())
                file.flush()
                os.fsync(file.fileno())
            results[slug] = path
        return results

    def retain(self, client, deadline):
        # Check all existing keys before setting any expiry. Planned but
        # unallocated children have no evidence to expire.
        keys = [batch_key(self.identity), *(RuntimeStore.key(call_identity(child)) for child in self.children.values())]
        state = client.command('EVAL', """
            local parent = redis.call('GET', KEYS[1])
            if not parent or cjson.decode(parent).worker_job_id ~= ARGV[1] then return -1 end
            for i=2,#KEYS do
              local data = redis.call('GET', KEYS[i])
              if data then
                local ref = cjson.decode(data).baggage.worker
                if not ref or ref.job_id ~= ARGV[1] or ref.parent_call_id ~= ARGV[2] then return -1 end
              end
            end
            if tonumber(ARGV[3]) <= tonumber(redis.call('TIME')[1]) then return -1 end
            for i=1,#KEYS do redis.call('EXPIREAT', KEYS[i], ARGV[3]) end
            return 1
            """, len(keys), *keys, self.job, self.identity, deadline)
        require(state == 1, 'worker_retention_unverified')


def production_control(control: Path, plan_id: str, revision: str) -> Path:
    """Select a root-managed snapshot using only authenticated routing fields."""
    from .worker_wire import COMMIT, PLAN, matches

    require(matches(PLAN, plan_id) and matches(COMMIT, revision), 'invalid_production_plan')
    snapshots = Path('/etc/autoscribe/production/cloudflare/plans')
    selected = snapshots / plan_id / revision / 'control.sqlite'
    try:
        info = selected.stat(follow_symlinks=False)
    except FileNotFoundError:
        # Identity-001 baseline. The same revision check applies below.
        selected = control
    else:
        import stat

        require(selected.resolve() == selected and stat.S_ISREG(info.st_mode)
                and info.st_uid == 0 and not info.st_mode & 0o222, 'invalid_production_snapshot')
    validate_plan(selected, plan_id, revision)
    return selected


def validate_plan(control, plan_id, revision):
    require(materialize_plan(control, plan_id).revision == revision, 'worker_plan_not_authorized')


def payload_identity(notice, plan):
    return {key: notice[key] for key in ('job_id', 'origin_id', 'source_commit_sha', 'package_sha256')} | {'plan': plan}


def write_result(folder: Path, notice, manifest, batch, paths):
    require(set(paths) == set(batch.children) and opaque_runtime(batch.identity), 'invalid_worker_export_members')
    files = []
    for item in manifest['files']:
        slug = item['slug']
        path = paths[slug]
        with path.open('rb') as file:
            data = file.read(LINE + 1)
        require(len(data) <= LINE, 'worker_result_line_limit')
        files.append(dict(slug=slug, body_sha256=digest(data)))
    metadata = payload_identity(notice, manifest['plan'])
    response_id = 'result_' + sha256(notice['job_id'].encode()).hexdigest()
    response = {key: value for key, value in metadata.items() if key != 'origin_id'}
    response.update(response_id=response_id, files=files)
    response['response_sha256'] = digest(canonical(response))
    identity = {key: response[key] for key in ('job_id', 'response_id', 'response_sha256')}
    outer = dict(type='pipeline_result', job_id=batch.job, origin_id=notice['origin_id'],
                 runtime_redis_id=batch.identity, manifest=response)
    begin_normal = dict(identity, type='manifest', manifest=response)
    end = dict(identity, type='transfer_end', count=len(files))
    path = folder / 'return.ndjson'
    with path.open('xb') as stream:
        header = canonical(outer) + b'\n'
        normal = canonical(begin_normal) + b'\n'
        require(max(len(header), len(normal)) <= LINE, 'worker_response_manifest_limit')
        stream.write(header)
        total = len(normal)
        for item in files:
            with paths[item['slug']].open('rb') as file:
                data = file.read(LINE + 1)
            require(len(data) <= LINE and digest(data) == item['body_sha256'], 'worker_export_body_changed')
            line = canonical(dict(item, type='body', response_id=response_id, bytes=len(data), body=data.decode())) + b'\n'
            total += len(line)
            require(len(line) <= LINE and total <= TRANSFER, 'worker_response_body_limit')
            stream.write(line)
        last = canonical(end) + b'\n'
        require(total + len(last) <= TRANSFER and stream.tell() + len(last) <= PIPELINE, 'worker_response_transfer_limit')
        stream.write(last)
        stream.flush()
        os.fsync(stream.fileno())
    return path


def write_failure(folder, notice, plan, code, batch):
    value = dict(payload_identity(notice, plan), type='pipeline_failure', failure_code=code)
    if batch is not None:
        require(code != 'allocation_failed' and opaque_runtime(batch.identity), 'invalid_worker_failure_id')
        value['runtime_redis_id'] = batch.identity
    path = folder / 'failure.ndjson'
    with path.open('xb') as stream:
        stream.write(canonical(value) + b'\n')
        stream.flush()
        os.fsync(stream.fileno())
    return path
