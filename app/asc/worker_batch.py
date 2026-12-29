"""Native ASC parent for one Worker batch of single-document Calls."""
from dataclasses import dataclass
from hashlib import sha256
import os
from pathlib import Path

from . import worker_intake as intake
from .worker_index import Record
from .retention import inventory, write
from .worker import execute
from .ids import call_identity, new_submission_id, worker_call_identity
from .ledger import record_call
from .worker_wire import LINE, PIPELINE, TRANSFER, canonical, digest, opaque_runtime, require



def batch_key(identity):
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
        routing = {slug:g['runtime_id'] for g in notice['groups'] for slug in g['slugs']}
        value = dict(schema='asc.worker-batch.v1', call_id=identity, worker_job_id=batch.job,
                     origin_id=notice['origin_id'],
                     source_commit_sha=notice['source_commit_sha'], package_sha256=notice['package_sha256'],
                     plan=manifest['plan'], children=[dict(slug=slug, runtime_id=routing[slug], submission_id=child, call_id=call_identity(child))
                                                       for slug, child in children.items()])
        key = batch_key(identity)
        inventory(ledger, batch.job, None, key)
        require(write(client, batch.job, None, (key, *(f'asc:retain:runtime:{r}' for r in sorted(set(routing.values())))), """
            local deadline = expiry()
            for i=4,#KEYS do deadline = math.max(deadline, tonumber(redis.call('GET',KEYS[i]) or 0)) end
            return redis.call('SET',KEYS[3],ARGV[1],'NX','EXAT',deadline)
        """, canonical(value).decode()) == 'OK', 'worker_batch_already_allocated')
        return batch

    def register(self, ledger, plan):
        record_call(ledger, self.identity, {'runtime': batch_key(self.identity)})
        intake.record_batch(ledger, self.job, self.identity, plan)

    def run(self, ledger, select, client, notice, manifest, folder):
        routes = {slug:g for g in notice['groups'] for slug in g['slugs']}
        results = {}
        pending = []
        for item in manifest['files']:
            slug = item['slug']
            group = routes[slug]
            submission = self.children[slug]
            body = (folder / item['body']).read_bytes().decode()
            record = Record(self.job, group['runtime_id'], slug, group['snapshot_digest'])
            index = record.enqueue(ledger, client, body)
            record_call(ledger, call_identity(submission), {'runtime':index})
            pending.append((record, group))
        for record, group in pending:
            output = execute(record, ledger, client, select, group)
            results[record.slug] = (record, output)
        return results

def payload_identity(notice, plan):
    return {key: notice[key] for key in ('job_id', 'origin_id', 'source_commit_sha', 'package_sha256')} | {'plan': plan}


def write_result(folder: Path, notice, manifest, batch, client, outputs):
    require(set(outputs) == set(batch.children) and opaque_runtime(batch.identity), 'invalid_worker_export_members')
    files = []
    for item in manifest['files']:
        slug = item['slug']
        record, output = outputs[slug]
        data = record.read(client, output).encode()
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
            record, output = outputs[item['slug']]
            data = record.read(client, output).encode()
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
