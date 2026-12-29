"""Finite worker's Redis record boundary. A step is claimed before external I/O."""
from dataclasses import dataclass
import json

from .ids import validate_worker_job_id
from .worker_snapshot import plan_key
from .worker_wire import SLUG, digest, matches, require

from .retention import inventory, write


@dataclass(frozen=True)
class Record:
    job: str
    runtime: str
    slug: str
    fingerprint: str

    @property
    def prefix(self):
        validate_worker_job_id(self.job)
        plan_key(self.runtime)
        require(matches(SLUG, self.slug), 'invalid_record')
        return f'asc:record:{self.job}:{self.runtime}:{self.slug}'

    def enqueue(self, ledger, client, prompt):
        root = self.prefix
        plan = plan_key(self.runtime)
        raw = client.command('GET', plan)
        require(raw and digest(raw.encode()) == self.fingerprint, 'snapshot_expired')
        snapshot = json.loads(raw)
        require(snapshot['job_id'] == self.job and snapshot['runtime_id'] == self.runtime, 'foreign_plan')
        keys = (plan, root+':index', root+':prompt', root+':state')
        inventory(ledger, self.job, self.runtime, *keys[1:])
        status = write(client, self.job, self.runtime, keys, """
            if redis.call('GET',KEYS[3]) ~= ARGV[1] then return -1 end
            if redis.call('EXISTS',KEYS[4]) == 1 then
                if redis.call('GET',KEYS[5]) ~= ARGV[2] or
                   redis.call('HGET',KEYS[4],'plan') ~= KEYS[3] or
                   redis.call('HGET',KEYS[4],'prompt') ~= KEYS[5] then return -1 end
                return 0
            end
            if redis.call('EXISTS',KEYS[6],KEYS[5]) > 0 then return -1 end
            redis.call('SET',KEYS[5],ARGV[2],'EXAT',expiry())
            redis.call('HSET',KEYS[4],'plan',KEYS[3],'prompt',KEYS[5])
            redis.call('EXPIREAT',KEYS[4],expiry())
            redis.call('SET',KEYS[6],'ready','EXAT',expiry())
            return 1
        """, raw, prompt)
        require(status in (0,1), 'record_conflict')
        return root+':index'

    def read(self, client, name):
        require(matches(r'prompt|plan|(?:output|retrieval|provider|request):[1-9][0-9]*', name), 'invalid_reference')
        root = self.prefix
        key = plan_key(self.runtime) if name == 'plan' else root + ':' + name
        reference = client.command('HGET', root+':index', name)
        require(reference is not None, 'index_expired_or_missing')
        require(reference == key, 'invalid_index')
        raw = client.command('GET', key)
        require(isinstance(raw, str), 'missing_content')
        if name == 'plan':
            require(digest(raw.encode()) == self.fingerprint, 'foreign_snapshot')
        return raw

    def start(self, client, position, previous):
        raw = self.read(client,'plan')
        status = client.command('EVAL', """
            if redis.call('GET',KEYS[1]) ~= ARGV[1] or redis.call('GET',KEYS[2]) ~= ARGV[2] then return 0 end
            redis.call('SET',KEYS[2],ARGV[3],'KEEPTTL')
            return 1
        """, 2, plan_key(self.runtime), self.prefix+':state', raw,
            'ready' if previous is None else f'done:{previous}', f'running:{position}')
        require(status == 1, 'step_unavailable_or_uncertain')

    def provider_request(self, ledger, client, position, data):
        root = self.prefix
        name = f'request:{position}'
        key = root + ':' + name
        inventory(ledger, self.job, self.runtime, key)
        accepted = write(client, self.job, self.runtime,
                         (root+':state', root+':index', key, plan_key(self.runtime)), """
            if redis.call('GET',KEYS[3]) ~= ARGV[1] or redis.call('EXISTS',KEYS[4],KEYS[6]) ~= 2 then
                return 0
            end
            if not redis.call('SET',KEYS[5],ARGV[3],'NX','EXAT',expiry()) then return 0 end
            redis.call('HSET',KEYS[4],ARGV[2],KEYS[5])
            return 1
        """, f'running:{position}', name, data)
        require(accepted == 1, 'step_unavailable_or_uncertain')

    def finish(self, ledger, client, position, kind, data, provider=None):
        root = self.prefix
        name = f'{kind}:{position}'
        keys = (root+':state', root+':index', root+':'+name, root+f':provider:{position}', plan_key(self.runtime))
        inventory(ledger, self.job, self.runtime, *(keys[2:4] if provider else keys[2:3]))
        status = write(client, self.job, self.runtime, keys, """
            if redis.call('GET',KEYS[3]) ~= ARGV[1] or redis.call('EXISTS',KEYS[4],KEYS[7]) ~= 2
               or redis.call('EXISTS',KEYS[5],KEYS[6]) ~= 0 then return 0 end
            redis.call('SET',KEYS[5],ARGV[3],'EXAT',expiry())
            redis.call('HSET',KEYS[4],ARGV[2],KEYS[5])
            if ARGV[5] ~= '' then
              redis.call('SET',KEYS[6],ARGV[5],'EXAT',expiry())
              redis.call('HSET',KEYS[4],ARGV[6],KEYS[6])
            end
            redis.call('SET',KEYS[3],ARGV[4],'KEEPTTL')
            return 1
        """,
            f'running:{position}', name, data, f'done:{position}',
            provider.model_dump_json() if provider else '', f'provider:{position}')
        require(status == 1, 'output_conflict')
        return name

