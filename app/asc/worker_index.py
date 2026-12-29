"""Finite worker's Redis record boundary. A step is claimed before external I/O."""
from dataclasses import dataclass
import json
import os
from pathlib import Path

from .component_io import model_input, retrieve, run_raw, script_input
from .ids import validate_worker_job_id
from .models.call import ProviderResponse
from .worker import load_registry
from .worker_snapshot import plan_key
from .worker_wire import SLUG, canonical, digest, matches, require

RETENTION = 30 * 86400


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

    def enqueue(self, client, prompt):
        root = self.prefix
        plan = plan_key(self.runtime)
        raw = client.command('GET', plan)
        require(raw and digest(raw.encode()) == self.fingerprint, 'snapshot_expired')
        snapshot = json.loads(raw)
        require(snapshot['job_id'] == self.job and snapshot['runtime_id'] == self.runtime, 'foreign_plan')
        status = client.command('EVAL', """
            if redis.call('GET',KEYS[1]) ~= ARGV[1] then return -1 end
            if redis.call('EXISTS',KEYS[2]) == 1 then
                if redis.call('GET',KEYS[3]) ~= ARGV[2] or
                   redis.call('HGET',KEYS[2],'plan') ~= KEYS[1] or
                   redis.call('HGET',KEYS[2],'prompt') ~= KEYS[3] then return -1 end
                return 0
            end
            if redis.call('EXISTS',KEYS[4],KEYS[3]) > 0 then return -1 end
            redis.call('SET',KEYS[3],ARGV[2],'EX',ARGV[3])
            redis.call('HSET',KEYS[2],'plan',KEYS[1],'prompt',KEYS[3])
            redis.call('EXPIRE',KEYS[2],ARGV[3])
            redis.call('SET',KEYS[4],'ready','EX',ARGV[3])
            return 1
        """, 4, plan, root+':index', root+':prompt', root+':state', raw, prompt, RETENTION)
        require(status in (0,1), 'record_conflict')
        return root+':index'

    def read(self, client, name):
        require(matches(r'prompt|plan|(?:output|retrieval|provider):[1-9][0-9]*', name), 'invalid_reference')
        root = self.prefix
        key = plan_key(self.runtime) if name == 'plan' else root + ':' + name
        require(client.command('HGET', root+':index', name) == key, 'invalid_index')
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

    def finish(self, client, position, kind, data, provider=None):
        root = self.prefix
        name = f'{kind}:{position}'
        status = client.command('EVAL', """
            if redis.call('GET',KEYS[1]) ~= ARGV[1] or redis.call('EXISTS',KEYS[2]) ~= 1
               or redis.call('EXISTS',KEYS[3],KEYS[4]) ~= 0 then return 0 end
            redis.call('SET',KEYS[3],ARGV[3],'EX',ARGV[4])
            redis.call('HSET',KEYS[2],ARGV[2],KEYS[3])
            if ARGV[6] ~= '' then
              redis.call('SET',KEYS[4],ARGV[6],'EX',ARGV[4])
              redis.call('HSET',KEYS[2],ARGV[7],KEYS[4])
            end
            redis.call('SET',KEYS[1],ARGV[5],'KEEPTTL')
            return 1
        """, 4, root+':state', root+':index', root+':'+name, root+f':provider:{position}',
            f'running:{position}', name, data, RETENTION, f'done:{position}',
            provider.model_dump_json() if provider else '', f'provider:{position}')
        require(status == 1, 'output_conflict')
        return name

    def execute(self, client, select, group):
        registry = load_registry(Path(os.environ['AUTOSCRIBE_RELEASE_ROOT']).resolve() / 'extensions/registry.json')
        previous = None
        current = 'prompt'
        history = {}
        retrievals = []
        plan = select(group)
        for step in plan.ordered_steps:
            position = step.position
            if position > 1:
                select(group)
            self.start(client, position, previous)
            executable = registry[step.component]
            text = self.read(client, current)
            provider = None
            timeout = float(os.environ.get('AUTOSCRIBE_EXTENSION_TIMEOUT_SECONDS','30'))
            if step.engine_kind == 'rag':
                data = retrieve(executable, step.args, text, timeout)
                retrievals.append(self.finish(client, position, 'retrieval', canonical(data).decode()))
            else:
                if step.engine_kind == 'llm':
                    timeout = float(os.environ.get('AUTOSCRIBE_LLM_TIMEOUT_SECONDS','120'))
                    chain = [json.loads(self.read(client, name)) for name in retrievals]
                    request = model_input(step, text, chain, [], timeout)
                    response = json.loads(run_raw(executable, request, timeout, model=True))
                    output = response.pop('text')
                    provider = ProviderResponse.model_validate(response)
                    require(provider.status == 'completed', 'provider_incomplete')
                else:
                    prompt = self.read(client, 'prompt')
                    data = script_input(step.component, step.args, text, prompt, prompt, prompt,
                                        lambda n: self.read(client, history[n]))
                    output = run_raw(executable, data, timeout)
                require(isinstance(output, str), 'invalid_output')
                current = self.finish(client, position, 'output', output, provider)
                retrievals.clear()
            history[position] = current
            previous = position
        return current
