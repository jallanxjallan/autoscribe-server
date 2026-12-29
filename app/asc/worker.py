"""Resolve indexed inputs and run processing components."""
import json
import os
from pathlib import Path

from .component_io import model_input, retrieve, run_raw, script_input
from .models.call import InvalidRecord, ProviderResponse
from .worker_wire import canonical, require


def load_registry(path: Path) -> dict[str, Path]:
    def unique(entries):
        data = dict(entries)
        if len(data) != len(entries):
            raise InvalidRecord('Ambiguous component registry')
        return data
    raw=json.loads(path.read_text(), object_pairs_hook=unique)
    if not isinstance(raw,dict):raise InvalidRecord('Executable registry must be an object')
    result={}
    for name,target in raw.items():
        if not isinstance(name,str) or not name or any(c.isspace() for c in name) or not isinstance(target,str) or not Path(target).is_absolute():
            raise InvalidRecord('Invalid registered executable')
        result[name]=Path(target)
    return result


def execute(record, ledger, client, select, group):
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
        record.start(client, position, previous)
        executable = registry[step.component]
        text = record.read(client, current)
        provider = None
        timeout = float(os.environ.get('AUTOSCRIBE_EXTENSION_TIMEOUT_SECONDS','30'))
        if step.engine_kind == 'rag':
            data = retrieve(executable, step.args, text, timeout)
            retrievals.append(record.finish(ledger, client, position, 'retrieval', canonical(data).decode()))
        else:
            if step.engine_kind == 'llm':
                timeout = float(os.environ.get('AUTOSCRIBE_LLM_TIMEOUT_SECONDS','120'))
                chain = [json.loads(record.read(client, name)) for name in retrievals]
                request = model_input(step, text, chain, [], timeout)
                record.provider_request(ledger, client, position, canonical(request).decode())
                response = json.loads(run_raw(executable, request, timeout, model=True))
                output = response.pop('text')
                provider = ProviderResponse.model_validate(response)
                require(provider.status == 'completed', 'provider_incomplete')
            else:
                prompt = record.read(client, 'prompt')
                data = script_input(step.component, step.args, text, prompt, prompt, prompt,
                                    lambda n: record.read(client, history[n]))
                output = run_raw(executable, data, timeout)
            require(isinstance(output, str), 'invalid_output')
            current = record.finish(ledger, client, position, 'output', output, provider)
            retrievals.clear()
        history[position] = current
        previous = position
    return current
