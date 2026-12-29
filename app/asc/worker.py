"""One typed component invocation path; provider authority remains in Common."""
from __future__ import annotations
import json
from .component_io import model_input, run_raw, retrieve, script_input
import os
from pathlib import Path
import subprocess
import base64

from .models.call import ProviderResponse
from .settings import release_identity
from .models.call import (Call, Invocation, StepExecution, StepResult,
                          ErrorInfo, InvalidRecord, RetrievalResult, RetrievalConfiguration)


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


def run_extension(executable: Path, invocation: Invocation, timeout: float, client=None) -> StepResult:
    if not executable.is_file() or not os.access(executable,os.X_OK):raise InvalidRecord('Registered component is not executable')
    context = invocation.context
    call = context.load_call(client)
    step = next(x for x in call.plan.steps if x.position == context.position)
    text = invocation.input.text
    if context.engine_kind == 'script':
        data = script_input(context.component, step.args, text, call.source.original_text,
                            call.source.original_body, call.source.processing_text,
                            lambda n: call.result(n).text)
        return invocation.result(text=run_raw(executable, data, timeout))
    if context.engine_kind == 'rag':
        return invocation.result(text=text, data=retrieve(executable, step.args, text, timeout),
                                 assets=invocation.input.assets)
    images = []
    for asset in invocation.input.assets:
        if asset.uri:
            images.append((asset.uri, 'auto'))
        elif text and f']({asset.path})' in text:
            original = next(a for a in call.source.assets if a.path == asset.path and a.sha256 == asset.sha256)
            suffix = Path(asset.path).suffix.lower().lstrip('.')
            kind = {'jpg':'jpeg','jpeg':'jpeg','png':'png','webp':'webp','gif':'gif'}[suffix]
            images.append(('data:image/'+kind+';base64,'+base64.b64encode(bytes.fromhex(original.content_hex)).decode(),'auto'))
    chain = []
    previous = context.input_position
    while previous is not None:
        state = call.steps[str(previous)]
        if state.invocation.context.engine_kind != 'rag':
            break
        chain.insert(0, state.result.data)
        previous = state.invocation.context.input_position
    if text is None:
        text = json.dumps(invocation.input.data, ensure_ascii=False, sort_keys=True, separators=(',',':'))
    response = json.loads(run_raw(executable, model_input(step, text, chain, images, timeout), timeout, model=True))
    content = response.pop('text')
    provider = ProviderResponse.model_validate(response)
    if provider.status != 'completed':
        raise InvalidRecord('Provider incomplete')
    return invocation.result(text=content, provider=provider)


def execute(invocation: Invocation, client, registry: dict[str, Path], *, script_timeout=30.0,llm_timeout=120.0) -> StepResult:
    if invocation.context.release_id!=release_identity():raise InvalidRecord('Component belongs to a different immutable release')
    call=invocation.context.load_call(client)
    position=invocation.context.position
    if str(position) in call.steps:raise InvalidRecord('Step has already started; no automatic replay')
    call.with_step(position,StepExecution(invocation=invocation)).save(client)
    try:
        executable=registry.get(invocation.context.component)
        if executable is None:raise InvalidRecord('Unregistered component')
        timeout = llm_timeout if invocation.context.engine_kind == 'llm' else script_timeout
        result=run_extension(executable,invocation,timeout,client)
        if invocation.context.engine_kind=='rag' and result.status=='completed':
            try:retrieval=RetrievalResult.model_validate(result.data)
            except ValueError as exc:raise InvalidRecord('Malformed canonical retrieval result') from exc
            if retrieval.selection != RetrievalConfiguration.model_validate(invocation.context.configuration):
                raise InvalidRecord('Retrieval selection differs from accepted configuration')
            if retrieval.query!=invocation.input.text or result.text!=invocation.input.text:
                raise InvalidRecord('Retrieval must preserve its predecessor processing text')
        expected=invocation.context
        if (result.call_id,result.step_id,result.position,result.component,result.release_id)!=(expected.call_id,expected.step_id,expected.position,expected.component,expected.release_id):
            raise InvalidRecord('Component result ownership mismatch')
    except (InvalidRecord,ValueError,subprocess.TimeoutExpired,OSError) as exc:
        result=invocation.result(status='failed',error=ErrorInfo(code=type(exc).__name__,
            message='Component execution failed',stage=invocation.context.engine_kind,
            uncertain=isinstance(exc,subprocess.TimeoutExpired)))
    current=Call.load(call.identity,client)
    state=current.steps[str(position)]
    current.with_step(position,StepExecution(invocation=state.invocation,request=state.request,result=result)).save(client)
    return result


def run_plan(call: Call, client, registry: dict[str, Path]) -> Call:
    """Run the accepted native Call to its existing typed terminal state."""
    for step in call.plan.ordered_steps:
        current = Call.load(call.identity, client)
        result = execute(current.invocation(step.position), client, registry,
                         script_timeout=float(os.environ.get('AUTOSCRIBE_EXTENSION_TIMEOUT_SECONDS', '30')),
                         llm_timeout=float(os.environ.get('AUTOSCRIBE_LLM_TIMEOUT_SECONDS', '120')))
        if result.error:
            return Call.load(call.identity, client).evolve(
                error=result.error.model_dump(), final_position=step.position).save(client)
    return Call.load(call.identity, client).evolve(final_position=step.position).save(client)
