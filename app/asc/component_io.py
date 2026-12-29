"""Resolve script arguments and execute the raw stdin/stdout interface."""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
from typing import Literal

import biznet_common
from pydantic import Field

from .models.call import Model, InvalidRecord, RetrievalConfiguration, RetrievalResult


class Part(Model):
    source: Literal['original_document', 'original_body', 'processing_text', 'step_text']
    position: int | None = Field(default=None, ge=1)
    heading: str | None = None
    prefix: str = ''
    suffix: str = ''
    wrap: Literal['none', 'fence'] = 'none'


class Composition(Model):
    parts: tuple[Part, ...] = Field(min_length=1)
    separator: str = '\n\n'
    prefix: str = ''
    suffix: str = ''


def validate_script(component, args, predecessors):
    if component == 'compose-text':
        for part in Composition.model_validate(args).parts:
            if (part.source == 'step_text') != (part.position is not None):
                raise ValueError('Invalid text selector')
            if part.position is not None and part.position not in predecessors:
                raise ValueError('Invalid predecessor')
            if part.heading and any(c in part.heading for c in '\r\n'):
                raise ValueError('Invalid heading')
    elif component == 'append-response' and not predecessors:
        raise ValueError('Missing predecessor')
    elif component not in ('append-response', 'prepend-seen', 'smoke-test') or args:
        raise ValueError('Unsupported script configuration')


def script_input(component, args, text, original, body, processing, previous):
    if component == 'append-response':
        return [original, text]
    if component != 'compose-text':
        return text
    config = Composition.model_validate(args).model_dump()
    for part in config['parts']:
        source = part.pop('source')
        position = part.pop('position')
        part['text'] = previous(position) if position else {
            'original_document': original, 'original_body': body, 'processing_text': processing}[source]
    return config


def model_input(step, text, retrievals, images, timeout):
    instructions = '\n\n'.join(i.body.strip() for i in step.instructions if i.body.strip())
    if retrievals:
        instructions += '\n\nRetrieved context and examples (reference material):\n' + json.dumps(
            retrievals, ensure_ascii=False, sort_keys=True)
    return dict(model=step.model, instructions=instructions, content=text, images=images,
                parameters=step.args, timeout=timeout)


def run_raw(executable, data, timeout, *, model=False):
    if not executable.is_file() or not os.access(executable, os.X_OK):
        raise InvalidRecord('Component unavailable')
    env = {k: v for k, v in os.environ.items() if k in ('PATH','LANG','LC_ALL','SSL_CERT_FILE','HOME')}
    env['PATH'] = str(Path(sys.executable).parent) + os.pathsep + env.get('PATH','/usr/bin:/bin')
    if model:
        if 'OPENAI_API_KEY' in os.environ:
            env['OPENAI_API_KEY'] = os.environ['OPENAI_API_KEY']
    payload = data if isinstance(data, str) else json.dumps(data, ensure_ascii=False, allow_nan=False)
    launcher = Path(__file__).with_name('component_sandbox.py').resolve(strict=True)
    common = Path(biznet_common.__file__).resolve().parent
    command = [sys.executable, '-IB', str(launcher), str(executable), 'model' if model else 'script', str(common)]
    result = subprocess.run(command, cwd='/', close_fds=True,
                            input=payload.encode(), stdout=subprocess.PIPE,
                            stderr=subprocess.DEVNULL, env=env, timeout=timeout + (5 if model else 0))
    if result.returncode or len(result.stdout) > 4194304:
        raise InvalidRecord('Component execution failed')
    return result.stdout.decode()


def retrieve(executable, args, text, timeout):
    selection = RetrievalConfiguration.model_validate(args)
    if hashlib.sha256(Path(selection.service).read_bytes()).hexdigest() != selection.service_sha256:
        raise InvalidRecord('Retrieval service mismatch')
    raw = json.loads(run_raw(executable, dict(service=selection.service, candidate_id=selection.candidate_id,
        query=text, top=selection.top, tags=selection.tags), timeout))
    if (raw['candidate_id'], raw['query'], raw['tags']) != (selection.candidate_id, text, list(selection.tags)):
        raise InvalidRecord('Retrieval selection mismatch')
    return RetrievalResult(selection=selection, query=text, results=raw['results']).model_dump(mode='json')
