"""Sealed Worker input and confirmed return framing. No application retries."""
from __future__ import annotations

from contextlib import closing
from hashlib import sha256
from http.client import HTTPSConnection, HTTPException, HTTPResponse
import json
import os
import io
import re
import ssl
import time
from urllib.parse import urlsplit

from .ids import validate_worker_job_id

MIME = 'application/x-ndjson'
USER_AGENT = 'AutoScribe-Python-Pipeline/1'
LINE = 8 * 1024 * 1024
TRANSFER = 64 * 1024 * 1024
PIPELINE = TRANSFER + LINE
SLUG = r'[a-z]{3}_[0-9A-HJKMNP-TV-Z]{16}'
KEY = r'[A-Za-z0-9][A-Za-z0-9._-]{0,127}'
PLAN = r'[a-z][a-z0-9]*(?:-[a-z0-9]+)*'
SHA = r'[a-f0-9]{64}'
COMMIT = r'(?:[a-f0-9]{40}|[a-f0-9]{64})'
TIMEOUT = 25


class ProtocolError(ValueError):
    """Contains only an allowlisted diagnostic label."""


def require(condition, code):
    if not condition:
        raise ProtocolError(code)


def matches(pattern, value):
    return isinstance(value, str) and re.fullmatch(pattern, value) is not None


def canonical(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(',', ':'), allow_nan=False).encode()


def digest(data):
    return sha256(data).hexdigest()


def pairs(entries):
    result = {}
    for key, value in entries:
        require(key not in result, 'duplicate_field')
        result[key] = value
    return result


def invalid_constant(_):
    raise ProtocolError('invalid_frame')


def record(raw, limit=LINE):
    require(1 < len(raw) <= limit and raw.endswith(b'\n') and b'\n' not in raw[:-1] and b'\r' not in raw, 'invalid_frame')
    try:
        value = json.loads(raw.decode('utf-8'), object_pairs_hook=pairs, parse_constant=invalid_constant)
    except (ValueError, RecursionError):
        raise ProtocolError('invalid_frame') from None
    require(isinstance(value, dict), 'invalid_frame')
    return value


def notification(value):
    require(set(value) == {'groups', 'type', 'job_id', 'owner_id', 'plan_id', 'control_revision', 'origin_id', 'source_commit_sha', 'package_sha256'}
            and value['type'] == 'input_available', 'invalid_notification')
    try:
        validate_worker_job_id(value['job_id'])
    except ValueError:
        raise ProtocolError('invalid_job_id') from None
    require(matches(PLAN, value['plan_id']) and matches(COMMIT, value['control_revision'])
            and matches(KEY, value['owner_id']) and matches(KEY, value['origin_id'])
            and matches(COMMIT, value['source_commit_sha']) and matches(SHA, value['package_sha256']),
            'invalid_notification')
    groups = value['groups']
    require(isinstance(groups, list) and 0 < len(groups) <= 128, 'invalid_groups')
    seen = set()
    plans = {}
    for group in groups:
        require(isinstance(group, dict) and set(group) == {'runtime_id','snapshot_digest','plan_id','control_revision','slugs'}
                and matches(r'[0-9a-f]{32}', group['runtime_id']) and matches(SHA, group['snapshot_digest'])
                and matches(PLAN, group['plan_id']) and matches(COMMIT, group['control_revision'])
                and group['plan_id'] not in plans and isinstance(group['slugs'], list) and group['slugs'],
                'invalid_group')
        plans[group['plan_id']] = group['control_revision']
        for slug in group['slugs']:
            require(matches(SLUG, slug) and slug not in seen, 'invalid_record_assignment')
            seen.add(slug)
    require(plans.get(value['plan_id']) == value['control_revision'], 'invalid_primary_plan')
    return value


def opaque_runtime(value):
    return isinstance(value, str) and 0 < len(value.encode('utf-8')) <= 512


def worker_url(value):
    require(isinstance(value, str) and all(32 < ord(c) < 127 for c in value), 'invalid_worker_origin')
    try:
        parsed = urlsplit(value)
        require(parsed.scheme == 'https' and parsed.hostname and parsed.username is None
                and not parsed.query and not parsed.fragment and parsed.path in ('', '/')
                and (parsed.port is None or parsed.port > 0), 'invalid_worker_origin')
    except ValueError:
        raise ProtocolError('invalid_worker_origin') from None
    return parsed


def remaining(deadline):
    seconds = deadline - time.monotonic()
    if seconds <= 0:
        raise TimeoutError('worker_deadline')
    return seconds


class WorkerRejected(ProtocolError):
    """A complete Worker error receipt carrying an explicit client rejection."""


class DeadlineReader(io.RawIOBase):
    def __init__(self, sock, deadline):
        super().__init__()
        self.sock = sock
        self.deadline = deadline

    def readable(self):
        return True

    def readinto(self, buffer):
        self.sock.settimeout(remaining(self.deadline))
        return self.sock.recv_into(buffer)

    def makefile(self, mode):
        require(mode == 'rb', 'invalid_http_reader')
        return io.BufferedReader(self)


def response_record(sock, deadline, method, status, limit):
    # The owning connection outlives the HTTP response body, even if the
    # server advertises Connection: close. HTTP framing determines EOF.
    with HTTPResponse(DeadlineReader(sock, deadline), method=method) as response:
        response.begin()
        require(response.headers.get_content_type() == MIME
                and response.getheader('Content-Encoding', 'identity').lower() == 'identity'
                and (response.length is None or 0 <= response.length <= limit), 'invalid_worker_response')
        data = bytearray()
        while block := response.read1(min(65536, limit + 1 - len(data))):
            data.extend(block)
            require(len(data) <= limit, 'worker_response_too_large')
        require(response.length in (None, 0), 'truncated_worker_response')
        raw = bytes(data)
        value = record(raw, limit)
        if method == 'POST' and 400 <= response.status < 500 and value.get('type') == 'error':
            require(isinstance(value.get('error'), str), 'invalid_worker_error')
            raise WorkerRejected(f'worker_return_rejected_http_{response.status}')
        require(response.status == status, 'unexpected_worker_status')
        return raw, value


class Worker:
    def __init__(self, origin, token):
        self.address = worker_url(origin)
        require(matches(r'[A-Za-z0-9._~+/=-]{32,512}', token), 'invalid_worker_credential')
        self.token = token

    def connect(self, deadline):
        return HTTPSConnection(self.address.hostname, self.address.port,
                               timeout=remaining(deadline), context=ssl.create_default_context())

    def input(self, job, ordinal):
        return self._get(f'/pipeline/jobs/{job}/input/{ordinal}')

    def snapshot(self, job, runtime):
        validate_worker_job_id(job)
        require(matches(r'[0-9a-f]{32}', runtime), 'invalid_runtime_id')
        return self._get(f'/pipeline/jobs/{job}/snapshot/{runtime}')

    def _get(self, path):
        deadline = time.monotonic() + TIMEOUT
        try:
            with closing(self.connect(deadline)) as conn:
                conn.connect()
                sock = conn.sock
                sock.settimeout(remaining(deadline))
                conn.request('GET', path, headers={'Authorization': 'Bearer ' + self.token, 'User-Agent': USER_AGENT,
                    'Accept': MIME, 'Accept-Encoding': 'identity', 'Connection': 'close'})
                return response_record(sock, deadline, 'GET', 200, LINE)[0]
        except (OSError, HTTPException) as error:
            raise ProtocolError('worker_input_unavailable') from error

    def send(self, job, path, expected_state):
        size = path.stat().st_size
        require(0 < size <= PIPELINE, 'invalid_return_size')
        deadline = time.monotonic() + TIMEOUT
        with path.open('rb') as body, closing(self.connect(deadline)) as conn:
            conn.connect()
            sock = conn.sock
            conn.putrequest('POST', f'/pipeline/jobs/{job}/return')
            conn.putheader('User-Agent', USER_AGENT)
            conn.putheader('Authorization', 'Bearer ' + self.token)
            conn.putheader('Content-Type', MIME)
            conn.putheader('Accept', MIME)
            conn.putheader('Accept-Encoding', 'identity')
            conn.putheader('Content-Length', str(size))
            conn.putheader('Connection', 'close')
            sock.settimeout(remaining(deadline))
            conn.endheaders()
            sent = 0
            while block := body.read(65536):
                require(sent + len(block) <= size, 'return_size_changed')
                sock.settimeout(remaining(deadline))
                sock.sendall(block)
                sent += len(block)
            require(sent == size, 'return_size_changed')
            _, value = response_record(sock, deadline, 'POST', 202, 4096)
            require(value == dict(type='pipeline_return', job_id=job, state=expected_state),
                    'worker_return_receipt_mismatch')


def checked_manifest(value, claim):
    require(set(value) == {'type', 'job_id', 'origin_id', 'manifest', 'package_sha256'}
            and value['type'] == 'manifest' and all(value[k] == claim[k] for k in ('job_id', 'origin_id', 'package_sha256')),
            'input_identity_mismatch')
    manifest = value['manifest']
    require(isinstance(manifest, dict) and set(manifest) == {'source_commit_sha', 'plan', 'submission_key', 'files'}
            and all(manifest[k] == claim[k] for k in ('source_commit_sha',))
            and manifest['plan'] == claim['plan_id']
            and matches(PLAN, manifest['plan']) and matches(SHA, manifest['submission_key']),
            'invalid_manifest')
    return manifest


def collect(worker, claim, folder, resolve_plan, observed_plan):
    job = claim['job_id']
    head = worker.input(job, 0)
    manifest = checked_manifest(record(head), claim)
    files = manifest['files']
    require(isinstance(files, list) and files, 'empty_batch')
    slugs = []
    for item in files:
        require(isinstance(item, dict) and set(item) == {'slug', 'body'} and matches(SLUG, item['slug'])
                and item['body'] == item['slug'] + '.md', 'invalid_member')
        slugs.append(item['slug'])
    require(len(slugs) == len(set(slugs)), 'duplicate_slug')
    binding = {key: manifest[key] for key in ('source_commit_sha', 'plan')}
    routing = {slug:g['plan_id'] for g in claim['groups'] for slug in g['slugs']}
    require(set(routing) == set(slugs), 'invalid_record_assignment')
    if len(claim['groups']) > 1:
        binding['record_plans'] = [routing[slug] for slug in slugs]
    require(manifest['submission_key'] == digest(canonical(dict(binding, slugs=slugs))), 'submission_key_mismatch')
    observed_plan(manifest['plan'])
    plan_id = resolve_plan(manifest['plan'])
    total = len(head)
    for ordinal, item in enumerate(files, 1):
        raw = worker.input(job, ordinal)
        total += len(raw)
        require(total <= TRANSFER, 'input_transfer_too_large')
        value = record(raw)
        require(set(value) == {'type', 'slug', 'body', 'bytes', 'body_sha256'} and value['type'] == 'body'
                and value['slug'] == item['slug'] and isinstance(value['body'], str), 'input_member_mismatch')
        body = value['body'].encode()
        require(type(value['bytes']) is int and value['bytes'] == len(body)
                and value['body_sha256'] == digest(body), 'input_body_digest_mismatch')
        with (folder / item['body']).open('xb') as stream:
            stream.write(body)
            stream.flush()
            os.fsync(stream.fileno())
    tail = worker.input(job, len(files) + 1)
    end = record(tail)
    require(total + len(tail) <= TRANSFER and type(end.get('count')) is int
            and end == dict(type='transfer_end', job_id=job, count=len(files), package_sha256=claim['package_sha256']),
            'invalid_input_end')
    # Canonical JSON sorts body keys, not ordinals. Read one body at a time.
    check = sha256(b'{"bodies":{')
    for index, name in enumerate(sorted(item['body'] for item in files)):
        if index:
            check.update(b',')
        check.update(canonical(name) + b':')
        check.update(canonical((folder / name).read_bytes().decode()))
    check.update(b'},"manifest":' + canonical(manifest) + b'}')
    require(check.hexdigest() == claim['package_sha256'], 'input_package_digest_mismatch')
    return manifest, plan_id
