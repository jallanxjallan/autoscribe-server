"""Disabled-by-default HTTPS ingress adapter and finite ASC Worker execution."""
from __future__ import annotations

from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import hmac
import json
import logging
import os
from pathlib import Path
import shutil
import subprocess
import sys
import threading
import time

from biznet_common.redis import RedisError

from . import worker_intake as intake
from .ids import call_identity, validate_worker_job_id, worker_call_identity
from .settings import release_identity
from .worker_batch import Batch, RETENTION, write_failure, write_result
from .worker_wire import WorkerRejected, KEY, MIME, PLAN, ProtocolError, Worker, canonical, collect, digest, matches, notification, record, remaining, require, worker_url

PATH = '/autoscribe/worker/v1/input-available'
PORT = 8766
CONTROL = 2 * 1024 * 1024


@dataclass(frozen=True)
class Configuration:
    source: dict
    spool: Path
    origin: str

    @classmethod
    def load(cls):
        require(os.environ.get('AUTOSCRIBE_WORKER_BRIDGE_ENABLED') == '1', 'worker_bridge_disabled')
        path = Path(os.environ['AUTOSCRIBE_WORKER_BRIDGE_CONFIG'])
        require(path.is_absolute() and not path.is_symlink(), 'invalid_worker_configuration')
        source = json.loads(path.read_bytes())
        require(set(source) == {'worker_origin', 'worker_credential', 'ingress_credential', 'spool'}, 'invalid_worker_configuration')
        worker_url(source['worker_origin'])
        spool = Path(source['spool'])
        require(spool.is_absolute() and spool.resolve() == spool and spool.is_dir()
                and spool.stat().st_uid == os.geteuid() and spool.stat().st_mode & 0o077 == 0, 'invalid_worker_spool')
        return cls(source, spool, source['worker_origin'])

    def pin(self):
        return dict(configuration_sha256=digest(canonical(self.source)), release_id=release_identity())

    def credentials(self, name):
        require(matches(KEY, name) and name not in ('.', '..'), 'invalid_worker_credential_reference')
        root = Path(os.environ.get('CREDENTIALS_DIRECTORY', ''))
        require(root.is_absolute(), 'worker_credential_unavailable')
        with (root / name).open('rb') as file:
            raw = file.read(514)
        token = raw.decode('ascii').rstrip('\n')
        require(matches(r'[A-Za-z0-9._~+/=-]{32,512}', token), 'worker_credential_unavailable')
        return token

    def authorize(self, value, header):
        expected = self.credentials(self.source['ingress_credential'])
        require(hmac.compare_digest(header.encode(), ('Bearer ' + expected).encode()), 'ingress_not_authorized')

    def plan(self, notice, slug):
        identifier = notice['plan_id']
        require(slug == identifier and matches(PLAN, identifier), 'worker_plan_not_authorized')
        return identifier

    def worker(self):
        return Worker(self.origin, self.credentials(self.source['worker_credential']))


def unit(identifier):
    return f'autoscribe-worker-prod-job@{validate_worker_job_id(identifier)}.service'


def handoff(identifier):
    raise OSError("Production job launch requires the protected handoff socket")


def accepted(ledger, config, raw, authorization, launch=handoff):
    from .worker_snapshot import admit, preflight, ComponentMismatch
    try:
        config.authorize(None, authorization)
    except ProtocolError:
        return 403, 'ingress_not_authorized'
    try:
        value = record(raw, CONTROL)
        if value.get('type') == 'snapshot':
            return 202, admit(ledger, value)
        notice = notification(value)
        preflight(notice)
    except ComponentMismatch as problem:
        return 422, problem.args[0]
    except ProtocolError as problem:
        return 400, str(problem)
    except Exception:
        return 422, 'snapshot_validation_failed'
    identifier = notice['job_id']
    outcome = intake.claim(ledger, notice, config.pin())
    if outcome == 'conflict':
        return 409, 'intake_identity_conflict'
    if outcome == 'new' or intake.inspect_row(ledger, identifier)['state'] == 'worker-claimed':
        # A repeated systemd start targets the same unit. begin() fences execution.
        try:
            launch(identifier)
        except (subprocess.SubprocessError, OSError):
            intake.record_launch_fault(ledger, identifier)
            return 503, 'launch_unconfirmed'
    return 202, 'intake_claimed' if outcome == 'new' else 'intake_already_claimed'


class Listener(ThreadingHTTPServer):
    daemon_threads = True
    slots = threading.BoundedSemaphore(16)

    def process_request(self, request, address):
        if not self.slots.acquire(blocking=False):
            self.shutdown_request(request)
            return
        try:
            super().process_request(request, address)
        except BaseException:
            self.slots.release()
            raise

    def process_request_thread(self, request, address):
        try:
            super().process_request_thread(request, address)
        finally:
            self.slots.release()


def serve(ledger, config):
    intake.initialize(ledger)

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def setup(self):
            self.request.settimeout(2)
            super().setup()

        def do_POST(self):
            self.close_connection = True
            if self.path != PATH:
                self.reply(404, 'route_not_found')
                return
            kinds = self.headers.get_all('Content-Type', [])
            authorizations = self.headers.get_all('Authorization', [])
            lengths = self.headers.get_all('Content-Length', [])
            if kinds != [MIME] or self.headers.get('Content-Encoding', 'identity') != 'identity':
                self.reply(415, 'invalid_media_type')
                return
            if self.headers.get_all('Transfer-Encoding') or len(lengths) != 1 or not matches(r'[1-9][0-9]{0,6}', lengths[0]):
                self.reply(400, 'invalid_request_length')
                return
            if int(lengths[0]) > CONTROL:
                self.reply(413, 'notice_too_large')
                return
            if len(authorizations) != 1:
                self.reply(403, 'ingress_not_authorized')
                return
            try:
                deadline = time.monotonic() + 5
                raw = bytearray()
                while len(raw) < int(lengths[0]):
                    self.request.settimeout(remaining(deadline))
                    chunk = self.rfile.read1(int(lengths[0]) - len(raw))
                    require(bool(chunk), 'notice_truncated')
                    raw.extend(chunk)
                code, result = accepted(ledger, config, raw, authorizations[0])
            except (OSError, ValueError, KeyError, sqlite3.Error):
                code, result = 503, 'intake_unavailable'
            self.reply(code, result)

        def reply(self, code, result):
            data = canonical(dict(type='intake' if code == 202 else 'error', state=result)) + b'\n'
            try:
                self.send_response(code)
                self.send_header('Content-Type', MIME)
                self.send_header('Content-Length', str(len(data)))
                self.send_header('Connection', 'close')
                self.end_headers()
                self.wfile.write(data)
            except OSError:
                pass

    with Listener(('127.0.0.1', PORT), Handler) as listener:
        from .worker_snapshot import TTL, renew_queued

        def queued_leases():
            while True:
                try:
                    renew_queued(ledger)
                except Exception:
                    logging.warning('Queued snapshot renewal unavailable')
                time.sleep(min(240, TTL // 3))

        threading.Thread(target=queued_leases, daemon=True).start()
        listener.serve_forever()


def sync_directory(directory):
    fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def execute(ledger, control, client, config, identifier, worker=None):
    validate_worker_job_id(identifier)
    notice = intake.begin(ledger, identifier, config.pin())
    if notice is None:
        return 0
    worker = worker or config.worker()
    folder = config.spool / identifier
    plan = None
    batch = None
    path = None
    state, code = 'worker-failed', 'allocation_failed'

    def observed(slug):
        nonlocal plan
        plan = slug

    allocating = False
    try:
        folder.mkdir(mode=0o700)
        sync_directory(config.spool)
        manifest, plan_id = collect(worker, notice, folder, lambda slug: config.plan(notice, slug), observed)
        from .worker_snapshot import lease
        allocating = True
        batch = Batch.allocate(ledger, client, notice, manifest)
        code = 'execution_failed'
        batch.register(ledger, plan)
        with lease(ledger, notice, client, worker) as select:
            for group in notice['groups']:
                select(group)
            paths = batch.run(ledger, select, client, notice, manifest, folder)
        code = 'export_failed'
        path = write_result(folder, notice, manifest, batch, paths)
        state, code = 'worker-exported', None
    except Exception as problem:
        if batch is None and allocating:
            # A lost Redis allocation response is not proof of failure before
            # allocation. Keep it for inspection without sending a claim.
            code = 'allocation_unverified'
        with (folder / 'worker-diagnostic.json').open('xb') if folder.is_dir() and not folder.is_symlink() else open(os.devnull, 'wb') as diagnostic:
            diagnostic.write(canonical(dict(stage=code, error_type=type(problem).__name__,
                                            detail='worker operation failed')) + b'\n')
            diagnostic.flush()
            if folder.is_dir() and not folder.is_symlink():
                os.fsync(diagnostic.fileno())
        if plan is not None and code != 'allocation_unverified':
            path = write_failure(folder, notice, plan, code, batch)
    deadline = int(time.time()) + RETENTION
    if folder.is_dir():
        sync_directory(folder)
    intake.finish(ledger, identifier, state, deadline, code)
    if batch is not None:
        try:
            batch.retain(client, deadline)
        except (RedisError, OSError, ValueError):
            pass
        else:
            intake.retained(ledger, identifier)
    if path is None:
        return 1
    if not intake.claim_send(ledger, identifier):
        return 1
    try:
        worker.send(identifier, path, 'ready' if state == 'worker-exported' else 'failed')
    except WorkerRejected:
        intake.finish_send(ledger, identifier, 'rejected')
        return 1
    except Exception:
        intake.finish_send(ledger, identifier, 'uncertain')
        return 1
    intake.finish_send(ledger, identifier, 'confirmed')
    return int(state != 'worker-exported')


def trace(ledger, client, identifier):
    from .worker_batch import batch_key
    validate_worker_job_id(identifier)
    row = intake.inspect_row(ledger, identifier)
    if not row:
        return dict(job_id=identifier, state='unknown')
    identity = row.get('worker_call_id')
    state = 'unallocated'
    children = []
    try:
        # A durable runtime allocation may have preceded its ledger pointer.
        raw = client.command('GET', batch_key(identity or worker_call_identity(identifier)))
        if raw is not None:
            value = json.loads(raw)
            require(value['schema'] == 'asc.worker-batch.v1' and value['worker_job_id'] == identifier
                    and value['call_id'] == (identity or worker_call_identity(identifier)), 'worker_runtime_identity_mismatch')
            identity = value['call_id']
            children = value['children']
            state = 'available'
        elif identity or row['error'] == 'allocation_unverified':
            state = 'expired' if identity and row['worker_retained'] and row['worker_deadline'] <= time.time() else 'missing_or_unverified'
    except (RedisError, OSError, ValueError, KeyError, TypeError):
        state = 'unavailable'
    return dict(job_id=identifier, state=row['state'], plan=row['worker_plan'], failure_code=row['error'], runtime_redis_id=identity,
                runtime_evidence=state, children=children, local_return=row['worker_send'],
                retention_deadline=row['worker_deadline'], redis_retention_verified=bool(row['worker_retained']))


def close_interrupted(ledger, client, identifier, *, now=time.time):
    from .worker_batch import Batch, RETENTION, batch_key
    validate_worker_job_id(identifier)
    current = intake.inspect_row(ledger, identifier)
    require(current and current['state'] in ('worker-claimed', 'worker-running'), 'worker_not_open')
    # A deliberate operator action after inspecting the finite unit. The same
    # ledger CAS prevents a later unit start from reopening this claim.
    result = subprocess.run(['/usr/bin/systemctl', 'show', unit(identifier),
                             '-p', 'ActiveState', '-p', 'Job'], capture_output=True, text=True, check=True, timeout=3)
    properties = dict(line.split('=', 1) for line in result.stdout.splitlines() if '=' in line)
    require(properties.get('ActiveState') in ('inactive', 'failed') and properties.get('Job', '') in ('', '0'),
            'worker_unit_not_quiescent')
    identity = worker_call_identity(identifier)
    raw = client.command('GET', batch_key(identity))
    batch = None
    if raw is not None:
        value = json.loads(raw)
        require(value['schema'] == 'asc.worker-batch.v1' and value['worker_job_id'] == identifier
                and value['call_id'] == identity, 'worker_runtime_identity_mismatch')
        children = {}
        for child in value['children']:
            require(matches(r'[a-z]{3}_[0-9A-HJKMNP-TV-Z]{16}', child['slug'])
                    and child['slug'] not in children and child['call_id'] == call_identity(child['submission_id']),
                    'worker_child_identity_mismatch')
            children[child['slug']] = child['submission_id']
        batch = Batch(identity, identifier, children)
    else:
        require(not current['worker_call_id'], 'worker_runtime_missing')
    deadline = int(now()) + RETENTION
    intake.finish(ledger, identifier, 'worker-failed', deadline, 'operator_interrupted', interrupted=True)
    if batch is not None:
        batch.retain(client, deadline)
        intake.retained(ledger, identifier)


def prune(ledger, config, identifier):
    validate_worker_job_id(identifier)
    row = intake.inspect_row(ledger, identifier)
    require(row and row['worker_deadline'] and row['worker_deadline'] <= time.time()
            and row['state'] in ('worker-exported', 'worker-failed'), 'worker_evidence_protected')
    folder = config.spool / identifier
    require(not folder.is_symlink(), 'unsafe_worker_spool')
    if folder.exists():
        shutil.rmtree(folder)
        sync_directory(config.spool)
    # Keep the immutable intake tombstone so an expired ULID cannot replay.


def command(args, ledger, control, client):
    os.umask(0o077)
    if len(args) == 2 and args[0] == 'inspect':
        print(canonical(trace(ledger, client, args[1])).decode())
        return 0
    config = Configuration.load()
    if args == ['serve']:
        serve(ledger, config)
        return 0
    if len(args) == 2 and args[0] == 'execute':
        logging.disable(logging.CRITICAL)
        return execute(ledger, control, client, config, args[1])
    if len(args) == 2 and args[0] == 'close-interrupted':
        close_interrupted(ledger, client, args[1])
        return 0
    if len(args) == 2 and args[0] == 'prune':
        prune(ledger, config, args[1])
        return 0
    raise ProtocolError('invalid_worker_command')
