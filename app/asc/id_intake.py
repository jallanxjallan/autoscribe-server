"""Selected-host ID receipt and worker for shared Dropbox dispatch packages."""

from contextlib import closing
from datetime import UTC, datetime
import fcntl
from hashlib import sha256
import json
import os
import pwd
import re
import time
import tomllib

from .ids import validate_submission_id
from .ledger import connect


SCHEMA = 'autoscribe.id-handoff.v1'
PACKAGE = 'autoscribe.shared-dispatch.v1'
PAYLOAD_LIMIT = 4_194_304
RETENTION_SECONDS = 30 * 86400
TABLE = '''CREATE TABLE IF NOT EXISTS id_handoffs (
    dispatch_id TEXT PRIMARY KEY, principal TEXT NOT NULL, server_id TEXT NOT NULL,
    received_at INTEGER NOT NULL, state TEXT NOT NULL, failure TEXT,
    published_at INTEGER
)'''
FAILURES = {
    'package-read': 'The trusted worker could not read the posted package',
    'package-validation': 'The posted package is missing or failed integrity validation',
    'intake': 'The processing runtime could not accept the validated package',
    'execution': 'Execution failed or requires reconciliation on the selected server',
    'result-upload': 'The worker could not publish the retained processing result',
}


def _binding():
    from biznet_common.deployment import identity, services_policy
    try:
        pipeline_uid = pwd.getpwnam('autoscribe-pipeline').pw_uid
    except KeyError:
        raise ValueError('Dedicated pipeline identity required for ID handoff') from None
    if os.geteuid() != pipeline_uid:
        raise ValueError('Dedicated pipeline identity required for ID handoff')
    policy = tomllib.loads(services_policy().read_text()).get('id_handoff', {})
    principal = policy.get('principal')
    if policy.get('enabled') is not True or not isinstance(principal, str):
        raise ValueError('ID-only dispatch is disabled on this host')
    if not re.fullmatch(r'[a-z][a-z0-9-]{0,63}', principal):
        raise ValueError('Invalid configured dispatch principal')
    return principal, identity()


def receive(ledger, dispatch):
    """Commit a local receipt. Dropbox, Redis and worker availability are irrelevant here."""
    validate_submission_id(dispatch)
    principal, server_id = _binding()
    with closing(connect(ledger)) as db, db:
        db.execute('PRAGMA synchronous=FULL')
        db.execute(TABLE)
        db.execute(
            '''INSERT INTO id_handoffs (dispatch_id, principal, server_id, received_at, state)
               VALUES (?, ?, ?, ?, 'submitted') ON CONFLICT(dispatch_id) DO NOTHING''',
            (dispatch, principal, server_id, int(time.time())),
        )
        receipt = db.execute(
            'SELECT principal, server_id FROM id_handoffs WHERE dispatch_id=?', (dispatch,),
        ).fetchone()
        if (receipt['principal'], receipt['server_id']) != (principal, server_id):
            raise ValueError('Job ID is bound to a different local intake identity')
    return dict(schema=SCHEMA, dispatch_id=dispatch, server_id=server_id, state='acknowledged')


def _unpack(raw):
    from .dropbox_package import verify_collection
    from biznet_common.durable_files import encode
    if not isinstance(raw, bytes) or len(raw) > 2 * PAYLOAD_LIMIT + 262144:
        raise ValueError('Invalid dispatch package size')
    document = json.loads(raw)
    if (not isinstance(document, dict) or document.keys() != {'schema', 'manifest', 'files'}
            or document['schema'] != PACKAGE or not isinstance(document['files'], dict)
            or encode(document) != raw):
        raise ValueError('Invalid dispatch package envelope')
    manifest = encode(document['manifest'])
    if len(manifest) > 65536 or not isinstance(document['manifest'], dict):
        raise ValueError('Invalid dispatch package manifest')
    files = document['files']
    if files.keys() != document['manifest'].keys():
        raise ValueError('Dispatch package members differ from the manifest')

    def read(name, size):
        encoded = files[name]
        if not isinstance(encoded, str) or len(encoded) != size * 2:
            raise ValueError('Dispatch package member length mismatch')
        return bytes.fromhex(encoded)

    return sha256(manifest).hexdigest(), verify_collection(manifest, PAYLOAD_LIMIT, read)


def _failure(job, stage):
    return dict(job_id=job['dispatch_id'], pipeline='autoscribe', server_id=job['server_id'],
                failed_stage=stage, timestamp=datetime.now(UTC).isoformat(),
                error_code='id-handoff-' + stage, diagnostic=FAILURES[stage],
                retry_state='operator-reconciliation-required')


def _process(job, control, ledger, redis):
    from biznet_common.job_courier import JobPackages
    from .ssh_jobs import ROOT, execute, submit
    dispatch = job['dispatch_id']
    stage = 'package-read'
    try:
        packages = JobPackages(job['principal'])
        raw = packages.posted(dispatch)
        stage = 'package-validation'
        digest, files = _unpack(raw)
        stage = 'intake'
        result = submit(control, ledger, redis, dispatch, digest, None, files=files)
        stage = 'execution'
        if result['state'] == 'accepted':
            result = execute(ledger, redis, dispatch, digest)
        if result['state'] not in ('completed', 'failed', 'applied', 'cleaned'):
            return 'failed', _failure(job, stage)
        if result.get('response_sha256') and result['state'] in ('completed', 'failed'):
            stage = 'result-upload'
            with (ROOT / dispatch / 'response.ndjson').open('rb') as stream:
                output = stream.read(4_194_305)
            if len(output) > 4_194_304 or sha256(output).hexdigest() != result['response_sha256']:
                raise ValueError('Retained response differs from receipt')
            packages.publish_result(dispatch, output)
        if result['state'] == 'failed':
            return result['state'], _failure(job, 'execution')
        return result['state'], None
    except Exception:
        # Exception bodies from Dropbox or authored input can contain payloads.
        return 'failed', _failure(job, stage)


def drain(control, ledger, redis):
    """Handle only recorded IDs. The existing runtime owns per-job execution and recovery."""
    from .ssh_jobs import initialize
    principal, server_id = _binding()
    lock = os.open(ledger.with_suffix('.id-handoff.lock'), os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
    try:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return {'handled': 0}
        initialize(ledger)
        with closing(connect(ledger)) as db, db:
            db.execute(TABLE)
            jobs = db.execute(
                '''SELECT * FROM id_handoffs WHERE state='submitted' AND principal=? AND server_id=?
                   ORDER BY received_at, dispatch_id LIMIT 16''', (principal, server_id),
            ).fetchall()
        for job in jobs:
            state, failure = _process(job, control, ledger, redis)
            with closing(connect(ledger)) as db, db:
                db.execute('PRAGMA synchronous=FULL')
                db.execute('UPDATE id_handoffs SET state=?, failure=? WHERE dispatch_id=?',
                           (state, json.dumps(failure) if failure else None, job['dispatch_id']))
        _publish_failures(ledger, redis, server_id)
        return {'handled': len(jobs)}
    finally:
        os.close(lock)


def _publish_failures(ledger, redis, server_id):
    from biznet_common.redis import RedisError
    with closing(connect(ledger)) as db:
        rows = db.execute(
            '''SELECT dispatch_id, failure FROM id_handoffs WHERE failure IS NOT NULL
               AND published_at IS NULL AND server_id=? ORDER BY received_at LIMIT 128''',
            (server_id,),
        ).fetchall()
        for row in rows:
            try:
                redis.set_with_ttl('asc:intake-failure:' + row['dispatch_id'], row['failure'], RETENTION_SECONDS)
            except (OSError, RedisError):
                return
            with db:
                db.execute('UPDATE id_handoffs SET published_at=? WHERE dispatch_id=?',
                           (int(time.time()), row['dispatch_id']))


def status(ledger, dispatch):
    validate_submission_id(dispatch)
    with closing(connect(ledger)) as db:
        exists = db.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='id_handoffs'",
        ).fetchone()
        receipt = db.execute('SELECT * FROM id_handoffs WHERE dispatch_id=?', (dispatch,)).fetchone() if exists else None
    if receipt is None:
        return dict(schema=SCHEMA, dispatch_id=dispatch, state='absent')
    return dict(schema=SCHEMA, dispatch_id=dispatch, server_id=receipt['server_id'],
                state=receipt['state'], received_at=receipt['received_at'],
                failure=json.loads(receipt['failure']) if receipt['failure'] else None)
