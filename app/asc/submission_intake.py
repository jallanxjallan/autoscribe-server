"""Durable accounting before validation; existing Dropbox and job execution only."""
from contextlib import closing
import fcntl
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time
from . import ssh_jobs as jobs
from .ledger import connect

SCHEMA = '''CREATE TABLE IF NOT EXISTS client_submissions (
 dispatch_id TEXT PRIMARY KEY, package_sha256 TEXT NOT NULL,
 location TEXT NOT NULL, metadata TEXT NOT NULL, submitted_at REAL NOT NULL,
 state TEXT NOT NULL, error TEXT, server_id TEXT)'''


def available(db):
    return db.execute("SELECT 1 FROM sqlite_master WHERE name='client_submissions'").fetchone() is not None


def initialize(ledger):
    jobs.initialize(ledger)
    with closing(connect(ledger)) as db, db:
        db.execute(SCHEMA)
        if 'server_id' not in {row[1] for row in db.execute('PRAGMA table_info(client_submissions)')}:
            db.execute('ALTER TABLE client_submissions ADD COLUMN server_id TEXT')


def deposit(ledger, dispatch, digest, location, metadata):
    jobs.check(dispatch, digest)
    expected = f'dropbox:ingest/dispatch/{dispatch}-{digest}/'
    if location != expected:
        raise ValueError('Invalid durable package location')
    required = {'source', 'source_path', 'source_identifier', 'slug', 'source_commit_sha',
                'plan', 'revision', 'vault_id', 'original_sha256'}
    if (not isinstance(metadata, dict) or not required <= metadata.keys()
            or len(json.dumps(metadata)) > 65536
            or not re.fullmatch(r'[a-f0-9]{40,64}', metadata.get('source_commit_sha', ''))
            or metadata.get('source_identifier') != metadata.get('slug')):
        raise ValueError('Checkpointed submission metadata required')
    # This is a durable intake receipt, not source validation or acceptance.
    # Original/resolved bytes remain in the immutable Dropbox collection.
    encoded = json.dumps(metadata, sort_keys=True, separators=(',', ':'))
    initialize(ledger)
    from biznet_common.deployment import identity
    with closing(connect(ledger)) as db, db:
        db.execute('PRAGMA synchronous=FULL')
        db.execute(SCHEMA)
        db.execute('INSERT OR IGNORE INTO client_submissions (dispatch_id,package_sha256,location,metadata,submitted_at,state,error,server_id) VALUES(?,?,?,?,?,?,NULL,?)',
            (dispatch, digest, location, encoded, time.time(), 'submitted', identity()))
        row = db.execute('SELECT * FROM client_submissions WHERE dispatch_id=?', (dispatch,)).fetchone()
        if any(row[k] != value for k, value in
               [('package_sha256', digest), ('location', location), ('metadata', encoded)]):
            raise ValueError('Submission identity already belongs to different immutable input')
    return {'schema': 'autoscribe.manual.v1', 'dispatch_id': dispatch,
            'package_sha256': digest, 'state': row['state'], 'server_id':row['server_id']}


def notify(ledger, dispatch):
    from .ids import validate_submission_id
    validate_submission_id(dispatch)
    with closing(connect(ledger)) as db:
        row = db.execute("SELECT * FROM client_submissions WHERE dispatch_id=? AND location NOT LIKE 'worker:%'", (dispatch,)).fetchone()
    if row is None:
        raise ValueError('Notification requires durable submission')
    if row['state'] in ('rejected', 'failed'):
        raise ValueError('Failed submission requires explicit reconciliation; not automatically retried')
    unit = 'asc-intake-' + dispatch
    loaded = subprocess.run(['/usr/bin/systemctl', '--user', 'show', unit, '-p', 'LoadState', '--value'],
                            check=True, capture_output=True, text=True, timeout=10)
    if loaded.stdout.strip() == 'not-found':
        from biznet_common.llm import SYSTEMD_CREDENTIAL_PROPERTY
        subprocess.run(['/usr/bin/systemd-run', '--user', '--collect', '--quiet', '--unit=' + unit,
            '--property=UMask=0077', SYSTEMD_CREDENTIAL_PROPERTY,
            '/usr/bin/env', *jobs.launch_environment(), sys.executable,
            str(Path(os.environ['AUTOSCRIBE_RELEASE_ROOT']) / 'bin/asc'), 'client', 'intake', dispatch],
            check=True, capture_output=True, timeout=30)
    return {'schema': 'autoscribe.manual.v1', 'dispatch_id': dispatch, 'state': 'submitted'}


def retry(ledger, dispatch):
    """Explicitly revalidate an immutable pre-acceptance rejection; never replay a job."""
    from .ids import validate_submission_id
    validate_submission_id(dispatch)
    path = jobs.ROOT / dispatch
    if not path.is_dir():
        raise ValueError('Retained submission directory is missing')
    fd = os.open(path / '.intake.lock', os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        with closing(connect(ledger)) as db, db:
            db.execute('BEGIN IMMEDIATE')
            row = db.execute("SELECT * FROM client_submissions WHERE dispatch_id=? AND location NOT LIKE 'worker:%'", (dispatch,)).fetchone()
            if row is None or row['state'] != 'rejected':
                raise ValueError('Explicit retry requires a rejected pre-acceptance submission')
            if db.execute('SELECT 1 FROM ssh_jobs WHERE dispatch_id=?', (dispatch,)).fetchone():
                raise ValueError('An accepted job cannot be replayed through intake retry')
            db.execute("UPDATE client_submissions SET state='submitted',error=NULL WHERE dispatch_id=? AND location NOT LIKE 'worker:%'", (dispatch,))
    finally:
        os.close(fd)
    # A notification failure leaves the same durable submission recoverable via notify.
    return notify(ledger, dispatch)


def intake(control, ledger, client, dispatch):
    from .ids import validate_submission_id
    validate_submission_id(dispatch)
    path = jobs.ROOT / dispatch
    path.mkdir(mode=0o700, exist_ok=True)
    fd = os.open(path / '.intake.lock', os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        with closing(connect(ledger)) as db:
            row = db.execute("SELECT * FROM client_submissions WHERE dispatch_id=? AND location NOT LIKE 'worker:%'", (dispatch,)).fetchone()
        if row is None:
            raise ValueError('Missing durable submission')
        if row['state'] in ('rejected', 'failed'):
            return {'schema': 'autoscribe.manual.v1', 'dispatch_id': dispatch, 'state': row['state']}
        try:
            # Existing validation, idempotent enqueue and execution path, now
            # entirely outside the client SSH invocation.
            result = jobs.submit(control, ledger, client, dispatch, row['package_sha256'], row['location'])
            state, error = result['state'], result.get('error')
        except Exception as exc:
            job = jobs.read_job(ledger, dispatch, row['package_sha256'])
            state = 'rejected' if job['state'] == 'absent' else 'failed'
            error = str(exc) or type(exc).__name__
        with closing(connect(ledger)) as db, db:
            db.execute("UPDATE client_submissions SET state=?,error=? WHERE dispatch_id=? AND location NOT LIKE 'worker:%'", (state, error, dispatch))
        if state in ('rejected','failed'):
            from biznet_common.outcomes import record
            record('autoscribe-intake',dispatch,dict(state='failed',failed_stage='intake',error=error),
                inputs=row['location'],artifacts=[str(path)],rerun='Inspect the rejection, correct its cause, then use dispatch --retry '+dispatch+' only for pre-acceptance rejection')
        return {'schema': 'autoscribe.manual.v1', 'dispatch_id': dispatch, 'state': state, 'error': error}
    finally:
        os.close(fd)


def rows(db):
    """Read-only merge of intake accounting and existing canonical job states."""
    result = {}
    if available(db):
        for row in db.execute("SELECT * FROM client_submissions WHERE location NOT LIKE 'worker:%' ORDER BY submitted_at,dispatch_id"):
            metadata = json.loads(row['metadata'])
            result[row['dispatch_id']] = dict(metadata, result_id=row['dispatch_id'],
                state=row['state'], error=row['error'], submitted_at=row['submitted_at'],server_id=dict(row).get('server_id'),
                package_sha256=row['package_sha256'], job_id=None)
    for job in db.execute('SELECT * FROM ssh_jobs ORDER BY accepted_at,dispatch_id'):
        from .manual_client import _metadata
        metadata = _metadata(job['dispatch_id']) or {}
        row = result.setdefault(job['dispatch_id'], dict(metadata, result_id=job['dispatch_id']))
        # A post-acceptance intake failure must remain visible until resolved.
        state = row.get('state') if row.get('state') == 'failed' and job['state'] in ('accepted', 'queued') else job['state']
        row.update(state=state,server_id=dict(job).get('server_id'), error=job['error'] or row.get('error'), job_id=job['call_id'],
                   package_sha256=job['package_sha256'], accepted_at=job['accepted_at'], started_at=job['started_at'])
        row.setdefault('source_identifier', metadata.get('slug'))
    return result
