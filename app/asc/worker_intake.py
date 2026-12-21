"""Worker claim and forensic facts in ASC's existing intake ledger."""
from contextlib import closing
import json
import sqlite3
import time

from .ledger import connect
from .submission_intake import initialize as initialize_intake
from .worker_wire import canonical, require

COLUMNS = {
    'worker_call_id': 'TEXT',
    'worker_deadline': 'INTEGER',
    'worker_send': "TEXT",
    'worker_retained': 'INTEGER',
    'worker_plan': 'TEXT',
}


def initialize(ledger):
    initialize_intake(ledger)
    with closing(connect(ledger)) as db, db:
        db.execute('BEGIN IMMEDIATE')
        present = {row[1] for row in db.execute('PRAGMA table_info(client_submissions)')}
        for key, sql_type in COLUMNS.items():
            if key not in present:
                db.execute(f'ALTER TABLE client_submissions ADD COLUMN {key} {sql_type}')


def claim(ledger, notice, binding):
    identifier = notice['job_id']
    metadata = canonical(dict(notice=notice, binding=binding)).decode()
    with closing(connect(ledger)) as db, db:
        db.execute('PRAGMA busy_timeout=650')
        db.execute('PRAGMA synchronous=FULL')
        db.execute('BEGIN IMMEDIATE')
        row = db.execute('SELECT metadata,location,worker_send FROM client_submissions WHERE dispatch_id=?', (identifier,)).fetchone()
        if row:
            incoming = json.loads(row['metadata']) if row['location'] == 'worker:' + identifier else {}
            # Configuration/credentials can rotate, but the first claim and
            # its execution binding cannot be updated by a duplicate POST.
            return 'duplicate' if incoming.get('notice') == notice else 'conflict'
        if db.execute('SELECT 1 FROM ssh_jobs WHERE dispatch_id=?', (identifier,)).fetchone():
            return 'conflict'
        db.execute('''INSERT INTO client_submissions
            (dispatch_id,package_sha256,location,metadata,submitted_at,state,worker_send)
            VALUES (?,?,?,?,?,'worker-claimed','none')''',
                   (identifier, notice['package_sha256'], 'worker:' + identifier, metadata, time.time()))
        return 'new'


def inspect_row(ledger, identifier):
    with closing(sqlite3.connect(ledger.as_uri() + '?mode=ro', uri=True)) as db:
        db.row_factory = sqlite3.Row
        if db.execute("SELECT 1 FROM sqlite_master WHERE name='client_submissions'").fetchone() is None:
            return None
        row = db.execute('SELECT * FROM client_submissions WHERE dispatch_id=? AND location=?',
                         (identifier, 'worker:' + identifier)).fetchone()
        return dict(row) if row else None


def begin(ledger, identifier, binding):
    with closing(connect(ledger)) as db, db:
        row = db.execute('SELECT metadata FROM client_submissions WHERE dispatch_id=? AND location=?',
                         (identifier, 'worker:' + identifier)).fetchone()
        if not row:
            return None
        metadata = json.loads(row['metadata'])
        require(metadata['binding'] == binding, 'worker_execution_binding_changed')
        now = db.execute("""UPDATE client_submissions SET state='worker-running'
            WHERE dispatch_id=? AND location=? AND state='worker-claimed' AND worker_send='none'""",
                         (identifier, 'worker:' + identifier)).rowcount
        return metadata['notice'] if now == 1 else None


def record_launch_fault(ledger, identifier):
    # The local service manager may already have accepted the start.
    # Preserve the claim and do not retry or preclude that first execution.
    with closing(connect(ledger)) as db, db:
        db.execute("""UPDATE client_submissions SET error='launch_unconfirmed'
            WHERE dispatch_id=? AND location=? AND state='worker-claimed'""",
                   (identifier, 'worker:' + identifier))


def record_batch(ledger, identifier, call_id, plan):
    with closing(connect(ledger)) as db, db:
        changed = db.execute('''UPDATE client_submissions SET worker_call_id=?,worker_plan=?
            WHERE dispatch_id=? AND location=? AND state='worker-running' AND worker_call_id IS NULL''',
                             (call_id, plan, identifier, 'worker:' + identifier)).rowcount
        require(changed == 1, 'worker_allocation_conflict')


def finish(ledger, identifier, result, deadline, error, *, interrupted=False):
    with closing(connect(ledger)) as db, db:
        changed = db.execute('''UPDATE client_submissions SET state=?,worker_deadline=?,error=?
            WHERE dispatch_id=? AND location=? AND (state='worker-running' OR (? AND state='worker-claimed'))
            AND worker_deadline IS NULL''', (result, deadline, error, identifier, 'worker:' + identifier,
                                              interrupted)).rowcount
        require(changed == 1, 'worker_finish_conflict')


def retained(ledger, identifier):
    with closing(connect(ledger)) as db, db:
        db.execute("UPDATE client_submissions SET worker_retained=1 WHERE dispatch_id=? AND location=?",
                   (identifier, 'worker:' + identifier))


def claim_send(ledger, identifier):
    with closing(connect(ledger)) as db, db:
        db.execute('PRAGMA synchronous=FULL')
        return db.execute("""UPDATE client_submissions SET worker_send='attempting'
            WHERE dispatch_id=? AND location=? AND worker_send='none' AND state IN ('worker-exported','worker-failed')""",
                          (identifier, 'worker:' + identifier)).rowcount == 1


def finish_send(ledger, identifier, success):
    with closing(connect(ledger)) as db, db:
        db.execute("""UPDATE client_submissions SET worker_send=?
            WHERE dispatch_id=? AND location=? AND worker_send='attempting'""",
                   ('sent' if success else 'uncertain', identifier, 'worker:' + identifier))
