"""Ephemeral Redis expiry and durable, payload-free forensic inventory."""
from contextlib import closing
import os

from .ledger import connect
from .worker_wire import require

TTL = 3600
FORENSIC_TTL = 86400

# KEYS 1 and 2 are the job and runtime overrides. Each write uses Redis's clock.
DEADLINE = """
local now = tonumber(redis.call('TIME')[1])
local function expiry()
    return math.max(now + 3600, tonumber(redis.call('GET',KEYS[1]) or 0),
                    tonumber(redis.call('GET',KEYS[2]) or 0))
end
"""

def scope(job, runtime=None):
    return (f'asc:retain:job:{job}',
            f'asc:retain:runtime:{runtime}' if runtime else f'asc:retain:job:{job}')


def inventory(ledger, job, runtime, *keys):
    with closing(connect(ledger)) as db, db:
        db.execute("""CREATE TABLE IF NOT EXISTS worker_key_inventory(
          key TEXT PRIMARY KEY, job TEXT NOT NULL, runtime TEXT)""")
        db.executemany('INSERT OR IGNORE INTO worker_key_inventory VALUES(?,?,?)',
                       [(key, job, runtime) for key in keys])


def write(client, job, runtime, keys, script, *args):
    scoped = (*scope(job, runtime), *keys)
    return client.command('EVAL', DEADLINE + script, len(scoped), *scoped, *args)


def retain(ledger, client, *, job=None, runtime=None, ttl=FORENSIC_TTL):
    require(os.geteuid() == 0, 'operator_privilege_required')
    require(0 < ttl <= 2147483647, 'invalid_retention_ttl')
    with closing(connect(ledger)) as db, db:
        db.execute('BEGIN IMMEDIATE')
        column, value = ('job', job) if job else ('runtime', runtime)
        if not db.execute("SELECT 1 FROM sqlite_master WHERE name='worker_key_inventory'").fetchone():
            require(False, 'unknown_retention_scope')
        rows = db.execute(f'SELECT key, job FROM worker_key_inventory WHERE {column}=? ORDER BY key',
                          (value,)).fetchall()
        if not rows and job and db.execute("SELECT 1 FROM sqlite_master WHERE name='client_submissions'").fetchone():
            require(db.execute('SELECT 1 FROM client_submissions WHERE dispatch_id=? AND location=?',
                               (job, 'worker:' + job)).fetchone(), 'unknown_retention_scope')
        else:
            require(bool(rows), 'unknown_retention_scope')
        job = job or rows[0]['job']
        if runtime:
            rows = [*rows, *db.execute(
                "SELECT key, job FROM worker_key_inventory WHERE job=? AND key LIKE 'asc:worker-batch:%'",
                (job,))]
        marker = scope(job, runtime)[1]
        desired = client.command('EVAL', """
            local expiry = tonumber(redis.call('TIME')[1]) + tonumber(ARGV[1])
            expiry = math.max(expiry, tonumber(redis.call('GET',KEYS[1]) or 0))
            redis.call('SET',KEYS[1],expiry,'EXAT',expiry)
            return expiry
        """, 1, marker, ttl)
    affected = {}
    missing = []
    for row in rows:
        key = row['key']
        expiry = client.command('EVAL', """
            local expiry = redis.call('EXPIRETIME',KEYS[1])
            if expiry < 0 then return expiry end
            if expiry < tonumber(ARGV[1]) then
                redis.call('EXPIREAT',KEYS[1],ARGV[1])
                return tonumber(ARGV[1])
            end
            return expiry
        """, 1, key, desired)
        if expiry == -2:
            missing.append(key)
        else:
            affected[key] = expiry
    return dict(job=job, runtime=runtime, override_expires_at=desired,
                expires_at=affected, missing=missing)
