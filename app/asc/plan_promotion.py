"""Validate and install one production snapshot under the existing sudo boundary."""
import argparse
from contextlib import closing, contextmanager
from hashlib import file_digest
import json
import os
from pathlib import Path
import re
import shutil
import sqlite3
import subprocess
import sys
import tempfile

from .control import materialize_plan
from .worker_bridge import sync_directory
from .worker import load_registry

ROOT = Path('/etc/autoscribe/production/cloudflare/plans')
BASELINE = Path('/var/lib/autoscribe/production/cloudflare/control.sqlite')


def checksum(path):
    with path.open('rb') as stream:
        return file_digest(stream, 'sha256').hexdigest()


@contextmanager
def standalone_snapshot(source, plan_id, directory=None):
    if any(source.with_name(source.name + suffix).exists() for suffix in ('-wal', '-journal')):
        raise ValueError('Candidate must be checkpointed')
    with tempfile.TemporaryDirectory(dir=directory) as workspace:
        staged = Path(workspace) / 'control.sqlite'
        shutil.copyfile(source, staged)
        with closing(sqlite3.connect(staged)) as db:
            # The worker cannot create SQLite WAL sidecars in the protected slot.
            if db.execute('PRAGMA journal_mode=DELETE').fetchone() != ('delete',):
                raise ValueError('Cannot make a standalone Control snapshot')
            db.execute('PRAGMA foreign_keys=ON')
            if db.execute('PRAGMA foreign_key_check').fetchone():
                raise ValueError('Candidate contains broken Control references')
            with db:
                db.execute('DELETE FROM plans WHERE id<>?', (plan_id,))
                db.execute('DELETE FROM steps WHERE id NOT IN (SELECT step_id FROM plan_steps)')
                db.execute('DELETE FROM instructions WHERE id NOT IN (SELECT instruction_id FROM step_instructions)')
            db.execute('VACUUM')
        yield staged


def inspect(path, plan_id, revision, release):
    if any(path.with_name(path.name + suffix).exists() for suffix in ('-wal', '-journal')):
        raise ValueError('Control snapshot requires a standalone checkpointed database')
    with closing(sqlite3.connect(path.as_uri() + '?mode=ro&immutable=1', uri=True)) as db:
        if db.execute("SELECT value FROM control_meta WHERE key='schema_version'").fetchone() != ('3',):
            raise ValueError('Unsupported Control schema')
        if db.execute('PRAGMA integrity_check').fetchall() != [('ok',)] or db.execute('PRAGMA foreign_key_check').fetchone():
            raise ValueError('Invalid Control database')
    plan = materialize_plan(path, plan_id)
    if plan.revision != revision or not plan.label.isprintable() or not plan.label.strip():
        raise ValueError('Invalid plan revision or label')
    manifest = json.loads((release / 'manifest.json').read_text())
    registry_file = release / 'extensions/registry.json'
    registry = load_registry(registry_file)
    components = {}
    for step in plan.ordered_steps:
        component = step.component
        executable = registry[component].resolve(strict=True)
        if not executable.is_relative_to(release) or not executable.is_file() or not os.access(executable, os.X_OK):
            raise ValueError(f'Component unavailable in the qualified release: {component}')
        components[component] = checksum(executable)
        if step.engine_kind == 'llm':
            from biznet_common.llm import _validate, resolve_model

            models = manifest['model_catalogue']
            if component not in (models.keys() | set(models.values())):
                raise ValueError(f'Model unavailable: {component}')
            resolve_model('autoscribe-worker', component)
            _validate('autoscribe-worker', step.args, 120)
            if step.engine != 'chatgpt':
                raise ValueError(f'Unsupported LLM engine: {step.engine}')
            import openai

            if not openai.__version__:
                raise ValueError('OpenAI SDK unavailable')
        elif step.engine_kind == 'rag':
            raise ValueError('RAG production candidate availability has no offline verifier')
        elif component in {'compose-text', 'append-response'}:
            configuration = dict(configuration=step.args, position=step.position,
                                 predecessors=[s.position for s in plan.steps if s.position < step.position])
            subprocess.run([sys.executable, '-B', str(executable), '--validate-config'],
                           input=json.dumps(configuration), text=True, capture_output=True, timeout=10, check=True)
        elif component not in {'smoke-test', 'prepend-seen'} or step.args:
            raise ValueError(f'No structural configuration validator for {component}')
    return dict(label=plan.label, snapshot=plan.snapshot_sha256, database=checksum(path),
                release=release.name, manifest=checksum(release / 'manifest.json'),
                registry=checksum(registry_file), components=components)


def inspect_slot(target, plan_id, revision, release):
    info = target.stat()
    if info.st_uid != 0 or info.st_mode & 0o222 or target.resolve() != target:
        raise ValueError('Production snapshot is not immutable')
    return inspect(target, plan_id, revision, release)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=['validate', 'prepare', 'ready', 'graph', 'catalogue'])
    parser.add_argument('plan_id')
    parser.add_argument('revision')
    parser.add_argument('--candidate', type=Path)
    parser.add_argument('--evidence')
    args = parser.parse_args()
    if os.geteuid() != 0:
        parser.error('Existing Biznet administrative sudo access is required')
    if not re.fullmatch(r'[a-z][a-z0-9]*(?:-[a-z0-9]+)*', args.plan_id) or not re.fullmatch(r'[a-f0-9]{40}', args.revision):
        parser.error('Expected a canonical Plan ID and full Control commit')
    release = Path(__file__).resolve().parents[3]
    target = ROOT / args.plan_id / args.revision / 'control.sqlite'
    source = args.candidate or (target if target.exists() else BASELINE)
    if not source.is_absolute():
        parser.error('Candidate path must be absolute')
    if args.action == 'catalogue':
        from .control import list_plans

        with closing(sqlite3.connect(source.as_uri() + '?mode=ro', uri=True)) as db:
            revision, = db.execute("SELECT value FROM control_meta WHERE key='source_commit'").fetchone()
        print(json.dumps(dict(revision=revision, plans=list_plans(source))))
        return
    if args.action == 'graph':
        graph = materialize_plan(source, args.plan_id)
        if graph.revision != args.revision:
            raise ValueError('Unexpected revision')
        print(graph.model_dump_json())
        return
    if args.action == 'prepare' and target.exists():
        evidence = inspect_slot(target, args.plan_id, args.revision, release)
        if json.loads(args.evidence) != evidence:
            raise ValueError('Existing production snapshot differs from approved validation')
    elif args.action == 'prepare':
        # Snapshot the exact bytes before validating them and publish atomically.
        import grp

        group = grp.getgrnam('autoscribe-pipeline').gr_gid
        target.parent.mkdir(parents=True, exist_ok=True, mode=0o755)
        with standalone_snapshot(source, args.plan_id, target.parent) as staged:
            evidence = inspect(staged, args.plan_id, args.revision, release)
            if json.loads(args.evidence) != evidence:
                raise ValueError('Candidate or runtime differs from approved validation')
            os.chown(staged, 0, group)
            staged.chmod(0o440)
            with staged.open('rb') as file:
                os.fsync(file.fileno())
            try:
                os.link(staged, target)
            except FileExistsError:
                if inspect_slot(target, args.plan_id, args.revision, release) != evidence:
                    raise ValueError('Existing production snapshot differs')
            sync_directory(target.parent)
            sync_directory(target.parent.parent)
            sync_directory(ROOT)
            sync_directory(ROOT.parent)
    elif args.action == 'ready':
        evidence = inspect_slot(target, args.plan_id, args.revision, release)
        for unit in ('autoscribe-worker-prod-ingress.service', 'autoscribe-worker-prod-redis.service',
                     'autoscribe-prod-tunnel.service'):
            subprocess.run(['/usr/bin/systemctl', 'is-active', '--quiet', unit], check=True)
        unit = subprocess.check_output(['/usr/bin/systemctl', 'show', '-p', 'ExecStart', '--value',
                                        'autoscribe-worker-prod-job@plan-readiness.service'], text=True)
        if str(release / 'production/app/bin/asc') not in unit:
            raise ValueError('Finite worker is running a different release')
        subprocess.run(['/usr/bin/sudo', '-n', '-u', 'autoscribe-pipeline', '--',
                        '/usr/bin/test', '-r', str(target)], check=True)
    elif target.exists():
        evidence = inspect_slot(target, args.plan_id, args.revision, release)
        if source != target:
            with standalone_snapshot(source, args.plan_id) as staged:
                if inspect(staged, args.plan_id, args.revision, release)['snapshot'] != evidence['snapshot']:
                    raise ValueError('Candidate graph differs from the existing immutable snapshot')
    else:
        with standalone_snapshot(source, args.plan_id) as staged:
            evidence = inspect(staged, args.plan_id, args.revision, release)
    print(json.dumps(evidence, sort_keys=True))


if __name__ == '__main__':
    main()
