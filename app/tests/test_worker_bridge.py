"""Test the pinned Worker, native ASC calls, and corrected client readers offline."""
from base64 import b64decode, b64encode
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import json
import os
from pathlib import Path
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch
from uuid import uuid4

from asc import submission_intake, worker_bridge as bridge, worker_intake as intake
from asc.models.call import Call, RuntimeStore
from asc.worker_batch import batch_key
from asc.worker_wire import ProtocolError, canonical, digest, opaque_runtime, record
from biznet_common.redis import RedisClient
from test_runtime import make_control

HERE = Path(__file__).resolve().parent
PIN = Path(os.environ.get('AUTOSCRIBE_CLIENT_FIXTURE', '/home/jeremy/Codex/autoscribe-client'))
sys.path.insert(0, str(PIN))


class Edge:
    def __init__(self):
        source = Path(os.environ.get(
            'AUTOSCRIBE_WORKER_FIXTURE', '/home/jeremy/Codex/autoscribe-services/cloudflare-worker'))
        self.process = subprocess.Popen(['/usr/bin/node', str(HERE/'worker_edge_fixture.mjs'), str(source)],
                                        stdin=subprocess.PIPE, stdout=subprocess.PIPE)
        self.notice = None
        self.reads = 0
        self.sends = 0
        self.cut_input = None
        self.cut_return = False
        self.drop_receipt = False

    def stop(self):
        if self.process.stdin:
            self.process.stdin.close()
        try:
            self.process.wait(timeout=3)
        except subprocess.TimeoutExpired:
            self.process.kill()
            self.process.wait(timeout=3)
        self.process.stdout.close()

    def request(self, role, method, path, body=b''):
        line = canonical(dict(role=role, method=method, path=path, body=b64encode(body).decode()))+b'\n'
        self.process.stdin.write(line)
        self.process.stdin.flush()
        result = json.loads(self.process.stdout.readline())
        self.notice = result['notice'] or self.notice
        return result['status'], b64decode(result['bytes'])

    def input(self, job, ordinal):
        self.reads += 1
        code, data = self.request('pipeline','GET',f'/pipeline/jobs/{job}/input/{ordinal}')
        if code != 200:
            raise ProtocolError('worker_input_unavailable')
        return data[:-1] if ordinal == self.cut_input else data

    def send(self, job, path, expected_state):
        self.sends += 1
        self.return_bytes = path.read_bytes()
        if self.cut_return:
            # Deliver a complete authenticated first frame and a truncated
            # rest. The Worker sees EOF, but not a valid terminal record.
            data = self.return_bytes.splitlines(keepends=True)[0]
            self.request('pipeline','POST',f'/pipeline/jobs/{job}/return',data)
            raise OSError('isolated local send interruption')
        code, received = self.request('pipeline','POST',f'/pipeline/jobs/{job}/return',self.return_bytes)
        if code != 202:
            raise AssertionError(f'Worker rejected fixture return: {code}')
        assert record(received) == dict(type='pipeline_return', job_id=job, state=expected_state)
        if self.drop_receipt:
            raise OSError('synthetic lost receipt after Worker acceptance')


def prepare_fixture(envelope, **_):
    from asc.ids import call_identity
    body = envelope['raw_markdown']
    child = envelope['submission_id']
    return dict(schema='autoscribe.prepared.v2',record_id='inp_'+digest(child.encode())[:32],
                submission_id=child,call_id=call_identity(child),status='ready',plan=envelope['routing']['plan_id'],
                source=envelope['source'],baggage=envelope['baggage'],source_format='markdown',
                original_text=body,content=body,content_sha256=digest(body.encode()))


class BridgeCase(unittest.TestCase):
    def setUp(self):
        temp=tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root=Path(temp.name)
        self.ledger=self.root/'ledger.sqlite'
        self.control=self.root/'control.sqlite'
        make_control(self.control)
        intake.initialize(self.ledger)
        self.registry=self.root/'registry.json'
        self.registry.write_text(json.dumps({k:'/unused/fixture' for k in ('pair','echo','luna')}))
        environment=patch.dict(os.environ, AUTOSCRIBE_RELEASE_ROOT=str(self.root/'fixture-release'),
                               AUTOSCRIBE_EXTENSION_REGISTRY=str(self.registry))
        environment.start()
        self.addCleanup(environment.stop)
        with socket.socket() as sock:
            sock.bind(('127.0.0.1',0))
            port=sock.getsockname()[1]
        redis=subprocess.Popen(['/usr/bin/redis-server','--bind','127.0.0.1','--port',str(port),
                                '--save','','--appendonly','no','--dir',str(self.root)],
                               stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
        def stop():
            redis.terminate()
            redis.wait(timeout=3)
        self.addCleanup(stop)
        self.redis=RedisClient(port=port)
        for _ in range(100):
            try:
                self.redis.ping()
                break
            except OSError:
                time.sleep(.01)
        else:
            self.fail('Disposable Redis did not start')
        self.edge=Edge()
        self.addCleanup(self.edge.stop)
        self.config=bridge.Configuration({'fixture':True},self.root,'https://worker.invalid')
        from asc import worker
        self.execution_count=0
        self.next_slug=0
        def deterministic(_executable, invocation, _timeout):
            self.execution_count+=1
            return invocation.result(text=invocation.input.text+'OK\r\n')
        prepared=patch('asc.worker_batch.prepare',side_effect=prepare_fixture)
        component=patch.object(worker,'run_extension',side_effect=deterministic)
        permission=patch.object(bridge.Configuration,'credentials',return_value='ingress_offline_credential_0123456789012345')
        project=patch.object(bridge.Configuration,'project',return_value={'ingress_credential':'ingress','plans':{'edit':'pln_TEST'}})
        for fixture in (prepared,component,permission,project):
            fixture.start()
            self.addCleanup(fixture.stop)

    def dispatch(self, count, plan='edit'):
        # Use the real client encoder and handshake framing without opening its TLS transport.
        from autoscribe_client.dispatch_worker import Worker
        from autoscribe_client.worker_jobs import package
        numbers = range(self.next_slug, self.next_slug + count)
        self.next_slug += count
        files = [dict(slug=f'psg_{n:016d}', body=f'psg_{n:016d}.md') for n in reversed(numbers)]
        bodies={entry['body']:'Café 東京 🧭\r\n' for entry in files}
        pkg=package('book','c'*40,plan,files,bodies)
        handshake={key:pkg['manifest'][key] for key in ('project_id','source_commit_sha','plan','submission_key')}
        handshake.update(type='handshake',origin_id='desk',slugs=[entry['slug'] for entry in files],
                         package_sha256=pkg['package_sha256'])
        code,data=self.edge.request('dispatch','POST','/jobs/handshake',canonical(handshake)+b'\n')
        self.assertEqual(code,200)
        job=record(data)['job_id']
        encoder=Worker.__new__(Worker)
        frames=encoder.manuscript_frames(pkg,'desk',job,encoder.prepare_upload(pkg,'desk'))
        self.assertEqual(self.edge.request('dispatch','POST','/jobs',b''.join(frames))[0],202)
        return job,pkg,bodies

    def accepted(self, launch=lambda _: None):
        receipt=self.edge.notice
        return bridge.accepted(self.ledger,self.config,b64decode(receipt['body']),receipt['authorization'],launch)

    def execute(self, job):
        return bridge.execute(self.ledger,self.control,self.redis,self.config,job,self.edge)

    def test_round_trip_one_and_twenty_two(self):
        from autoscribe_client.retrieve_writeback import validate_manifest
        from autoscribe_client.worker_wire import records
        from autoscribe_client.dispatch_worker import Worker
        edge=self.edge
        class IsolatedWire:
            @contextmanager
            def receive(self, route, request, *, limit=4*1024*1024):
                code,payload=edge.request('retrieve','POST',route,canonical(request)+b'\n')
                self_code=code
                if self_code != 200:
                    raise AssertionError(f'Unexpected Worker fixture status {self_code}')
                yield records((payload[index:index+7] for index in range(0,len(payload),7)),limit)

        for count in (1,22):
            with self.subTest(files=count):
                before=self.execution_count
                was_sent=edge.sends
                job,pkg,bodies=self.dispatch(count)
                launched=[]
                with ThreadPoolExecutor(max_workers=4) as pool:
                    replies=list(pool.map(lambda _: self.accepted(launched.append),range(4)))
                self.assertEqual(launched,[job])
                self.assertTrue(all(status==202 for status,_ in replies))
                self.assertEqual(self.execute(job),0)
                native=bridge.trace(self.ledger,self.redis,job)
                self.assertEqual(len(native['children']),count)
                self.assertEqual(native['local_return'],'confirmed')
                self.assertEqual(self.execution_count-before,count*3)
                for child in native['children']:
                    call=Call.load(child['call_id'],self.redis)
                    self.assertEqual(call.source.original_text,'Café 東京 🧭\r\n')
                    self.assertEqual(call.baggage['worker']['parent_call_id'],native['runtime_redis_id'])
                    self.assertGreater(self.redis.command('TTL',RuntimeStore.key(call.identity)),29*86400)
                self.assertGreater(self.redis.command('TTL',batch_key(native['runtime_redis_id'])),29*86400)
                worker=Worker.__new__(Worker)
                worker.wire=IsolatedWire()
                discovery=next(value for value in worker.acceptances('book','desk',[job]) if value['job_id']==job)
                reference=dict(job_id=job,project_id='book',origin_id='desk')
                row,=worker.collect([reference])
                response=row['response_manifest']
                check_job=dict(job_id=job,manifest=pkg['manifest'],package_sha256=pkg['package_sha256'],
                               response=discovery['response'],slugs=[entry['slug'] for entry in pkg['manifest']['files']])
                validate_manifest(check_job,response)
                with self.assertRaisesRegex(ValueError,'in-flight tag'):
                    validate_manifest(dict(check_job,job_id=str(uuid4())),response)
                keys=dict(reference,**discovery['response'])
                self.assertEqual(worker.fetch_response(keys,response),
                                 {slug[:-3]:body+'OK\r\n'*3 for slug,body in bodies.items()})
                code,_=edge.request('retrieve','POST','/responses/acknowledge',canonical(dict(keys,type='delivery_notice'))+b'\n')
                self.assertEqual(code,200)
                self.assertEqual(self.execute(job),0)
                self.assertEqual(edge.sends,was_sent+1)
        with sqlite3.connect(self.ledger) as db:
            db.row_factory=sqlite3.Row
            self.assertEqual(submission_intake.rows(db),{})

    def test_incomplete_unknown_and_uncertain_return(self):
        job,_,_=self.dispatch(2)
        receipt=self.edge.notice
        self.assertEqual(bridge.accepted(self.ledger,self.config,b64decode(receipt['body']),'Bearer wrong',lambda _:None)[0],403)
        conflicting=record(b64decode(receipt['body']))
        self.assertEqual(self.accepted()[0],202)
        conflicting['source_commit_sha']='a'*40
        self.assertEqual(bridge.accepted(self.ledger,self.config,canonical(conflicting)+b'\n',receipt['authorization'],lambda _:None)[0],409)
        edge=self.edge
        edge.cut_input=0
        self.assertEqual(self.execute(job),1)
        self.assertEqual((edge.reads,edge.sends,self.execution_count),(1,0,0))
        self.assertEqual(bridge.trace(self.ledger,self.redis,job)['runtime_evidence'],'unallocated')
        edge.cut_input=None

        job,_,_=self.dispatch(1)
        self.assertEqual(self.accepted()[0],202)
        with patch.object(bridge.Configuration,'plan',side_effect=ProtocolError('worker_plan_not_authorized')):
            self.assertEqual(self.execute(job),1)
        failure=record(edge.return_bytes)
        self.assertEqual(failure['failure_code'],'allocation_failed')
        self.assertNotIn('runtime_redis_id',failure)

        job,_,_=self.dispatch(1)
        self.assertEqual(self.accepted()[0],202)
        edge.cut_return=True
        self.assertEqual(self.execute(job),1)
        outcome=bridge.trace(self.ledger,self.redis,job)
        self.assertEqual(outcome['local_return'],'uncertain')
        self.assertEqual(len(outcome['children']),1)
        self.assertEqual(outcome['runtime_evidence'],'available')
        before=edge.sends
        self.assertEqual(self.execute(job),0)
        self.assertEqual(edge.sends,before)
        self.assertGreater(self.redis.command('TTL',batch_key(outcome['runtime_redis_id'])),29*86400)
        child=outcome['children'][0]['call_id']
        self.assertTrue(Call.load(child,self.redis).terminal)
        # Simulate the retention boundary without changing Redis system time.
        self.redis.command('EXPIREAT',batch_key(outcome['runtime_redis_id']),1)
        with patch('asc.worker_bridge.time.time',return_value=outcome['retention_deadline']):
            self.assertEqual(bridge.trace(self.ledger,self.redis,job)['runtime_evidence'],'expired')

    def test_processing_and_export_failures(self):
        for target,code in [('asc.worker.run_extension','execution_failed'),
                            ('asc.worker_batch.write_result','export_failed')]:
            with self.subTest(code=code):
                job,_,_=self.dispatch(1)
                self.accepted()
                before=self.edge.sends
                with patch(target,side_effect=ValueError('synthetic private diagnostic')):
                    self.assertEqual(self.execute(job),1)
                result=record(self.edge.return_bytes)
                self.assertEqual(result['type'],'pipeline_failure')
                self.assertEqual(result['failure_code'],code)
                self.assertEqual(result['runtime_redis_id'],bridge.trace(self.ledger,self.redis,job)['runtime_redis_id'])
                self.assertNotIn(b'private diagnostic',self.edge.return_bytes)
                self.assertEqual(self.edge.sends,before+1)
                self.assertEqual(self.execute(job),0)
                self.assertEqual(self.edge.sends,before+1)

    def test_lost_handoff_and_operator_close(self):
        job, _, _ = self.dispatch(1)
        launches = []

        def lost_handoff(uuid):
            launches.append(uuid)
            raise TimeoutError('synthetic handoff interruption')

        self.assertEqual(self.accepted(lost_handoff)[0], 503)
        self.assertEqual(self.accepted(launches.append)[0], 202)
        self.assertEqual(launches, [job])
        self.assertEqual(bridge.trace(self.ledger, self.redis, job)['state'], 'worker-claimed')
        with self.assertRaises(ProtocolError):
            bridge.prune(self.ledger, self.config, job)
        with patch.object(bridge.subprocess, 'run') as systemctl:
            systemctl.return_value.stdout = 'ActiveState=active'
            with self.assertRaises(ProtocolError):
                bridge.close_interrupted(self.ledger, self.redis, job)
            systemctl.return_value.stdout = 'ActiveState=failed'
            bridge.close_interrupted(self.ledger, self.redis, job, now=lambda: 1_800_000_000)
        self.assertEqual(bridge.trace(self.ledger, self.redis, job)['retention_deadline'], 1_802_592_000)
        self.assertEqual(self.execute(job), 0)
        self.assertEqual((self.edge.reads, self.edge.sends, self.execution_count), (0, 0, 0))

    def test_runtime_id_byte_boundary_and_extra_notification(self):
        self.assertTrue(opaque_runtime('é' * 256))
        self.assertFalse(opaque_runtime('é' * 256 + 'x'))
        job, _, _ = self.dispatch(1)
        receipt = self.edge.notice
        raw = b64decode(receipt['body'])
        status, _ = bridge.accepted(self.ledger, self.config, raw * 2, receipt['authorization'])
        self.assertEqual(status, 400)
        self.assertEqual(bridge.trace(self.ledger, self.redis, job)['state'], 'unknown')

    def test_lost_receipt_after_worker_acceptance_is_never_resent(self):
        job, _, _ = self.dispatch(1)
        self.assertEqual(self.accepted()[0], 202)
        self.edge.drop_receipt = True
        self.assertEqual(self.execute(job), 1)
        result = bridge.trace(self.ledger, self.redis, job)
        self.assertEqual(result['state'], 'worker-exported')
        self.assertEqual(result['local_return'], 'uncertain')
        self.assertEqual(result['runtime_evidence'], 'available')
        self.assertTrue(result['redis_retention_verified'])
        self.assertEqual(self.execute(job), 0)
        self.assertEqual(self.edge.sends, 1)
