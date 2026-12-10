from contextlib import closing
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
from asc import ssh_jobs as jobs, manual_client as manual, submission_intake as intake


class IntakeContract(unittest.TestCase):
    def test_pre_enqueue_rejection_and_readonly_inventory(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder); ledger=root/'ledger.sqlite'; incoming=root/'incoming'; incoming.mkdir()
            identity='01234567-0123-4123-8123-0123456789ab'; digest='d'*64
            metadata=dict(source_commit_sha='a'*40,source_identifier='nte_0123456789ABCDEF',slug='nte_0123456789ABCDEF',source='b'*64,vault_id='c'*64,source_path='Note.md',plan='pln_TEST',original_sha256='e'*64,revision='f'*64)
            location=f'dropbox:ingest/dispatch/{identity}-{digest}/'
            with patch.object(jobs,'ROOT',incoming), patch.object(jobs,'submit',side_effect=ValueError('invalid capability contract')) as submit:
                receipt=intake.deposit(ledger,identity,digest,location,metadata)
                self.assertEqual(receipt['state'],'submitted'); submit.assert_not_called()
                self.assertIsNone(manual.index(ledger,True)['inflight'][0]['job_id'])
                self.assertEqual(manual.query(ledger,[identity])['submissions'][identity]['state'],'submitted')
                self.assertEqual(intake.deposit(ledger,identity,digest,location,metadata),receipt)
                with self.assertRaisesRegex(ValueError,'different immutable'):
                    intake.deposit(ledger,identity,digest,location,dict(metadata,plan='pln_OTHER'))
                result=intake.intake(None,ledger,object(),identity)
                self.assertEqual(result['state'],'rejected')
                intake.intake(None,ledger,object(),identity)
                self.assertEqual(submit.call_count,1)
                with self.assertRaisesRegex(ValueError,'not automatically retried'): intake.notify(ledger,identity)
                before=ledger.read_bytes()
                row=manual.index(ledger,True)['inflight'][0]
                self.assertEqual(row['state'],'rejected'); self.assertEqual(row['error'],'invalid capability contract')
                self.assertEqual(manual.query(ledger,[identity])['submissions'][identity]['state'],'rejected')
                self.assertEqual(ledger.read_bytes(),before)

    def test_explicit_retry_only_reopens_rejected_unaccepted_input(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder); ledger=root/'ledger.sqlite'; incoming=root/'incoming'; incoming.mkdir()
            identity='01234567-0123-4123-8123-0123456789ab'; digest='d'*64
            metadata=dict(source_commit_sha='a'*40,source_identifier='slug',slug='slug',source='b'*64,source_path='Note.md',vault_id='c'*64,plan='pln_TEST',original_sha256='e'*64,revision='f'*64)
            with patch.object(jobs,'ROOT',incoming), patch.object(jobs,'submit',side_effect=ValueError('invalid assets')):
                intake.deposit(ledger,identity,digest,f'dropbox:ingest/dispatch/{identity}-{digest}/',metadata)
                intake.intake(None,ledger,object(),identity)
                with closing(intake.connect(ledger)) as db:
                    original=dict(db.execute('SELECT * FROM client_submissions').fetchone())
                with patch.object(intake,'notify',return_value={'state':'submitted'}) as notify:
                    self.assertEqual(intake.retry(ledger,identity),{'state':'submitted'})
                    notify.assert_called_once_with(ledger,identity)
                    with self.assertRaisesRegex(ValueError,'rejected pre-acceptance'):
                        intake.retry(ledger,identity)
                with closing(intake.connect(ledger)) as db:
                    current=dict(db.execute('SELECT * FROM client_submissions').fetchone())
                for field in ('dispatch_id','package_sha256','location','metadata','submitted_at'):
                    self.assertEqual(current[field],original[field])
                self.assertEqual(current['state'],'submitted')
                with closing(intake.connect(ledger)) as db,db:
                    db.execute("UPDATE client_submissions SET state='rejected'")
                    db.execute("INSERT INTO ssh_jobs(dispatch_id,record_id,call_id,package_sha256,state,accepted_at) VALUES(?,?,?,?,?,?)",
                               (identity,'record','call',digest,'accepted',0))
                with patch.object(intake,'notify') as notify:
                    with self.assertRaisesRegex(ValueError,'accepted job cannot be replayed'):
                        intake.retry(ledger,identity)
                    notify.assert_not_called()

    def test_notification_is_separate_and_does_not_validate(self):
        with tempfile.TemporaryDirectory() as folder:
            ledger=Path(folder)/'ledger.sqlite'; identity='01234567-0123-4123-8123-0123456789ab'; digest='d'*64
            metadata=dict(source_commit_sha='a'*40,source_identifier='slug',slug='slug',source='b'*64,source_path='Note.md',vault_id='c'*64,plan='pln_TEST',original_sha256='e'*64,revision='f'*64)
            intake.deposit(ledger,identity,digest,f'dropbox:ingest/dispatch/{identity}-{digest}/',metadata)
            with patch.object(intake.subprocess,'run',side_effect=OSError('notification offline')), patch.object(jobs,'submit') as submit:
                with self.assertRaises(OSError): intake.notify(ledger,identity)
                submit.assert_not_called()
            self.assertEqual(manual.query(ledger,[identity])['submissions'][identity]['state'],'submitted')
