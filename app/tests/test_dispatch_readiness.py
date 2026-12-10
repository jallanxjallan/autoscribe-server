"""Keep source readiness diagnostics distinct from registered-plan failures."""
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
from asc import ssh_jobs


class ReadinessDiagnostics(unittest.TestCase):
    def check(self, record, message):
        with tempfile.TemporaryDirectory() as work:
            path=Path(work)
            (path/'manual.json').write_text(json.dumps(dict(plan='pln_test',slug='pst_test')))
            with patch('asc.dropbox_package.retrieve', return_value={}), \
                 patch.object(ssh_jobs,'source_envelope',return_value={'source':{'kind':'obsidian'}}), \
                 patch('asc.preprocess.prepare',return_value=dict(record,submission_id='id')), \
                 patch('asc.control.plan_index',return_value=[]):
                with self.assertRaisesRegex(ValueError,message):
                    ssh_jobs.prepare_dropbox('id','digest','location',path,Path('/unused'))

    def test_source_failure_keeps_its_actual_code_and_message(self):
        self.check(dict(status='failed',plan='pln_test',failure=dict(code='invalid_assets',message='assets must be a list')),
                   r'Source preparation failed \[invalid_assets\]: assets must be a list')

    def test_ready_unregistered_plan_is_reported_as_plan_failure(self):
        self.check(dict(status='ready',plan='pln_test'),r'Prepared plan is not registered: pln_test')


if __name__=='__main__':unittest.main()
