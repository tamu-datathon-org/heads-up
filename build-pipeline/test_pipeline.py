import importlib.util
import json
from pathlib import Path
import sys
import tempfile
import types
import unittest
from unittest.mock import patch

# Result and CSV checks do not need a database driver.
try:
    import psycopg
except ImportError:
    sys.modules['psycopg'] = types.ModuleType('psycopg')
import build_submissions as pipeline


class PipelineTests(unittest.TestCase):
    def result(self, value, code=0):
        with tempfile.TemporaryDirectory() as d:
            p = Path(d) / 'build.log'
            p.write_text('RESULT_JSON ' + json.dumps(value) + '\n')
            return pipeline.read_result(p, code)

    def test_failed_process_cannot_report_success(self):
        self.assertEqual(self.result({'status': 'ok'}, 8)['status'], 'failed')

    def test_non_object_result_rejected(self):
        for value in ([], None, 'ok', 2):
            self.assertEqual(self.result(value)['status'], 'failed')

    def test_success_object_preserved(self):
        self.assertEqual(self.result({'status': 'ok'})['status'], 'ok')

    def test_csv_normalization_and_invalid_rows(self):
        with tempfile.TemporaryDirectory() as d:
            p = Path(d) / 'submissions.csv'
            p.write_text('\ufeff# comment\n\n"Ace, High",https://github.com/a/b.git/,' + 'A' * 40 + '\nwrong,row\n')
            rows = pipeline.read_submissions(p)
            self.assertEqual(rows[0].slug, 'ace-high')
            self.assertEqual(rows[0].repo_url, 'https://github.com/a/b')
            self.assertEqual(rows[0].commit_sha, 'a' * 40)
            self.assertEqual(rows[1].status, pipeline.INVALID)

    def test_timeout_validation(self):
        for value in ('nan', 'inf', '0', '-1'):
            self.assertEqual(pipeline.main(['build', 'unused.csv', '--timeout', value]), 2)

    def test_registration_rejects_wrong_identity(self):
        sub = pipeline.Submission(1, 'Ace', 'https://github.com/a/b', 'a'*40, 'ace')
        pipeline.record_result(object(), sub, {'status': 'ok', 'exit_code': 0,
            'image_digest': 'wrong@sha256:' + 'b'*64}, {})
        self.assertEqual(sub.status, pipeline.FAILED)


if __name__ == '__main__':
    unittest.main()
