from contextlib import closing
from socket import socketpair
from time import monotonic
from unittest import TestCase

from asc.worker_wire import ProtocolError, WorkerRejected, response_record


class HttpReceiptTests(TestCase):
    def receive(self, body, headers=None, *, close=False, status=202, method='POST'):
        left, right = socketpair()
        with closing(left), closing(right):
            framing = headers or f'Content-Length: {len(body)}\r\n'.encode()
            right.sendall(f'HTTP/1.1 {status} Test\r\nContent-Type: application/x-ndjson\r\n'.encode()
                          + framing + b'\r\n' + body)
            if close:
                right.close()
            return response_record(left, monotonic() + 0.1, method, 202, 4096)

    def test_reads_framed_body_without_waiting_for_socket_close(self):
        good = b'{"type":"pipeline_return","state":"ready"}\n'
        for close in (False, True):
            self.assertEqual(self.receive(good, close=close)[0], good)
        encoded = f'{len(good):x}\r\n'.encode() + good + b'\r\n0\r\n\r\n'
        self.assertEqual(self.receive(encoded, b'Transfer-Encoding: chunked\r\n')[0], good)
        self.assertEqual(self.receive(good, b'Connection: close\r\n', close=True)[0], good)

    def test_malformed_truncated_duplicate_rejected_or_missing(self):
        for value in (b'', b'{\n', b'{}', b'{}\n{}\n'):
            with self.subTest(value=value), self.assertRaises(ProtocolError):
                self.receive(value)
        with self.assertRaises(ProtocolError):
            self.receive(b'{}\n', b'Content-Length: 80\r\n', close=True)
        with self.assertRaises(TimeoutError):
            self.receive(b'', b'Content-Length: 3\r\n')
        with self.assertRaises(WorkerRejected):
            self.receive(b'{"type":"error","error":"forbidden"}\n', status=403)
        with self.assertRaises(ProtocolError):
            self.receive(b'{"type":"error","error":"upstream"}\n', status=503)
