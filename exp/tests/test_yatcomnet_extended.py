import sys
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Thread
import unittest
from urllib.request import Request, urlopen
from urllib.error import HTTPError

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))


class RecoveryBaselineTests(unittest.TestCase):
    def test_http_range_resumes_exact_suffix(self):
        from peer_baselines import file_server

        with TemporaryDirectory() as tmp:
            path = Path(tmp) / "input.bin"
            path.write_bytes(b"abcdef")
            with file_server("127.0.0.1", 0, path) as server:
                thread = Thread(target=server.serve_forever)
                thread.start()
                url = f"http://127.0.0.1:{server.server_port}/data"
                try:
                    with urlopen(Request(url, headers={"Range": "bytes=3-"})) as response:
                        self.assertEqual(response.status, 206)
                        self.assertEqual(response.headers["Content-Range"], "bytes 3-5/6")
                        self.assertEqual(response.read(), b"def")
                    with self.assertRaises(HTTPError) as bad:
                        urlopen(Request(url, headers={"Range": "bytes=9-"}))
                    self.assertEqual(bad.exception.code, 416)
                    bad.exception.close()
                finally:
                    server.shutdown()
                    thread.join()
