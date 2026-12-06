"""Unit test Python: UDP parse, failure detector, retry/backoff, WebSocket framing, test vectors dùng chung."""
import json
import os
import sys
import time
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "services", "python-hub"))
import discovery, peers, retry, ws  # noqa: E402

VEC = json.load(open(os.path.join(ROOT, "shared", "protocol", "test_vectors.json"), encoding="utf-8"))


class TestUdp(unittest.TestCase):
    def test_vectors(self):
        for v in VEC["udp_presence"]:
            r = discovery.parse_hello(v["datagram"].encode())
            if v["valid"]:
                self.assertEqual(r, (v["name"], v["tcp_port"], v["status"]))
            else:
                self.assertIsNone(r, v["datagram"])

    def test_garbage(self):
        self.assertIsNone(discovery.parse_hello(b"\xff\xfe"))


class TestFailureDetector(unittest.TestCase):
    def test_states(self):
        t = peers.PeerTable()
        self.assertEqual(t.update("A", "10.0.0.2", 5000, "online"), ["NEW"])
        p = t.peers["A"]
        p.last_udp -= 7
        self.assertEqual([(e, x.name) for e, x in t.sweep()], [("SUSPECTED", "A")])
        t.heartbeat("A")                                    # heartbeat TCP cứu peer
        self.assertEqual(t.sweep(), [])
        p.last_udp -= 20; p.last_hb -= 20
        self.assertEqual([(e, x.name) for e, x in t.sweep()], [("OFFLINE", "A")])
        self.assertNotIn("A", t.peers)

    def test_status_change(self):
        t = peers.PeerTable(); t.update("A", "10.0.0.2", 5000, "online")
        self.assertIn("STATUS", t.update("A", "10.0.0.2", 5000, "away"))


class TestRetry(unittest.TestCase):
    def test_backoff_bounds(self):
        r = retry.RetryScheduler("exp", t0=1, tmax=30)
        self.assertEqual([r.delay(n) for n in range(7)], [1, 2, 4, 8, 16, 30, 30])
        j = retry.RetryScheduler("exp_jitter", t0=1, tmax=30)
        for n in range(8):
            d = min(30, 2 ** n)
            for _ in range(50):
                self.assertTrue(d / 2 <= j.delay(n) <= d)
        self.assertEqual(retry.RetryScheduler("fixed", t0=2).delay(5), 2)

    def test_due_schedule(self):
        r = retry.RetryScheduler("exp", t0=0.05, tmax=1)
        self.assertEqual(r.due(["A"]), ["A"])
        self.assertEqual(r.due(["A"]), [])
        time.sleep(0.06)
        self.assertEqual(r.due(["A"]), ["A"])
        r.reset("A")
        self.assertEqual(r.due(["A"]), ["A"])


class TestWs(unittest.TestCase):
    def test_roundtrip_and_accept_key(self):
        self.assertEqual(ws.accept_key("dGhlIHNhbXBsZSBub25jZQ=="), "s3pPLMBiTxaQ9kYGzzhZRbK+xOo=")   # ví dụ RFC 6455
        for size in (0, 5, 125, 126, 70000):
            for mask in (False, True):
                payload = os.urandom(size)
                raw = ws.encode_frame(ws.OP_BIN, payload, mask)
                import io, asyncio
                async def go():
                    rd = asyncio.StreamReader(); rd.feed_data(raw); rd.feed_eof()
                    return await ws.read_frame_async(rd)
                self.assertEqual(asyncio.run(go()), (ws.OP_BIN, payload))


class TestSharedVectors(unittest.TestCase):
    def test_frame_layout(self):
        import struct
        for v in VEC["tcp_frames"]:
            raw = bytes.fromhex(v["frame_hex"])
            (n,) = struct.unpack(">I", raw[:4])
            hdr = json.loads(raw[4:4 + n])
            for k, val in v["json"].items():
                self.assertEqual(hdr[k], val)
            self.assertEqual(raw[4 + n:].hex(), v.get("binary_hex", ""))


if __name__ == "__main__":
    unittest.main(verbosity=2)
