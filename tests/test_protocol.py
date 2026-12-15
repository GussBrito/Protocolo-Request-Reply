import socket
import threading
import time
import unittest

from reqreply import (Client, Server, RemoteRef, Message, REQUEST, RemoteError,
                      RequestTimeout)


class Base(unittest.TestCase):
    def setUp(self):
        self.count = 0
        self.server = Server("127.0.0.1", 0)
        self.server.register(1, lambda a: a.upper())
        self.server.register(2, self._inc)
        self.server.register(3, lambda a: 1 / 0)
        self.stop = threading.Event()
        self.t = threading.Thread(target=self.server.serve_forever, args=(self.stop, 0.02), daemon=True)
        self.t.start()
        self.ref = RemoteRef("127.0.0.1", self.server.port)

    def _inc(self, a):
        self.count += 1
        return str(self.count).encode()

    def tearDown(self):
        self.stop.set(); self.t.join(); self.server.close()


class TestProtocol(Base):
    def test_marshal_roundtrip(self):
        m = Message(REQUEST, 7, RemoteRef("h", 99, 5), 3, b"\x00abc")
        self.assertEqual(Message.unmarshal(m.marshal()), m)

    def test_request_reply(self):
        with Client() as c:
            self.assertEqual(c.do_operation(self.ref, 1, b"abc"), b"ABC")

    def test_unknown_operation_and_exception(self):
        with Client() as c:
            with self.assertRaises(RemoteError):
                c.do_operation(self.ref, 99)
            with self.assertRaises(RemoteError):
                c.do_operation(self.ref, 3)

    def test_timeout_when_server_silent(self):
        silent = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        silent.bind(("127.0.0.1", 0))
        with Client(timeout=0.05, max_retries=2) as c:
            with self.assertRaises(RequestTimeout):
                c.do_operation(RemoteRef("127.0.0.1", silent.getsockname()[1]), 1, b"x")
        silent.close()

    def test_duplicate_request_executed_once(self):
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.settimeout(1)
        data = Message(REQUEST, 1, self.ref, 2).marshal()
        for _ in range(3):
            s.sendto(data, self.ref.address)
        replies = [Message.unmarshal(s.recvfrom(4096)[0]).arguments for _ in range(3)]
        self.assertEqual(replies, [b"1", b"1", b"1"])   # resposta retransmitida do histórico
        self.assertEqual(self.count, 1)                  # procedimento executado só uma vez
        s.close()

    def test_one_way_R(self):
        with Client("R") as c:
            c.do_operation(self.ref, 2)
        time.sleep(0.2)
        self.assertEqual(self.count, 1)

    def test_RRA_purges_history(self):
        with Client("RRA") as c:
            c.do_operation(self.ref, 1, b"a")
            time.sleep(0.2)
            self.assertEqual(len(self.server.history), 0)
        with Client("RR") as c:
            c.do_operation(self.ref, 1, b"a")
            self.assertEqual(len(self.server.history), 1)


class TestLossyNetwork(unittest.TestCase):
    def test_at_most_once_with_packet_loss(self):
        counter = []
        srv = Server("127.0.0.1", 0, loss_rate=0.4, seed=1)
        srv.register(2, lambda a: (counter.append(1), str(len(counter)).encode())[1])
        stop = threading.Event()
        t = threading.Thread(target=srv.serve_forever, args=(stop, 0.02), daemon=True); t.start()
        ref = RemoteRef("127.0.0.1", srv.port)
        with Client(timeout=0.05, max_retries=60, loss_rate=0.4, seed=2) as c:
            results = [c.do_operation(ref, 2) for _ in range(15)]
        stop.set(); t.join(); srv.close()
        self.assertEqual(results, [str(i).encode() for i in range(1, 16)])
        self.assertEqual(len(counter), 15)   # nenhuma execução duplicada apesar das retransmissões


if __name__ == "__main__":
    unittest.main(verbosity=2)
