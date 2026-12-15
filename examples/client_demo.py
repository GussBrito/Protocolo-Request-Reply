"""Cliente de demonstração.  Uso: python -m examples.client_demo [--protocol RR] [--loss 0.3]"""
import argparse
from reqreply import Client, RemoteRef, RequestTimeout

if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=9000)
    ap.add_argument("--protocol", default="RR", choices=["R", "RR", "RRA"])
    ap.add_argument("--loss", type=float, default=0.0, help="prob. de perder requisições (simulação)")
    a = ap.parse_args()
    ref = RemoteRef(a.host, a.port)
    with Client(a.protocol, timeout=0.5, max_retries=8, loss_rate=a.loss) as c:
        try:
            print("upper('ola mundo') =", c.do_operation(ref, 1, b"ola mundo"))
            print("add(2,3)           =", c.do_operation(ref, 3, b"2,3"))
            for i in range(3):
                print("incrementa         =", c.do_operation(ref, 2))
        except RequestTimeout as e:
            print("FALHOU:", e)
