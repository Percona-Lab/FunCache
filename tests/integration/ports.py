"""Free ports for the servers that the tests start."""
import random, socket, threading

given, lock = set(), threading.Lock()


def free_port():
    """Below the ports of outgoing connections, which could take it before the server does. Never the same twice."""
    while True:
        p = random.randrange(12_000, 32_000)
        with lock, socket.socket() as s:
            if p in given: continue
            try: s.bind(("127.0.0.1", p))
            except OSError: continue
            given.add(p); return p
