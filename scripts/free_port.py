"""Ports for test servers that start a moment later."""
from pathlib import Path
import random
import socket

RANGE = Path('/proc/sys/net/ipv4/ip_local_port_range')
_given = set()


def free_port():
    """A free loopback port that the kernel will not give to an outgoing connection before the server binds it."""
    first_ephemeral = int(RANGE.read_text().split()[0])
    candidates = [port for port in range(max(1024, first_ephemeral - 12000), first_ephemeral) if port not in _given]
    for port in random.sample(candidates, min(200, len(candidates))):
        with socket.socket() as probe:
            try:
                probe.bind(('127.0.0.1', port))
            except OSError:
                continue
        _given.add(port)
        return port
    raise RuntimeError('No free port below the ephemeral range')
