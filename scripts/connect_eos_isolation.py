"""Accidental-invocation checks for the trusted Connect test launchers."""
import os
import re
import socket


def validate(mode, own, outside, interfaces, uid, capabilities, no_new_privs):
    if not all(re.fullmatch(r'net:\[\d+\]', value) for value in (own, outside)) or own == outside:
        raise SystemExit('Refusing to run outside a separate network namespace')
    if interfaces != ['lo']:
        raise SystemExit('Refusing network namespace with non-loopback interfaces')
    if mode == 'unshare':
        return True
    if mode != 'container' or uid == 0 or capabilities or no_new_privs != 1:
        raise SystemExit('Refusing invalid or privileged container isolation mode')
    return False


def setup_required(mode):
    with open('/proc/self/status') as status:
        fields = dict(line.rstrip().split(':', 1) for line in status if ':' in line)
    required = validate(mode, os.readlink('/proc/self/ns/net'),
                        os.environ.get('OFFSET_IT_OUTSIDE_NETNS', ''),
                        [name for _, name in socket.if_nameindex()], os.geteuid(),
                        int(fields['CapEff'], 16) | int(fields['CapBnd'], 16),
                        int(fields['NoNewPrivs']))
    if not required:
        with socket.socket() as probe:
            probe.bind(('127.0.0.1', 0))
            probe.listen()
            with socket.create_connection(probe.getsockname(), timeout=1):
                pass
    return required
