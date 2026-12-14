"""Crash-before-commit replay for one synthetic task slot on a disposable broker."""
from pathlib import Path
from uuid import UUID

from connect_eos_fixed_slot_restart import CHILD, NAME, PARENT


def exercise(request, await_condition, read, work, replace_worker):
    if not __debug__:
        raise RuntimeError('Fixed-slot evidence checks require Python assertions')
    barrier = Path(work) / 'fixed-slot-barrier'
    barrier.mkdir()
    topic = 'fixed-slot-output'
    path = '/connectors/' + NAME
    offsets_topic = 'probe-connect-offsets'

    def events():
        trace = barrier / 'trace'
        return trace.read_text().splitlines() if trace.exists() else []

    def slot_running():
        status = request(path + '/status', timeout=3)
        return (status['connector']['state'] == 'RUNNING'
                and [(task['id'], task['state']) for task in status['tasks']] == [(0, 'RUNNING')])

    def offset(kind, instance):
        return {'kind': kind, 'last': '0', 'instance': instance}

    def parent_batch(instance):
        return [(PARENT, {'kind': 'data', 'seq': '0', 'instance': instance}),
                (PARENT, offset('complete', instance))]

    def observed(fn, expected):
        actual = fn()
        assert actual == expected[:len(actual)], (actual, expected)
        return actual == expected

    def incarnation(line, kind):
        tag, ident = line.split(':')
        assert tag == kind and str(UUID(ident)) == ident, line
        return ident

    try:
        request('/connectors', 'POST', {'name': NAME, 'config': {
            'connector.class': 'fixture.FixedSlotSource', 'tasks.max': '1',
            'topic': topic, 'barrier.dir': str(barrier), 'exactly.once.support': 'required',
            'transaction.boundary': 'connector', 'crash.replay': 'true'}}, timeout=60)
        await_condition(slot_running, 'original task slot 0 running')
        first = await_condition(events, 'original task to recover empty state')
        assert len(first) == 1, first
        old = incarnation(first[0], 'initial')
        attempted = parent_batch(old)
        await_condition(lambda: observed(lambda: read(topic, 'read_uncommitted'), attempted),
                        'original parent data and completion physically visible')
        assert read(topic) == [], 'Original parent batch committed before crash'
        assert read(offsets_topic) == [], 'Original task persisted offsets before crash'
        assert request(path + '/offsets', timeout=3) == {'offsets': []}
        assert events() == first and slot_running(), events()
        print('CRASH before commit: read_uncommitted:', attempted,
              'read_committed output and backing offsets: []', flush=True)

        replace_worker(lambda: (barrier / 'crashed').touch(exist_ok=False))
        replayed = await_condition(lambda: events() if len(events()) >= 2 else None,
                                   'replacement task to recover empty state')
        assert len(replayed) == 2 and replayed[:1] == first, replayed
        new = incarnation(replayed[1], 'replay')
        assert new != old, replayed
        await_condition(slot_running, 'replacement task slot 0 running')
        parent = parent_batch(new)
        parent_offset = ([NAME, {'partition': PARENT}], offset('complete', new))
        await_condition(lambda: observed(lambda: read(topic), parent), 'exact committed parent replay')
        assert read(offsets_topic) == [parent_offset]
        assert events() == replayed, events()
        print('CRASH parent replay before child release:', parent, 'backing:', [parent_offset], flush=True)

        (barrier / 'release').touch(exist_ok=False)
        child = (CHILD, {'kind': 'child', 'seq': '0', 'instance': new})
        final = parent + [child]
        await_condition(lambda: observed(lambda: read(topic), final), 'exact parent-before-child output')
        backing = [parent_offset, ([NAME, {'partition': CHILD}], offset('child', new))]
        assert read(offsets_topic) == backing
        assert read(topic, 'read_uncommitted') == attempted + final
        assert read(topic) == final
        assert events() == replayed + ['child:' + new] and slot_running(), events()
        print('PASS fixed-slot crash-before-commit replay:', final, 'backing:', backing,
              'events:', events(), flush=True)
    finally:
        (barrier / 'cancel').touch(exist_ok=True)
