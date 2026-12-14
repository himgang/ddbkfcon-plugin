"""Single-worker task-0 restart slice, not a worker handoff or fencing test."""
from pathlib import Path
from uuid import UUID

from connect_eos_fixed_slot import require_parent_completion

NAME = 'fixed-slot'
PARENT = 'test-stream-v1/parent'
CHILD = 'test-stream-v1/child'


def check_parent(rows, backing, old):
    offsets = {}
    for key, value in backing:
        if key == [NAME, {'partition': PARENT}]:
            offsets[('test-stream-v1', 'parent')] = value
    parent = ('test-stream-v1', 'parent')
    evidence = [dict(value, partition=parent) for key, value in rows if key == PARENT]
    require_parent_completion(parent, ('0',), evidence, offsets)
    assert all(row['instance'] == old for row in evidence), evidence
    return offsets[parent]


def exercise(request, await_condition, committed, work):
    if not __debug__:
        raise RuntimeError('Fixed-slot evidence checks require Python assertions')
    barrier = Path(work) / 'fixed-slot-barrier'
    barrier.mkdir()
    trace = barrier / 'trace'
    release = barrier / 'release'
    topic = 'fixed-slot-output'
    path = '/connectors/' + NAME

    def events():
        return trace.read_text().splitlines() if trace.exists() else []

    def task_running():
        tasks = request(path + '/status')['tasks']
        return [(task['id'], task['state']) for task in tasks] == [(0, 'RUNNING')]

    try:
        request('/connectors', 'POST', {'name': NAME, 'config': {
            'connector.class': 'fixture.FixedSlotSource', 'tasks.max': '1',
            'topic': topic, 'barrier.dir': str(barrier), 'exactly.once.support': 'required'}}, timeout=60)
        first = await_condition(events, 'initial fixed-slot task')
        assert len(first) == 1 and first[0].startswith('initial:'), first
        old = first[0].split(':')[1]
        assert str(UUID(old)) == old
        rows = await_condition(lambda: committed(topic), 'committed fixed-slot parent')
        assert [key for key, _ in rows] == [PARENT, PARENT], rows
        checkpoint = check_parent(rows, committed('probe-connect-offsets'), old)
        print('FIXED SLOT before restart:', rows, 'backing:', checkpoint, 'events:', first)
        await_condition(task_running, 'initial slot 0 running')
        request(path + '/tasks/0/restart', 'POST', timeout=60)
        started = await_condition(lambda: events() if len(events()) >= 2 else None, 'restored fixed-slot task')
        assert len(started) == 2 and started[0] == first[0], started
        kind, new, restored = started[1].split(':')
        assert kind == 'restored' and new != old and str(UUID(new)) == new and restored == old, started
        await_condition(task_running, 'replacement slot 0 running')
        still_parent = committed(topic)
        assert still_parent == rows and events() == started, (still_parent, events())
        assert check_parent(still_parent, committed('probe-connect-offsets'), old) == checkpoint
        release.touch(exist_ok=False)
        child = (CHILD, {'kind': 'child', 'seq': '0', 'instance': new})
        final = await_condition(lambda: observed if len(observed := committed(topic)) >= 3 else None,
                                'committed fixed-slot child')
        assert final == rows + [child], final
        backing = committed('probe-connect-offsets')
        assert check_parent(final, backing, old) == checkpoint
        child_offsets = [v for k, v in backing if k == [NAME, {'partition': CHILD}]]
        assert child_offsets == [{'kind': 'child', 'last': '0', 'instance': new}], child_offsets
        assert events() == started + ['child:' + new], events()
        print('PASS fixed-slot task restart:', final, 'backing:', backing, 'events:', events())
    finally:
        (barrier / 'cancel').touch(exist_ok=True)
