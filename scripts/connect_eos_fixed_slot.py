"""Offline evidence assertions for the synthetic fixed-slot experiment."""


def require_parent_completion(parent, expected_prefix, committed_rows, durable_offsets):
    """Assert decoded fixture evidence before accepting a child-start observation.

    The caller supplies the fixture's full finite sequence in source order,
    ordered read_committed rows, and separately read latest backing offsets.
    Partition keys are (stream incarnation, shard ID); None denotes an empty
    terminal prefix. Matching observations alone do not prove atomicity.
    """
    expected_prefix = tuple(expected_prefix)
    rows = [row for row in committed_rows if row['partition'] == parent]
    markers = [row for row in rows if row['kind'] == 'complete']
    if len(markers) != 1:
        raise AssertionError(f'{parent!r}: expected exactly one committed parent marker, got {markers!r}')
    marker = markers[0]
    data = rows[:-1]
    if (rows[-1] is not marker or any(row['kind'] != 'data' for row in data)
            or tuple(row['seq'] for row in data) != expected_prefix):
        raise AssertionError(f'{parent!r}: committed parent prefix differs from {expected_prefix!r}: {rows!r}')
    last = expected_prefix[-1] if expected_prefix else None
    instance = marker.get('instance')
    checkpoint = {'kind': 'complete', 'last': last, 'instance': instance}
    if (not isinstance(instance, str) or not instance
            or marker != {'partition': parent, **checkpoint}
            or durable_offsets.get(parent) != checkpoint):
        raise AssertionError(f'{parent!r}: no matching durable parent checkpoint: '
                             f'marker={marker!r}, offset={durable_offsets.get(parent)!r}, expected last={last!r}')
