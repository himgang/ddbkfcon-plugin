"""Check fixture task identity across the provider-only restart."""
import uuid


def assert_restart_attempts(start_events, emits, transforms):
    try:
        starts = [entry.split(':') for entry in start_events]
        if len(starts) != 2 or any(len(x) != 2 for x in starts):
            raise ValueError('expected exactly two starts')
        original, restarted = starts[0][0], starts[1][0]
        if any(str(uuid.UUID(instance)) != instance for instance, _ in starts):
            raise ValueError('invalid UUID')
        if original == restarted or [x[1] for x in starts] != ['0', '1']:
            raise ValueError('unexpected task identities or offsets')
        polls = [entry.rsplit(':', 2) for entry in emits]
        decisions = [entry.rsplit(':', 3) for entry in transforms]
        poll_ids = {instance + ':' + attempt: value for instance, attempt, value in polls}
        if len(poll_ids) != len(polls):
            raise ValueError('duplicate poll attempt')
        if any(instance not in (original, restarted) or not attempt.isdecimal() or int(attempt) < 1 for instance, attempt, _ in polls):
            raise ValueError('unknown task or invalid attempt')
        if any(value not in ('0', '1', '2') for _, _, value in polls):
            raise ValueError('unexpected poll value')
        if not any(instance == original and value == '0' for instance, _, value in polls):
            raise ValueError('original task did not poll 0')
        if any(instance != restarted or poll_ids.get(instance + ':' + attempt) != value or decision != ('drop' if value == '1' else 'pass') for instance, attempt, value, decision in decisions):
            raise ValueError('decision not correlated to restarted task poll')
        if not any(value == '1' and decision == 'drop' for _, _, value, decision in decisions) or not any(value == '2' and decision == 'pass' for _, _, value, decision in decisions):
            raise ValueError('missing restarted task decisions')
    except (ValueError, TypeError) as exc:
        raise AssertionError(f'invalid task attempt evidence: {exc}; starts={start_events!r}, polls={emits!r}, decisions={transforms!r}') from exc
    return polls
