"""Conservative evidence checks for a synthetic cross-slot experiment.

These checks classify observations; they do not drive a worker or prove
fencing without an independently verified live trace.
"""


class Inconclusive(AssertionError):
    """The observations do not establish the required interleaving."""


def assert_open_fence(before, after, *, held, herder):
    before_state, before_id, before_epoch = before
    after_state, after_id, after_epoch = after
    if not (held and herder and before_state == 'Ongoing' and after_state == 'Empty'
            and before_id == after_id and before_epoch < after_epoch):
        raise Inconclusive('Required open transaction and attributable epoch advance not observed')


def assert_visibility(raw, committed, old, expected):
    if committed != expected:
        raise AssertionError(f'Unexpected committed records: {committed!r}')
    if old not in raw:
        raise Inconclusive('Old batch was not observed under read_uncommitted')
