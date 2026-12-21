import pytest

from consensus_tests.utils import take_stall_signals

_TEST_FAILED = pytest.StashKey[bool]()


@pytest.hookimpl(hookwrapper=True)
def pytest_runtest_makereport(item, call):
    """Fail a passing test on stall signals in its peer logs, read after all its teardown."""
    outcome = yield
    report = outcome.get_result()
    if report.when != "teardown":
        if report.failed:
            item.stash[_TEST_FAILED] = True
        return

    allow_consensus_stall = item.get_closest_marker("allow_consensus_stall") is not None
    signals = take_stall_signals(allow_consensus_stall)
    if not signals:
        return

    text = "Stall signals in peer logs:\n" + "\n".join(signals)
    if item.stash.get(_TEST_FAILED, False) or report.failed:
        # The test already failed: show the signals without a second error
        report.sections.append(("Stall signals teardown", text))
    else:
        report.outcome = "failed"
        report.longrepr = text
