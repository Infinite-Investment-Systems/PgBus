"""HostSettings.from_legacy(): the 0.x retry and polling fields mapped to the 1.0 ones."""

import warnings

import pytest

from pgbus import HostSettings
from pgbus.registry import RetryPolicy

pytestmark = pytest.mark.no_database


def test_every_legacy_field_is_mapped():
    with pytest.warns(DeprecationWarning) as record:
        settings = HostSettings.from_legacy(retry_count=3, retry_wait_time=2, timeout_in_minutes=1.5)

    assert settings.max_attempts == 4
    assert (settings.backoff_base_seconds, settings.backoff_factor, settings.max_backoff_seconds) == (2, 2, 8)
    assert settings.poll_interval_seconds == 90
    (warning,) = record
    message = str(warning.message)
    assert "retry_count, retry_wait_time, timeout_in_minutes are deprecated" in message
    for new in ("max_attempts=4", "backoff_base_seconds=2", "backoff_factor=2", "max_backoff_seconds=8"):
        assert new in message
    assert "poll_interval_seconds=90.0" in message
    assert warning.filename == __file__  # points at the caller


def test_the_waits_match_the_old_retry_wait_time_power_attempt():
    with pytest.warns(DeprecationWarning):
        settings = HostSettings.from_legacy(retry_count=3, retry_wait_time=3)
    policy = RetryPolicy().resolve(settings)
    assert [policy.backoff_seconds(n) for n in (1, 2, 3)] == [3, 9, 27]
    assert settings.max_attempts == 4


def test_only_given_fields_are_mapped_and_other_fields_pass_through():
    defaults = HostSettings()
    with pytest.warns(DeprecationWarning, match="retry_count is deprecated; use max_attempts=6 instead"):
        settings = HostSettings.from_legacy(retry_count=5, lease_seconds=30)
    assert settings.max_attempts == 6 and settings.lease_seconds == 30
    assert settings.backoff_base_seconds == defaults.backoff_base_seconds
    assert settings.max_backoff_seconds == defaults.max_backoff_seconds
    assert settings.poll_interval_seconds == defaults.poll_interval_seconds

    with pytest.warns(DeprecationWarning, match="retry_wait_time is deprecated"):
        settings = HostSettings.from_legacy(retry_wait_time=5)
    assert (settings.backoff_base_seconds, settings.backoff_factor) == (5, 5)
    assert settings.max_backoff_seconds == defaults.max_backoff_seconds  # needs retry_count


def test_explicit_new_fields_win_and_no_legacy_field_means_no_warning():
    with pytest.warns(DeprecationWarning):
        settings = HostSettings.from_legacy(retry_count=3, max_attempts=10)
    assert settings.max_attempts == 10

    with warnings.catch_warnings():
        warnings.simplefilter("error")
        assert HostSettings.from_legacy(max_attempts=2).max_attempts == 2


def test_a_wait_below_one_second_keeps_a_valid_factor():
    with pytest.warns(DeprecationWarning):
        settings = HostSettings.from_legacy(retry_count=2, retry_wait_time=0.5)
    assert (settings.backoff_base_seconds, settings.backoff_factor, settings.max_backoff_seconds) == (0.5, 1, 0.25)
