import pytest

from hybridqc.native import NativePolicyConfig, normalize_policy


def test_normalize_policy_accepts_only_canonical_values() -> None:
    canonical = NativePolicyConfig(name="fifo")

    assert normalize_policy(canonical) is canonical
    assert normalize_policy({"name": "gmp", "params": {"cap_scale": 2.0}}).to_dict() == {
        "name": "gmp",
        "params": {"cap_scale": 2.0},
    }


@pytest.mark.parametrize(
    ("policy", "error", "message"),
    [
        (object(), TypeError, "policy must be NativePolicyConfig"),
        ({"name": "fifo", "extra": True}, ValueError, "unknown policy fields"),
        ({"name": ""}, ValueError, "policy name must be non-empty"),
        ({"name": "fifo", "params": []}, TypeError, "policy params must be a mapping"),
    ],
)
def test_normalize_policy_fails_closed(
    policy: object,
    error: type[Exception],
    message: str,
) -> None:
    with pytest.raises(error, match=message):
        normalize_policy(policy)  # type: ignore[arg-type]
