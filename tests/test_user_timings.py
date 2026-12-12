import pytest

from hybridqc.workloads.spec import JobSpec
from hybridqc.subroutines.qec import QECConfig, qec_decode_time_s
import hybridqc.subroutines.qec.calibration as calibration


def test_user_decode_time_controls_generic_service():
    cfg = QECConfig(enabled=True, decoder="mwpm", rounds=3)
    job = JobSpec(job_id=1)
    assert calibration.qec_calibrated_model(cfg) is None
    first = qec_decode_time_s(job, cfg, 2e-6)
    assert first > 0
    assert qec_decode_time_s(job, cfg, 6e-6) == pytest.approx(3 * first)
    assert "qec_calibration_source" not in job.meta


@pytest.mark.parametrize("field", ["machine_provider", "allocation_profile", "decoder_provider",
                                   "decoder_backend", "calibration_version"])
def test_unavailable_named_profile_is_rejected(field):
    cfg = QECConfig(enabled=True, **{field: "missing"})
    with pytest.raises(ValueError, match="unavailable"):
        qec_decode_time_s(JobSpec(job_id=1), cfg, 2e-6)


@pytest.mark.parametrize("cold_start", [True, False])
@pytest.mark.parametrize("unit", ["decode", "batch", "shot"])
def test_synthetic_profile_tracks_first_use(monkeypatch, cold_start, unit):
    cfg = QECConfig(
        enabled=True, rounds=3, decoder="mwpm", code_family="surface_rotated",
        machine_provider="example", allocation_profile="unit", decode_device="GPU",
        decoder_provider="example_gpu", decoder_backend="synthetic",
        calibration_version="custom", neural_model_load_s=7e-6,
    )
    key = calibration.QECCalibrationKey(
        "example", "unit", "surface_rotated", "mwpm", "example_gpu", "synthetic", "gpu",
    )
    model = calibration.QECPowerLawCalibration(
        intercept_s=2e-6, rounds_exp=1.0, add_neural_model_load=cold_start, unit_kind=unit,
    )
    monkeypatch.setitem(calibration._CALIBRATED_DECODER_MODELS, key, model)
    job = JobSpec(job_id=8)
    first = qec_decode_time_s(job, cfg, 1e-6)
    second = qec_decode_time_s(job, cfg, 1e-6)
    assert first == pytest.approx(13e-6 if cold_start else 6e-6)
    assert second == pytest.approx(6e-6)
    assert job.meta["qec_calibration_unit_kind"] == unit
    assert job.meta["qec_decode_runs"] == 2
