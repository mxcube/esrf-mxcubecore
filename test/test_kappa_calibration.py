"""Tests for the kappa correction and calibration."""

import json
from types import SimpleNamespace

import numpy as np
import pytest

from mxcubecore import HardwareRepository as HWR
from mxcubecore.HardwareObjects.KappaCalibration import (
    KappaCalibration,
    KappaCalibrationParams,
    calibration_angles,
)
from mxcubecore.HardwareObjects.KappaCorrectedMotor import KappaCorrectedMotor
from mxcubecore.utils import kappa_geometry as kgeo

TILT = np.radians(24)
TRUE = kgeo.KappaGeometry(
    [np.cos(TILT), np.sin(TILT) * np.cos(1.2), np.sin(TILT) * np.sin(1.2)],
    [0.0, 0.3, -0.2],
    [1.0, 0.01, -0.015],
    [0.0, 0.05, 0.02],
)
MOUNT = np.array([0.4, 0.05, -0.03])
GRID = calibration_angles(90, 4, 4)
TRANSLATIONS = ("phiy", "sampx", "sampy")


def centred_t(kappa, phi, geometry=TRUE, mount=MOUNT):
    return -geometry.g(kappa, phi, mount)


def test_calibration_angles():
    angles = calibration_angles(90, 4, 4)
    assert len(angles) == 16
    assert angles[0] == (0.0, 0.0)
    assert angles[-1] == (90.0, 270.0)


def test_fit_recovers_axes():
    rng = np.random.default_rng(0)
    samples = [(k, p, centred_t(k, p) + rng.normal(0, 1e-4, 3)) for k, p in GRID]
    fit = kgeo.fit_calibration(samples)
    assert fit.rms < 2e-4
    assert abs(fit.d_kappa @ TRUE.d_kappa) == pytest.approx(1, abs=1e-5)
    # Prediction for another crystal and angles
    other = np.array([0.1, -0.2, 0.15])
    t1 = centred_t(30, 45, mount=other)
    t2 = fit.corrected_translation(t1, 30, 45, 75, 200)
    assert t2 == pytest.approx(centred_t(75, 200, mount=other), abs=2e-3)


def test_fit_needs_two_kappas():
    samples = [(0, p, centred_t(0, p)) for p in (0, 90, 180, 270, 45)]
    with pytest.raises(ValueError, match="kappa"):
        kgeo.fit_calibration(samples)


def _line_distance(point, a, d):
    v = point - a
    return np.linalg.norm(v - (v @ d) * d)


def test_fit_rings():
    samples = [(k, p, centred_t(k, p)) for k, p in GRID] + [(45, 0, centred_t(45, 0))]
    rings = kgeo.fit_rings(samples)
    # kappa 45 has a single point: no ring
    assert [r.kappa for r in rings] == [0.0, 30.0, 60.0, 90.0]
    radius = _line_distance(MOUNT, TRUE.a_phi, TRUE.d_phi)
    for r in rings:
        rk = kgeo.rot(TRUE.d_kappa, r.kappa)
        d_p = rk @ TRUE.d_phi
        a_p = TRUE.a_kappa + rk @ (TRUE.a_phi - TRUE.a_kappa)
        assert r.radius == pytest.approx(radius, abs=1e-9)
        assert r.normal == pytest.approx(d_p, abs=1e-9)
        assert _line_distance(r.centre, a_p, d_p) == pytest.approx(0, abs=1e-9)


def test_fit_axes_from_rings():
    samples = [(k, p, centred_t(k, p)) for k, p in GRID]
    geo = kgeo.fit_axes_from_rings(kgeo.fit_rings(samples))
    assert geo.d_kappa == pytest.approx(TRUE.d_kappa, abs=1e-6)
    assert geo.d_phi == pytest.approx(TRUE.d_phi, abs=1e-6)
    assert _line_distance(geo.a_kappa, TRUE.a_kappa, TRUE.d_kappa) < 1e-6
    assert _line_distance(geo.a_phi, TRUE.a_phi, TRUE.d_phi) < 1e-6
    m = kgeo.fit_mount(geo, samples)
    assert m == pytest.approx(MOUNT, abs=1e-6)


def test_fit_independent_of_start():
    # A start far from the design: the ring fit still finds the axes
    rng = np.random.default_rng(1)
    samples = [(k, p, centred_t(k, p) + rng.normal(0, 1e-4, 3)) for k, p in GRID]
    fit = kgeo.fit_calibration(samples, d_kappa0=(0.0, 0.0, 1.0))
    assert fit.rms < 2e-4
    assert fit.d_kappa @ TRUE.d_kappa == pytest.approx(1, abs=1e-5)
    assert len(fit.rings) == 4


def test_corrected_translation_keeps_crystal():
    t1 = centred_t(10, 20)
    t2 = TRUE.corrected_translation(t1, 10, 20, 80, 300)
    assert t2 + TRUE.g(80, 300, MOUNT) == pytest.approx(np.zeros(3), abs=1e-12)


def test_save_load(tmp_path):
    path = tmp_path / "kappa.json"
    geo = kgeo.KappaGeometry(TRUE.d_kappa, TRUE.a_kappa, TRUE.d_phi, TRUE.a_phi, 1e-3)
    kgeo.save_calibration(path, geo, [(0, 0, np.zeros(3))])
    loaded = kgeo.load_calibration(path)
    for key in ("d_kappa", "a_kappa", "d_phi", "a_phi"):
        assert getattr(loaded, key) == pytest.approx(getattr(geo, key))
    assert loaded.rms == pytest.approx(1e-3)


def test_save_rings(tmp_path):
    path = tmp_path / "kappa.json"
    samples = [(k, p, centred_t(k, p)) for k, p in GRID]
    kgeo.save_calibration(path, kgeo.fit_calibration(samples), samples)
    rings = json.loads(path.read_text())["rings"]
    assert [r["kappa"] for r in rings] == [0.0, 30.0, 60.0, 90.0]
    assert rings[0]["radius"] == pytest.approx(
        _line_distance(MOUNT, TRUE.a_phi, TRUE.d_phi), abs=1e-6
    )


@pytest.fixture
def diffr(beamline):
    diffr = beamline.diffractometer
    for motor in diffr.get_motors().values():
        if hasattr(motor, "set_velocity"):
            motor.set_velocity(1e6)
    diffr.set_value_motors(
        {"kappa": 0, "kappa_phi": 0, "phiy": 0.1, "sampx": 0.2, "sampy": -0.1}
    )
    diffr.kappa_geometry = TRUE
    yield diffr
    diffr.kappa_geometry = None


def translations(diffr):
    return diffr.get_value_motors(list(TRANSLATIONS))


def test_mockup_kappa_motors(diffr):
    assert isinstance(diffr.kappa, KappaCorrectedMotor)
    assert diffr.kappa_correction_active("kappa")


def expected_after(diffr, start, kappa, phi):
    directions = diffr._kappa_directions()
    t1 = kgeo.motors_to_t(start, directions)
    t2 = TRUE.corrected_translation(t1, 0, 0, kappa, phi)
    return kgeo.t_to_motors(t2, directions)


def test_motor_move_is_corrected(diffr):
    start = translations(diffr)
    diffr.kappa.set_value(40, timeout=None)
    assert diffr.kappa.get_value() == pytest.approx(40)
    assert translations(diffr) == pytest.approx(expected_after(diffr, start, 40, 0))


def test_set_value_motors_is_corrected(diffr):
    start = translations(diffr)
    diffr.set_value_motors({"kappa": 30, "kappa_phi": 120})
    assert translations(diffr) == pytest.approx(expected_after(diffr, start, 30, 120))


def test_no_correction_with_translations(diffr):
    target = {"kappa": 30, "phiy": 0.3, "sampx": 0.1, "sampy": 0.0}
    diffr.set_value_motors(target)
    assert translations(diffr) == pytest.approx({r: target[r] for r in TRANSLATIONS})


def test_no_correction_same_angle(diffr):
    start = translations(diffr)
    diffr.kappa.set_value(diffr.kappa.get_value(), timeout=None)
    assert translations(diffr) == pytest.approx(start)


def test_correction_disabled(diffr):
    start = translations(diffr)
    diffr.kappa.kappa_correction = False
    try:
        diffr.kappa.set_value(40, timeout=None)
    finally:
        diffr.kappa.kappa_correction = True
    assert translations(diffr) == pytest.approx(start)


def test_no_correction_without_calibration(diffr):
    diffr.kappa_geometry = None
    start = translations(diffr)
    diffr.kappa.set_value(40, timeout=None)
    assert translations(diffr) == pytest.approx(start)


def fake_centre(diffr, noise=0.0, seed=0):
    """Centres the ball of the TRUE geometry at the current angles."""
    rng = np.random.default_rng(seed)

    def centre():
        pos = diffr.get_value_motors(["kappa", "kappa_phi"])
        t = centred_t(pos["kappa"], pos["kappa_phi"]) + rng.normal(0, noise, 3)
        return kgeo.t_to_motors(t, diffr._kappa_directions())

    return centre


def test_calibrate_kappa(diffr, tmp_path):
    diffr.kappa_geometry = None
    diffr.kappa_calibration_file = str(tmp_path / "kappa.json")
    start = diffr.get_value_motors(["kappa", "kappa_phi", *TRANSLATIONS])
    steps = []

    geo = diffr.calibrate_kappa(
        GRID, centre=fake_centre(diffr, 1e-4), step_cb=lambda *a: steps.append(a)
    )

    assert len(steps) == len(GRID)
    assert geo.rms < 2e-4
    assert diffr.kappa_geometry is geo
    assert kgeo.load_calibration(tmp_path / "kappa.json").rms == pytest.approx(geo.rms)
    end = diffr.get_value_motors(["kappa", "kappa_phi", *TRANSLATIONS])
    assert end == pytest.approx(start)


def test_calibrate_kappa_prepositions(diffr):
    """After a few steps each move lands close to the centred position."""
    diffr.kappa_geometry = None
    errors = []
    centre = fake_centre(diffr)

    def check():
        before = diffr.get_value_motors(list(TRANSLATIONS))
        after = centre()
        errors.append(max(abs(before[r] - after[r]) for r in TRANSLATIONS))
        return after

    diffr.calibrate_kappa(GRID, centre=check, save=False)
    assert max(errors[6:]) < 0.01


def test_calibrate_kappa_bad_fit(diffr, tmp_path):
    diffr.kappa_geometry = None
    diffr.kappa_calibration_file = str(tmp_path / "kappa.json")
    with pytest.raises(RuntimeError, match="residual"):
        diffr.calibrate_kappa(GRID, centre=fake_centre(diffr, 0.05))
    assert diffr.kappa_geometry is None
    assert not (tmp_path / "kappa.json").exists()


def test_calibrate_kappa_restores_on_error(diffr):
    start = diffr.get_value_motors(["kappa", "kappa_phi", *TRANSLATIONS])

    def failing():
        msg = "No loop detected"
        raise RuntimeError(msg)

    with pytest.raises(RuntimeError, match="No loop"):
        diffr.calibrate_kappa(GRID, centre=failing)
    end = diffr.get_value_motors(["kappa", "kappa_phi", *TRANSLATIONS])
    assert end == pytest.approx(start)


def test_load_calibration_file(diffr, tmp_path, monkeypatch):
    path = tmp_path / "kappa.json"
    kgeo.save_calibration(path, TRUE)
    diffr.kappa_geometry = None
    monkeypatch.setattr(diffr, "get_property", lambda name, default=None: str(path))
    diffr._load_kappa_calibration()
    assert diffr.kappa_calibration_file == str(path)
    assert diffr.kappa_geometry.d_kappa == pytest.approx(TRUE.d_kappa)


def test_action(monkeypatch):
    calls = {}

    def calibrate(angles, save, step_cb, zoom_levels, image_cb=None):
        calls["angles"], calls["save"] = angles, save
        calls["zoom_levels"] = zoom_levels
        step_cb(0, 0.0, 0.0, np.array([0.5, 0.1, 0.2]), None)
        step_cb(1, 0.0, 60.0, np.array([0.5, 0.1, 0.2]), np.array([0.5, 0.1, 0.201]))
        return SimpleNamespace(
            rms=0.0012,
            residuals=np.full(len(angles), 0.001),
            d_kappa=TRUE.d_kappa,
            d_phi=TRUE.d_phi,
        )

    published, registered, logged = {}, [], []
    dp = SimpleNamespace(
        register=lambda _id, *a, **k: registered.append((_id, k["receiver"])),
        start=lambda _id: None,
        stop=lambda _id: None,
        pub=lambda _id, data: published.setdefault(_id, []).append(data),
        log_message=lambda _id, msg, level: logged.append((_id, msg)),
    )
    monkeypatch.setattr(
        HWR,
        "beamline",
        SimpleNamespace(
            diffractometer=SimpleNamespace(calibrate_kappa=calibrate),
            data_publisher=dp,
        ),
    )
    cmd = KappaCalibration(None, "Kappa Calibration", "kappa_calibration")
    result = cmd.kappa_calibration(KappaCalibrationParams(kappa_steps=3, save=False))
    assert len(calls["angles"]) == 18
    assert calls["save"] is False
    assert calls["zoom_levels"] == [1, 7]
    assert {r for _, r in registered} == {"kappa_calibration"}
    assert published["kappa_calibration_positions"][0] == pytest.approx(
        {"x": 0.1, "y": 0.2, "z": 0.0}
    )
    assert published["kappa_calibration_prediction"] == [
        pytest.approx({"x": 2, "y": 1.0, "z": 0.0})
    ]
    assert len(published["kappa_calibration_residuals"]) == 18
    # a colour line per plot, the result; no step messages
    assert sorted(logged)[:3] == sorted(
        (f"kappa_calibration_{k}", "Colour: kappa 0 to 240 deg")
        for k in ("positions", "prediction", "residuals")
    )
    assert len(logged) == 4
    assert logged[-1][1] == result
    assert "1.2 um" in result
    assert "24." in result


def test_same_angle_is_plain_move(diffr, monkeypatch):
    calls = []
    monkeypatch.setattr(diffr, "set_value_motors", lambda *a, **k: calls.append(a))
    diffr.kappa.set_value(diffr.kappa.get_value(), timeout=None)
    assert calls == []


def test_md_waits_for_move_start(monkeypatch):
    """The MD can report Ready just after startSimultaneousMoveMotors."""
    from mxcubecore.HardwareObjects.MicroDiffractometer import (  # noqa: PLC0415
        MicroDiffractometer,
    )

    states = iter(["Ready", "Ready", "Busy", "Busy", "Ready"])
    seen = []

    def ready(self):
        seen.append(next(states, "Ready"))
        return seen[-1] == "Ready"

    monkeypatch.setattr(MicroDiffractometer, "_ready", property(ready))
    md = MicroDiffractometer("md")
    md.motors_hwobj_dict = {
        "kappa": SimpleNamespace(actuator_name="Kappa", get_value=lambda: 10.0)
    }
    md._exporter = SimpleNamespace(execute=lambda *a: None)
    monkeypatch.setattr(md, "update_state", lambda *a: None)
    md.set_value_motors({"kappa": 10.0})
    assert seen[-1] == "Ready"
    assert "Busy" in seen


def test_md_waits_for_positions(monkeypatch):
    """The MD can be Ready while the mini-kappa still moves."""
    from mxcubecore.HardwareObjects.MicroDiffractometer import (  # noqa: PLC0415
        MicroDiffractometer,
    )

    monkeypatch.setattr(MicroDiffractometer, "_ready", property(lambda self: True))
    readings = iter([0.0, 5.0, 9.0])
    md = MicroDiffractometer("md")
    kappa = SimpleNamespace(actuator_name="Kappa", _tolerance=1e-3)
    kappa.get_value = lambda: next(readings, 30.0)
    md.motors_hwobj_dict = {"kappa": kappa}
    md._exporter = SimpleNamespace(execute=lambda *a: None)
    monkeypatch.setattr(md, "update_state", lambda *a: None)
    md._wait_busy = lambda: None
    md.set_value_motors({"kappa": 30.0})
    assert kappa.get_value() == 30.0
    assert next(readings, None) is None


def fake_pin_centring(diffr, corrections):
    """Optical centring stub moving the translations by the given
    corrections [mm] in turn; records its calls."""
    calls = []

    def centre_sample(**kwargs):
        image_cb = kwargs.pop("image_cb", None)
        if image_cb:
            image_cb(np.zeros((4, 4, 3), np.uint8), 90.0, (1.0, 2.0))
        calls.append(kwargs)
        pos = diffr.get_value_motors(list(TRANSLATIONS))
        pos["sampx"] += corrections[len(calls) - 1]
        return pos

    return SimpleNamespace(loop_finder=None, centre_sample=centre_sample), calls


def test_centre_pin_zoom_levels(diffr, monkeypatch):
    centring, calls = fake_pin_centring(diffr, [0.05, 0.0])
    monkeypatch.setattr(
        "mxcubecore.HardwareObjects.sample_centring.get_optical_centring",
        lambda: centring,
    )
    zooms = []
    monkeypatch.setattr(diffr, "_set_zoom", zooms.append)
    diffr._centre_pin([1, 7])
    assert zooms == [1, 7]
    own = {
        "n_points": 4,
        "loop_finder": "ball",
        "omega_range": 180,
        "max_rounds": 1,
        "tolerance": None,
        "max_point_error": None,
        "max_residual": None,
    }
    assert calls == [own] * 2


def test_centre_pin_repeats_until_converged(diffr, monkeypatch):
    centring, calls = fake_pin_centring(diffr, [0.05, 0.01, 0.001, 0.0])
    monkeypatch.setattr(
        "mxcubecore.HardwareObjects.sample_centring.get_optical_centring",
        lambda: centring,
    )
    monkeypatch.setattr(diffr, "_set_zoom", lambda level: None)
    diffr._centre_pin([1, 7])
    # zoom 1 once; zoom 7 until below 2 um
    assert len(calls) == 3


def test_zoom_levels_field():
    params = KappaCalibrationParams(zoom_levels=" 1, 5,7 ")
    assert params.zoom_list() == [1, 5, 7]
    with pytest.raises(ValueError, match="pattern"):
        KappaCalibrationParams(zoom_levels="1; 7")


def test_centre_pin_image_cb(diffr, monkeypatch):
    centring, _ = fake_pin_centring(diffr, [0.05, 0.0])
    monkeypatch.setattr(
        "mxcubecore.HardwareObjects.sample_centring.get_optical_centring",
        lambda: centring,
    )
    monkeypatch.setattr(diffr, "_set_zoom", lambda level: None)
    seen = []
    diffr._centre_pin([1, 7], image_cb=lambda *a: seen.append(a[:2] + a[3:]))
    # zoom, round, omega, point
    assert seen == [(1, 1, 90.0, (1.0, 2.0)), (7, 1, 90.0, (1.0, 2.0))]


def test_calibration_writer(tmp_path):
    from mxcubecore.queue_entry.kappa_calibration import (  # noqa: PLC0415
        CalibrationWriter,
    )

    positions = {"omega": 90.0, "phiy": 0.5, "kappa": 30.0, "zoom": "LEVEL7"}
    writer = CalibrationWriter(tmp_path / "run", read_positions=lambda: positions)
    image = np.zeros((8, 10, 3), np.uint8)
    writer.image(30.0, 60.0, 7, 2, image, 450.2, (5.0, 6.0))
    writer.image(30.0, 60.0, 7, 2, image, 90.0, None)
    run = tmp_path / "run"
    assert sorted(p.name for p in run.glob("*.png")) == [
        "kappa_30_kappaPhi_60_zoom_7_2_snapshot_090.png",
        "kappa_30_kappaPhi_60_zoom_7_2_snapshot_090_1.png",
    ]
    assert not [p for p in run.iterdir() if p.is_dir()]
    detections = (tmp_path / "run" / "detections.txt").read_text().splitlines()
    assert detections[1].endswith("450.200 5.0 6.0")
    assert detections[2].endswith("nan nan")
    samples = [(k, p, centred_t(k, p)) for k, p in GRID[:8]]
    for i, (kappa, phi, t) in enumerate(samples):
        predicted = None if i == 0 else t + 0.001
        writer.step(i, kappa, phi, t, predicted, None if i == 0 else 1.5)
    writer.finish(kgeo.fit_calibration(samples), "done")
    results = (tmp_path / "run" / "results.txt").read_text().splitlines()
    assert len(results) == 10 and results[-1] == "# done"
    assert results[1].endswith(" nan") and results[2].endswith(" 1.5")
    saved = json.loads((tmp_path / "run" / "kappa_calibration.json").read_text())
    assert len(saved["samples"]) == 8
    steps = json.loads((tmp_path / "run" / "positions.json").read_text())
    assert [s["step"] for s in steps] == list(range(1, 9))
    assert steps[0]["positions"] == positions
    assert steps[0]["predicted"] is None
    assert steps[1]["predicted"]["sampx"] == pytest.approx(samples[1][2][1] + 0.001)
    assert steps[1]["correction_error_um"] == 1.5


def test_kappa_calibration_task_discovered():
    from mxcubecore.queue_entry import import_helper  # noqa: PLC0415

    modules = import_helper.ImportHelper.import_queue_entry_modules(__name__)
    entry = modules["KappaCalibrationQueueEntry"]
    params = entry.DATA_MODEL.model_fields["user_collection_parameters"].annotation
    assert params().zoom_list() == [1, 7]
    assert params().save_images is True


def test_beamline_positions(beamline):
    from mxcubecore.queue_entry.kappa_calibration import (  # noqa: PLC0415
        _beamline_positions,
    )

    positions = _beamline_positions()
    assert set(beamline.sample_view.centring_motors) <= set(positions)
    assert isinstance(positions["omega"], float)
    assert "zoom" in positions
