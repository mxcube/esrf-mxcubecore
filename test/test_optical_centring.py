"""Tests for optical centring and the loop finders."""

import math
from pathlib import Path
from types import SimpleNamespace

import gevent
import numpy as np
import pytest

from mxcubecore import HardwareRepository as HWR
from mxcubecore.HardwareObjects import sample_centring
from mxcubecore.HardwareObjects.OpticalCentring import OpticalCentring
from mxcubecore.utils.centring_geometry import (
    CentringGeometry,
    CentringMotor,
    fit_rotation_axis,
)
from mxcubecore.utils.loop_finders import (
    BBoxLoopFinder,
    LoopFinder,
    create_loop_finder,
)

PPM = 100.0  # pixels per mm
BEAM = (320.0, 240.0)
# Sample model: offset from the axis (mm, phase), axis position (mm from beam)
RADIUS, PHASE = 0.2, 0.3
AXIS_HOR, AXIS_VER = 0.5, 0.1


class FakeMotor:
    def __init__(self, name, value=0.0):
        self.actuator_name = name
        self.value = value

    def get_value(self):
        return self.value

    def set_value(self, value, timeout=None):
        self.value = value

    def set_value_relative(self, delta, timeout=None):
        self.value += delta

    def is_ready(self):
        return True


def sample_point(omega_deg):
    """Image position (pixels) of the sample at omega."""
    w = math.radians(omega_deg)
    x = BEAM[0] + PPM * AXIS_HOR
    y = BEAM[1] + PPM * (RADIUS * math.sin(w + PHASE) + AXIS_VER)
    return x, y


@pytest.fixture
def motors():
    names = ("omega", "phiy", "phiz", "sampx", "sampy")
    return {name: CentringMotor(FakeMotor(name)) for name in names}


@pytest.fixture
def geometry(motors):
    return CentringGeometry.from_motors(motors, PPM, PPM, *BEAM)


class MarkerFinder(LoopFinder):
    """Returns the brightest pixel."""

    def find_in_image(self, image):
        y, x = np.unravel_index(np.argmax(image[..., 0]), image.shape[:2])
        return float(x), float(y)


class ModelFinder(LoopFinder):
    """Sees the sample model at the current omega, except in blind ranges."""

    def __init__(self, omega, blind=()):
        self.omega = omega
        self.blind = blind

    def find(self, image, chi_angle=0):
        omega = self.omega.get_value()
        if any(lo <= omega < hi for lo, hi in self.blind):
            return None
        return sample_point(omega)

    def find_in_image(self, image):
        raise NotImplementedError


class FakeSampleView:
    def get_snapshot(self, overlay=True, bw=False, return_as_array=False):
        return np.zeros((480, 640, 3), np.uint8)


EXPECTED = {
    "sampx": RADIUS * math.cos(PHASE),
    "sampy": RADIUS * math.sin(PHASE),
    "phiz": AXIS_VER,
    "phiy": AXIS_HOR,
    "omega": 0.0,
}


def assert_centred(centred_pos, motors):
    for name, value in EXPECTED.items():
        assert centred_pos[motors[name].motor] == pytest.approx(value, abs=1e-6)


@pytest.fixture
def centring():
    ho = OpticalCentring("optical_centring")
    ho.init()
    ho.settle_time = 0
    return ho


def click_model(ho, omega, n_points=3):
    for _ in range(n_points):
        ho.user_click(*sample_point(omega.get_value()), wait=True)


def test_fit_rotation_axis():
    omegas = np.radians([0, 60, 120, 180])
    x = [AXIS_HOR] * 4
    y = [RADIUS * math.sin(w + PHASE) + AXIS_VER for w in omegas]
    dx, dy, axis_x, axis_y = fit_rotation_axis(x, y, omegas)
    assert (dx, dy) == pytest.approx(
        (RADIUS * math.cos(PHASE), RADIUS * math.sin(PHASE))
    )
    assert (axis_x, axis_y) == pytest.approx((AXIS_HOR, AXIS_VER))


def test_fit_rotation_axis_with_chi():
    # Rotation axis vertical in the image: x is perpendicular to it
    omegas = np.radians([0, 90, 180])
    y = [AXIS_HOR] * 3
    x = [RADIUS * math.sin(w + PHASE) + AXIS_VER for w in omegas]
    dx, dy, axis_x, axis_y = fit_rotation_axis(x, y, omegas, chi_angle=90)
    assert (dx, dy) == pytest.approx(
        (RADIUS * math.cos(PHASE), RADIUS * math.sin(PHASE))
    )
    assert (axis_x, axis_y) == pytest.approx((AXIS_VER, AXIS_HOR))


def test_manual_centring(centring, geometry, motors):
    task = centring.start_manual(geometry, n_points=3)
    click_model(centring, geometry.omega.motor)
    assert_centred(task.get(timeout=5), motors)


def test_reference_position_and_units(centring, motors):
    motors["phiz"] = CentringMotor(motors["phiz"].motor, reference_position=1.5)
    motors["sampx"] = CentringMotor(motors["sampx"].motor, units="microns")
    geometry = CentringGeometry.from_motors(motors, PPM, PPM, *BEAM)
    task = centring.start_manual(geometry)
    click_model(centring, geometry.omega.motor)
    pos = task.get(timeout=5)
    assert pos[motors["phiz"].motor] == 1.5
    assert pos[motors["sampx"].motor] == pytest.approx(1000 * RADIUS * math.cos(PHASE))


def test_auto_centring(centring, geometry, motors):
    omega = geometry.omega.motor
    centring.loop_finder = ModelFinder(omega)
    points = []
    task = centring.start_auto(geometry, FakeSampleView(), new_point_cb=points.append)
    pos = task.get(timeout=5)
    assert_centred(pos, motors)
    # end() moved the motors there
    assert motors["sampy"].get_value() == pytest.approx(RADIUS * math.sin(PHASE))
    assert len(points) == 4  # initial search + 3 points


def test_auto_centring_image_cb(centring, geometry):
    omega = geometry.omega.motor
    centring.loop_finder = ModelFinder(omega)
    seen = []
    centring.image_cb = lambda image, om, point: seen.append((image.shape, point))
    centring.start_auto(geometry, FakeSampleView()).get(timeout=5)
    # initial search + 3 points, each with its image
    assert len(seen) == 4
    assert all(shape == (480, 640, 3) and p is not None for shape, p in seen)


def test_auto_centring_recovers_lost_loop(centring, geometry, motors):
    omega = geometry.omega.motor
    # Loop invisible around 90 deg: found again 10 deg further
    centring.loop_finder = ModelFinder(omega, blind=[(80, 100)])
    task = centring.start_auto(geometry, FakeSampleView())
    assert_centred(task.get(timeout=5), motors)


def test_auto_centring_no_loop(centring, geometry):
    centring.loop_finder = ModelFinder(geometry.omega.motor, blind=[(-1, 1e6)])
    task = centring.start_auto(geometry, FakeSampleView())
    with pytest.raises(RuntimeError, match="No loop"):
        task.get(timeout=5)


def test_module_interface(centring, motors, monkeypatch):
    monkeypatch.setattr(HWR, "beamline", SimpleNamespace(optical_centring=centring))
    assert sample_centring.get_optical_centring() is centring
    # Old callers name omega "phi"
    legacy = dict(motors)
    legacy["phi"] = legacy.pop("omega")
    kappa = FakeMotor("kappa", 5.0)
    legacy["kappa"] = CentringMotor(kappa)
    task = sample_centring.start(legacy, PPM, PPM, *BEAM)
    for _ in range(3):
        omega = legacy["phi"].get_value()
        sample_centring.user_click(*sample_point(omega), wait=True)
    assert task.get(timeout=5)[kappa] == 5.0
    sample_centring.end()
    assert motors["sampx"].get_value() == pytest.approx(RADIUS * math.cos(PHASE))


def test_module_interface_default(monkeypatch):
    monkeypatch.setattr(HWR, "beamline", SimpleNamespace(optical_centring=None))
    monkeypatch.setattr(sample_centring, "_default", None)
    monkeypatch.setattr(sample_centring, "NUM_CENTRING_ROUNDS", 2)
    default = sample_centring.get_optical_centring()
    assert isinstance(default, OpticalCentring)
    assert default.num_centring_rounds == 2
    assert sample_centring.get_optical_centring() is default


def test_beamline_optical_centring(beamline):
    # Not configured in the mockup
    assert beamline.optical_centring is None


@pytest.mark.parametrize("chi", [0, 90, -90, 180])
def test_loop_finder_orientation(chi):
    image = np.zeros((40, 60, 3), np.uint8)
    image[7, 50] = 255
    assert MarkerFinder().find(image, chi) == (50, 7)


def synthetic_loop_image(width=640, height=512):
    """Pin from the left, thin stem, elliptical loop; vignetted background."""
    import cv2

    ys, xs = np.mgrid[0:height, 0:width]
    r2 = ((xs - width / 2) / width) ** 2 + ((ys - height / 2) / height) ** 2
    image = (200 * (1 - 0.8 * r2)).astype(np.uint8)
    cy = height // 2
    image[cy - 80 : cy + 80, :120] = 30  # pin
    image[cy - 3 : cy + 3, 120:300] = 40  # stem
    cv2.ellipse(image, (400, cy + 10), (100, 50), 0, 0, 360, 50, -1)  # loop
    return np.dstack([image] * 3), (400, cy + 10), (100, 50)


def test_bbox_loop_finder():
    image, (cx, cy), (ax, ay) = synthetic_loop_image()
    finder = BBoxLoopFinder()
    x, y, w, h = finder.find_box(image)
    assert x == pytest.approx(cx - ax, abs=6)
    assert w == pytest.approx(2 * ax, abs=12)
    assert h == pytest.approx(2 * ay, abs=12)
    assert finder.find(image) == pytest.approx((cx, cy), abs=4)


def test_bbox_loop_finder_empty_image():
    assert BBoxLoopFinder().find(np.full((256, 320, 3), 200, np.uint8)) is None


def test_lucid_loop_finder():
    image, (cx, cy), (ax, _) = synthetic_loop_image()
    point = create_loop_finder("lucid").find(image)
    assert point is not None
    # Lucid points near the loop tip
    assert cx < point[0] <= cx + ax + 5


def test_unknown_loop_finder():
    with pytest.raises(ValueError, match="Unknown loop finder"):
        create_loop_finder("nope")


def test_new_start_kills_running_centring(centring, geometry):
    first = centring.start_manual(geometry)
    gevent.sleep(0)
    centring.start_manual(geometry)
    gevent.sleep(0)
    assert first.ready()


def test_rotation_fit_residual():
    from mxcubecore.utils.centring_geometry import (  # noqa: PLC0415
        rotation_fit_residual,
    )

    omegas = np.radians([0, 60, 120, 180])
    x = [AXIS_HOR] * 4
    y = [RADIUS * math.sin(w + PHASE) + AXIS_VER for w in omegas]
    fit = fit_rotation_axis(x, y, omegas)
    assert rotation_fit_residual(x, y, omegas, fit) == pytest.approx(0, abs=1e-9)
    # A frame taken before omega reached 60 deg
    y[1] = RADIUS * math.sin(np.radians(45) + PHASE) + AXIS_VER
    fit = fit_rotation_axis(x, y, omegas)
    assert rotation_fit_residual(x, y, omegas, fit) > 0.005


def test_centre_sample_loop_finder(monkeypatch):
    ho = OpticalCentring("optical_centring")
    ho.init()
    configured = ho.loop_finder
    seen = []

    def centre_sample(self, n_points=3):
        seen.append(type(ho.loop_finder).__name__)
        return {"sampx": 1.0}

    monkeypatch.setattr(
        "mxcubecore.HardwareObjects.abstract.AbstractOpticalCentring."
        "AbstractOpticalCentring.centre_sample",
        centre_sample,
    )
    assert ho.centre_sample(loop_finder="bbox") == {"sampx": 1.0}
    assert seen == ["BBoxLoopFinder"]
    assert ho.loop_finder is configured


def pin_image(centre, radius=40, angle=0.0, size=(1024, 1280)):
    """Synthetic back-lit ball tipped pin with vignetting."""
    import cv2  # noqa: PLC0415

    h, w = size
    yy, xx = np.mgrid[0:h, 0:w]
    light = 230 - 80 * (((xx - w / 2) / w) ** 2 + ((yy - h / 2) / h) ** 2)
    img = np.repeat(light[..., None], 3, 2).astype(np.uint8)
    cx, cy = centre
    d = np.array([np.cos(np.radians(angle)), np.sin(np.radians(angle))])
    base = np.array([cx, cy]) - d * 2000
    neck = np.array([cx, cy]) - d * radius * 0.8
    normal = np.array([-d[1], d[0]])
    taper = np.array(
        [
            base + normal * 150,
            neck + normal * radius * 0.5,
            neck - normal * radius * 0.5,
            base - normal * 150,
        ]
    ).astype(np.int32)
    cv2.fillPoly(img, [taper], (20, 15, 15))
    cv2.circle(img, (int(round(cx)), int(round(cy))), radius, (20, 15, 15), -1)
    return cv2.GaussianBlur(img, (5, 5), 1.5)


@pytest.mark.parametrize(
    ("centre", "radius", "angle"),
    [((640, 512), 40, 0), ((700, 450), 75, 30), ((500, 600), 6, -20)],
)
def test_ball_tip_finder(centre, radius, angle):
    from mxcubecore.utils.loop_finders import create_loop_finder  # noqa: PLC0415

    finder = create_loop_finder("ball")
    image = pin_image(centre, radius, angle)
    found, r = finder.find_ball(image)
    assert found == pytest.approx(centre, abs=1.0)
    assert r == pytest.approx(radius, abs=1.5)
    assert finder.find(np.zeros_like(image) + 200) is None


@pytest.mark.parametrize(
    ("name", "centre"),
    [("ball_pin_zoom1.jpg", (483.6, 514.1)), ("ball_pin_zoom7.jpg", (596.4, 478.8))],
)
def test_ball_tip_finder_real(name, centre):
    """Snapshots from an MD kappa calibration (centres agree with the
    previous calibration routine)."""
    import cv2  # noqa: PLC0415

    from mxcubecore.utils.loop_finders import create_loop_finder  # noqa: PLC0415

    path = str(Path(__file__).parent / "data" / name)
    image = cv2.cvtColor(cv2.imread(path), cv2.COLOR_BGR2RGB)
    assert create_loop_finder("ball").find(image) == pytest.approx(centre, abs=1.0)
