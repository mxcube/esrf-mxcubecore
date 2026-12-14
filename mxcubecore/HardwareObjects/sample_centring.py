"""Module interface to optical centring, kept for existing callers.

Delegates to HWR.beamline.optical_centring (an AbstractOpticalCentring) if
configured, or else to a default OpticalCentring using lucid. New code
should use HWR.beamline.optical_centring directly.
"""

from mxcubecore import HardwareRepository as HWR
from mxcubecore.utils.centring_geometry import (
    CentringGeometry,
    CentringMotor,  # noqa: F401  (re-exported)
)

# Automatic centring rounds of the default centring object (set by some
# diffractometers)
NUM_CENTRING_ROUNDS = 1

_default = None


def get_optical_centring():
    global _default
    if HWR.beamline is not None and HWR.beamline.optical_centring is not None:
        return HWR.beamline.optical_centring
    if _default is None:
        from mxcubecore.HardwareObjects.OpticalCentring import (  # noqa: PLC0415
            OpticalCentring,
        )

        _default = OpticalCentring("optical_centring")
        _default.init()
    _default.num_centring_rounds = NUM_CENTRING_ROUNDS
    return _default


def start(
    centring_motors_dict,
    pixelsPerMm_Hor,
    pixelsPerMm_Ver,
    beam_xc,
    beam_yc,
    chi_angle=0,
    n_points=3,
):
    geometry = CentringGeometry.from_motors(
        centring_motors_dict,
        pixelsPerMm_Hor,
        pixelsPerMm_Ver,
        beam_xc,
        beam_yc,
        chi_angle,
    )
    return get_optical_centring().start_manual(geometry, n_points)


def start_auto(
    sample_view,
    centring_motors_dict,
    pixelsPerMm_Hor,
    pixelsPerMm_Ver,
    beam_xc,
    beam_yc,
    chi_angle=0,
    n_points=3,
    msg_cb=None,
    new_point_cb=None,
):
    geometry = CentringGeometry.from_motors(
        centring_motors_dict,
        pixelsPerMm_Hor,
        pixelsPerMm_Ver,
        beam_xc,
        beam_yc,
        chi_angle,
    )
    return get_optical_centring().start_auto(
        geometry, sample_view, n_points, msg_cb, new_point_cb
    )


def start_plate_1_click(
    centring_motors_dict,
    pixelsPerMm_Hor,
    pixelsPerMm_Ver,
    beam_xc,
    beam_yc,
    plate_vertical,
    omega_min,
    omega_max,
    n_points=10,  # noqa: ARG001  (unused, kept for callers)
):
    geometry = CentringGeometry.from_motors(
        centring_motors_dict, pixelsPerMm_Hor, pixelsPerMm_Ver, beam_xc, beam_yc
    )
    return get_optical_centring().start_plate_1_click(
        geometry, plate_vertical, omega_min, omega_max
    )


def user_click(x, y, wait=False):
    get_optical_centring().user_click(x, y, wait)


def end(centred_pos=None):
    get_optical_centring().end(centred_pos)
