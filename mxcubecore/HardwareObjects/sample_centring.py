"""Module interface to optical centring, kept for existing callers.

Delegates to HWR.beamline.optical_centring (an AbstractOpticalCentring) if
configured, or else to a default OpticalCentring using lucid. New code
should use HWR.beamline.optical_centring directly.
"""

import logging

from mxcubecore import HardwareRepository as HWR
from mxcubecore.utils.centring_geometry import (
    CentringGeometry,
    CentringMotor,  # noqa: F401  (re-exported)
)

# Automatic centring rounds set by some diffractometers (num_centring_rounds);
# superseded by automatic.max_rounds in optical_centring.yml
NUM_CENTRING_ROUNDS = 1

_default = None
_warned = False


def get_optical_centring():
    """Returns:
    HWR.beamline.optical_centring, else a default OpticalCentring.
    """
    global _default, _warned
    if HWR.beamline is not None and HWR.beamline.optical_centring is not None:
        centring = HWR.beamline.optical_centring
        if NUM_CENTRING_ROUNDS != 1 and "max_rounds" not in getattr(
            centring, "configured_automatic", {"max_rounds"}
        ):
            centring.automatic.max_rounds = int(NUM_CENTRING_ROUNDS)
            if not _warned:
                _warned = True
                logging.getLogger("HWR").warning(
                    "Diffractometer num_centring_rounds is deprecated: "
                    "set automatic.max_rounds in optical_centring.yml"
                )
        return centring
    if _default is None:
        from mxcubecore.HardwareObjects.OpticalCentring import (  # noqa: PLC0415
            OpticalCentring,
        )

        _default = OpticalCentring("optical_centring")
        _default.init()
    _default.automatic.max_rounds = int(NUM_CENTRING_ROUNDS)
    return _default


def start(
    centring_motors_dict,
    pixelsPerMm_Hor,
    pixelsPerMm_Ver,
    beam_xc,
    beam_yc,
    chi_angle=0,
    n_points=None,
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
    n_points=None,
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
