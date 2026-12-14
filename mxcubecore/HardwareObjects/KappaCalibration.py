"""Beamline action: calibrate the mini-kappa with a ball tipped pin.

Centres the pin (bbox optical centring) on a kappa x phi grid and fits the
axes, see AbstractDiffractometer.calibrate_kappa. Progress is published to
the data publisher (receiver: kappa_calibration).

Example beamline_actions.yaml entry:
    commands:
      - type: annotated
        command: HardwareObjects.KappaCalibration.KappaCalibration
"""

__copyright__ = """ Copyright © by the MXCuBE collaboration """
__license__ = "LGPLv3+"

import logging

import numpy as np
from pydantic import BaseModel, Field

from mxcubecore import HardwareRepository as HWR
from mxcubecore.HardwareObjects.BeamlineActions import AnnotatedCommand
from mxcubecore.model.data_publisher import PlotType

RECEIVER = "kappa_calibration"
user_log = logging.getLogger("user_level_log")


class KappaCalibrationParams(BaseModel):
    kappa_max: float = Field(90, gt=0, le=240, description="(deg)")
    kappa_steps: int = Field(4, ge=2, le=20, description="kappa values from 0")
    phi_steps: int = Field(4, ge=2, le=36, description="phi values over 360 deg")
    save: bool = Field(True, description="save as the calibration in use")


def calibration_angles(kappa_max, kappa_steps, phi_steps):
    """Args:
        kappa_max: largest kappa [deg].
        kappa_steps: kappa values, 0 to kappa_max.
        phi_steps: phi values, evenly over 360 deg.

    Returns:
        (kappa, phi) list [deg].
    """
    kappas = np.linspace(0, kappa_max, kappa_steps)
    phis = np.arange(phi_steps) * 360 / phi_steps
    return [(float(k), float(p)) for k in kappas for p in phis]


class KappaCalibration(AnnotatedCommand):
    def kappa_calibration(self, data: KappaCalibrationParams) -> str:
        """Run the calibration.

        Args:
            data: grid and save option.

        Returns:
            Result summary.
        """
        angles = calibration_angles(data.kappa_max, data.kappa_steps, data.phi_steps)
        dp = getattr(HWR.beamline, "data_publisher", None)
        first = []

        def step(i, kappa, phi, t):
            # Pin shift from the first centred position
            if not first:
                first.append(t)
            shift = float(np.linalg.norm(t - first[0]) * 1000)
            msg = (
                f"Kappa calibration {i + 1}/{len(angles)}: kappa {kappa:.0f}, "
                f"phi {phi:.0f}, pin shift {shift:.0f} um"
            )
            user_log.info(msg)
            if dp is not None:
                dp.pub(RECEIVER, {"x": i + 1, "y": shift})
                dp.log_message(RECEIVER, msg)

        if dp is not None:
            dp.register(
                RECEIVER,
                "Kappa calibration",
                receiver=RECEIVER,
                axis_labels=["step", "pin shift (um)"],
                plot_type=PlotType.SCATTER,
            )
            dp.start(RECEIVER)
        try:
            geometry = HWR.beamline.diffractometer.calibrate_kappa(
                angles, save=data.save, step_cb=step
            )
            result = f"Kappa calibration done, residual {geometry.rms * 1000:.1f} um"
            user_log.info(result)
            if dp is not None:
                dp.log_message(RECEIVER, result)
        except Exception as ex:
            user_log.error("Kappa calibration failed: %s", ex)
            if dp is not None:
                dp.log_message(RECEIVER, str(ex), "ERROR")
            raise
        finally:
            if dp is not None:
                dp.stop(RECEIVER)
        return result
