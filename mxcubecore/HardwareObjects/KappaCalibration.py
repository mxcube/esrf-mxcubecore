"""Beamline action: calibrate the mini-kappa with a ball tipped pin.

Centres the ball (optical centring, ball tip finder) at each zoom level on
a kappa x phi grid and fits the axes, see
AbstractDiffractometer.calibrate_kappa. Plots (receiver kappa_calibration):
centred positions, pre-positioning error, fit residuals.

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
from mxcubecore.utils.kappa_geometry import CalibrationRejected

RECEIVER = "kappa_calibration"
user_log = logging.getLogger("user_level_log")


class KappaCalibrationParams(BaseModel):
    kappa_max: float = Field(240, gt=0, le=240, description="(deg)")
    kappa_steps: int = Field(9, ge=2, le=25, description="kappa values from 0")
    phi_steps: int = Field(6, ge=2, le=36, description="phi values over 360 deg")
    # text, not a list: shown as a plain input field
    zoom_levels: str = Field(
        "1, 7",
        pattern=r"^\s*\d+(\s*,\s*\d+)*\s*$",
        description="centring zoom levels, coarse to fine, e.g. 1, 5, 7",
    )
    save: bool = Field(True, description="save as the calibration in use")

    def zoom_list(self):
        """Returns:
        zoom_levels as a list of int.
        """
        return [int(v) for v in self.zoom_levels.split(",")]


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


class _Plots:
    """Data publisher charts of the action (no-op without a publisher)."""

    SOURCES = {
        "positions": ("Centred pin positions", ["sampx (mm)", "sampy (mm)", "kappa"]),
        "prediction": ("Pre-positioning error", ["step", "error (um)", "kappa"]),
        "residuals": ("Fit residuals", ["step", "residual (um)", "kappa"]),
    }

    def __init__(self):
        self.dp = getattr(HWR.beamline, "data_publisher", None)
        if self.dp is None:
            return
        for key, (name, labels) in self.SOURCES.items():
            self.dp.register(
                self.id(key),
                name,
                receiver=RECEIVER,
                axis_labels=labels,
                plot_type=PlotType.SCATTER,
            )
            self.dp.start(self.id(key))

    @staticmethod
    def id(key):
        return f"{RECEIVER}_{key}"

    def pub(self, key, x, y, z):
        if self.dp is not None:
            self.dp.pub(self.id(key), {"x": float(x), "y": float(y), "z": float(z)})

    def log(self, key, msg, level="INFO"):
        if self.dp is not None:
            self.dp.log_message(self.id(key), msg, level)

    def stop(self):
        if self.dp is not None:
            for key in self.SOURCES:
                self.dp.stop(self.id(key))


class KappaCalibration(AnnotatedCommand):
    def kappa_calibration(self, data: KappaCalibrationParams) -> str:
        """Run the calibration.

        Args:
            data: grid, zoom levels and save option.

        Returns:
            Result summary.
        """
        angles = calibration_angles(data.kappa_max, data.kappa_steps, data.phi_steps)
        plots = _Plots()
        kappas = sorted({k for k, _ in angles})
        for key in _Plots.SOURCES:
            plots.log(key, f"Colour: kappa {kappas[0]:.0f} to {kappas[-1]:.0f} deg")

        def step(i, kappa, phi, t, predicted):
            msg = (
                f"Kappa calibration {i + 1}/{len(angles)}: kappa {kappa:.0f}, "
                f"phi {phi:.0f}, sampx {t[1]:.4f}, sampy {t[2]:.4f}, "
                f"phiy {t[0]:.4f} mm"
            )
            plots.pub("positions", t[1], t[2], kappa)
            if predicted is not None:
                error = np.linalg.norm(t - predicted) * 1000
                plots.pub("prediction", i + 1, error, kappa)
                msg += f", pre-positioning error {error:.1f} um"
            user_log.info(msg)

        def show_residuals(geometry):
            for i, ((kappa, _), res) in enumerate(
                zip(sorted(angles), geometry.residuals, strict=True)
            ):
                plots.pub("residuals", i + 1, res * 1000, kappa)

        try:
            geometry = HWR.beamline.diffractometer.calibrate_kappa(
                angles, save=data.save, step_cb=step, zoom_levels=data.zoom_list()
            )
        except CalibrationRejected as ex:
            show_residuals(ex.geometry)
            user_log.error("Kappa calibration failed: %s", ex)
            plots.log("residuals", str(ex), "ERROR")
            raise
        except Exception as ex:
            user_log.error("Kappa calibration failed: %s", ex)
            plots.log("positions", str(ex), "ERROR")
            raise
        finally:
            plots.stop()

        show_residuals(geometry)
        worst = float(np.max(geometry.residuals)) * 1000
        result = (
            f"Kappa calibration done, residual {geometry.rms * 1000:.1f} um "
            f"(worst {worst:.1f} um), kappa-phi angle "
            f"{np.degrees(np.arccos(abs(geometry.d_kappa @ geometry.d_phi))):.2f} deg"
        )
        user_log.info(result)
        plots.log("residuals", result)
        return result
