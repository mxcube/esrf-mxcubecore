"""Mixin for kappa and kappa_phi motors: a move also moves the sample
translations so that a centred sample stays centred. The correction uses the
diffractometer kappa calibration (kappa_calibration_file).

Property:
    kappa_correction: apply the correction (default True).

Example yaml:
    class: MicrodiffKappaMotor
    configuration:
      actuator_name: Kappa
      kappa_correction: true
"""

from mxcubecore import HardwareRepository as HWR

__copyright__ = """ Copyright © by the MXCuBE collaboration """
__license__ = "LGPLv3+"


class KappaCorrectedMotor:
    """Use before the motor class: class M(KappaCorrectedMotor, Motor)."""

    kappa_correction = True

    def init(self):
        super().init()
        self.kappa_correction = bool(self.get_property("kappa_correction", True))

    def set_value(self, value, timeout=0):
        """Move, with the kappa correction if enabled and calibrated.

        Args:
            value: target [deg].
            timeout: 0 no wait, None wait forever, else seconds.
        """
        diffr = HWR.beamline.diffractometer if HWR.beamline else None
        role = diffr.motor_role(self) if diffr is not None else None
        current = self.get_value()
        # no correction (plain move) when staying at the same angle
        moving = current is None or abs(value - current) >= 1e-3
        if role and moving and diffr.kappa_correction_active(role):
            diffr.set_value_motors({role: value}, timeout=timeout)
        else:
            super().set_value(value, timeout=timeout)

    def set_value_uncorrected(self, value, timeout=0):
        """Move without the correction (used by the diffractometer).

        Args:
            value: target [deg].
            timeout: 0 no wait, None wait forever, else seconds.
        """
        super().set_value(value, timeout=timeout)
