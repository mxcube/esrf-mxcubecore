"""Mockup kappa / kappa_phi motor with the kappa translation correction.
See KappaCorrectedMotor.
"""

__copyright__ = """ Copyright © by the MXCuBE collaboration """
__license__ = "LGPLv3+"

from mxcubecore.HardwareObjects.KappaCorrectedMotor import KappaCorrectedMotor
from mxcubecore.HardwareObjects.mockup.MotorMockup import MotorMockup


class KappaMotorMockup(KappaCorrectedMotor, MotorMockup):
    class HOConfig(MotorMockup.HOConfig):
        kappa_correction: bool = True
