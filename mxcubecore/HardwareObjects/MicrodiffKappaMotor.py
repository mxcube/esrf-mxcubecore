"""MD mini-kappa motor (Kappa or Phi) with the kappa translation correction.
See KappaCorrectedMotor.

Example yaml:
    class: MicrodiffKappaMotor
    configuration:
      actuator_name: Kappa
      exporter_address: md:9001
      kappa_correction: true
"""

__copyright__ = """ Copyright © by the MXCuBE collaboration """
__license__ = "LGPLv3+"

from mxcubecore.HardwareObjects.ExporterMotor import ExporterMotor
from mxcubecore.HardwareObjects.KappaCorrectedMotor import KappaCorrectedMotor


class MicrodiffKappaMotor(KappaCorrectedMotor, ExporterMotor):
    class HOConfig(ExporterMotor.HOConfig):
        kappa_correction: bool = True

    def init(self):
        super().init()
        if self.actuator_name not in ("Kappa", "Phi"):
            msg = "MicrodiffKappaMotor class is only for kappa motors"
            raise RuntimeError(msg)
