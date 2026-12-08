import time

from mxcubecore.BaseHardwareObjects import HardwareObjectState
from mxcubecore.HardwareObjects.abstract.AbstractDetector import AbstractDetector
from mxcubecore.model.data_publisher import StreamAppendix, stream_appendix_text


class DetectorMockup(AbstractDetector):
    """
    Descript. : Detector class. Contains all information about detector
                the states are 'OK', and 'BAD'
                the status is busy, exposing, ready, etc.
                the physical property is RH for pilatus, P for rayonix
    """

    class HOConfig(AbstractDetector.HOConfig):
        # file suffix (also used by the queue and the UI)
        fileSuffix: str | None = None
        # python literal strings
        roi_mode_list: str = '["0", "C2", "C16"]'
        exposure_time_limits: str = "[0.02, 60000]"

    def __init__(self, name):
        """
        Descript. :
        """
        AbstractDetector.__init__(self, name)

        # 'slot' for child object
        self.detector_distance = None
        self._stream_appendix = ""

    def init(self):
        """
        Descript. :
        """
        AbstractDetector.init(self)

        self._temperature = 25
        self._humidity = 60
        self._actual_frame_rate = 50
        self._roi_modes_list = eval(
            self.get_property("roi_mode_list", '["0", "C2", "C16"]')
        )
        self._roi_mode = 0
        self._exposure_time_limits = eval(
            self.get_property("exposure_time_limits", "[0.02, 60000]")
        )
        self.update_state(self.STATES.READY)
        self.distance_motor_hwobj = self.get_object_by_role("detector_distance")

        """Get approx detector centre (default to Pilatus values)"""
        xval = self.get_property("width", 2463) / 2.0 + 0.4
        yval = self.get_property("height", 2527) / 2.0 + 0.4
        self._beam_centre = (xval, yval)

    def has_shutterless(self):
        """Returns always True"""
        return True

    def prepare_acquisition(self, *args, **kwargs):
        """
        Prepares detector for acquisition
        """
        return

    def start_acquisition(self):
        """
        Starts acquisition
        """
        return

    def set_stream_appendix(self, appendix: StreamAppendix | dict | str | None) -> bool:
        """Set the stream header appendix, emits streamAppendixChanged.
        Args:
            appendix (StreamAppendix, dict, str): The appendix, None clears it.
        Returns:
            (bool): Always True.
        """
        self._stream_appendix = stream_appendix_text(appendix)
        self.emit("streamAppendixChanged", self._stream_appendix)
        return True

    def get_stream_appendix(self) -> str | None:
        """Get the stream header appendix.
        Returns:
            (str): The appendix.
        """
        return self._stream_appendix

    def clear_stream_appendix(self) -> bool:
        """Clear the stream header appendix."""
        return self.set_stream_appendix(None)

    def restart(self) -> None:
        self.update_state(HardwareObjectState.BUSY)
        time.sleep(2)
        self.update_state(HardwareObjectState.READY)

    def _emit_status(self):
        return
