"""KappaCalibration task: mini-kappa calibration with a ball tipped pin,
saving every centring image in the task's data folder.

Runs the same routine as the KappaCalibration beamline action. Output in
<data folder>/<prefix>_<run>/:
    kappa_<K>_kappaPhi_<P>_zoom_<Z>_<round>/snapshot_<omega>.png
    detections.txt       ball position found in each image
    results.txt          centred translations per step
    positions.json       all centring motor positions per step
    kappa_calibration.json   fitted axes and samples
"""

import json
import logging
import math
import time
from pathlib import Path

from PIL import Image
from pydantic import BaseModel, ConfigDict, Field

from mxcubecore import HardwareRepository as HWR
from mxcubecore.HardwareObjects.KappaCalibration import (
    CalibrationPlots,
    KappaCalibrationParams,
    run_calibration,
)
from mxcubecore.model.common import (
    CommonCollectionParamters,
    LegacyParameters,
    PathParameters,
    StandardCollectionParameters,
)
from mxcubecore.model.data_publisher import collection_key
from mxcubecore.model.queue_model_objects import DataCollection
from mxcubecore.queue_entry.base_queue_entry import (
    BaseQueueEntry,
    QueueExecutionException,
    TaskPrerequisite,
)
from mxcubecore.utils import kappa_geometry as kgeo
from mxcubecore.utils.kappa_geometry import CalibrationRejected

__credits__ = ["MXCuBE collaboration"]
__license__ = "LGPLv3+"
__category__ = "General"

log = logging.getLogger("HWR")


class KappaCalibrationUserCollectionParameters(KappaCalibrationParams):
    save_images: bool = Field(True, description="save every centring image")

    model_config = ConfigDict(extra="ignore")


class KappaCalibrationTaskParameters(BaseModel):
    path_parameters: PathParameters
    common_parameters: CommonCollectionParamters
    collection_parameters: StandardCollectionParameters
    user_collection_parameters: KappaCalibrationUserCollectionParameters
    legacy_parameters: LegacyParameters

    @staticmethod
    def update_dependent_fields(field_data):
        return {}


class KappaCalibrationQueueModel(DataCollection):
    pass


class KappaCalibrationQueueEntry(BaseQueueEntry):
    """Kappa calibration, images and results saved in the data folder."""

    QMO = KappaCalibrationQueueModel
    DATA_MODEL = KappaCalibrationTaskParameters
    NAME = "KappaCalibration"
    REQUIRES = [TaskPrerequisite.NO_SHAPE]

    def execute(self):
        super().execute()
        model = self.get_data_model()
        params = model.task_data.user_collection_parameters
        pt = model.acquisitions[0].path_template
        key = collection_key(pt.directory, pt.get_prefix(), pt.run_number)
        out = Path(pt.directory) / f"{pt.get_prefix()}_{pt.run_number}"
        writer = CalibrationWriter(out, save_images=params.save_images)
        plots = CalibrationPlots(prefix=f"kappa_calibration:{key}", collection=key)
        try:
            result, geometry = run_calibration(
                params, plots, step_hook=writer.step, image_cb=writer.image
            )
        except CalibrationRejected as ex:
            writer.finish(ex.geometry, str(ex))
            raise QueueExecutionException(str(ex), self) from ex
        writer.finish(geometry, result)


class CalibrationWriter:
    """Writes the images, detections and results of a calibration.

    Args:
        directory: output directory (created).
        save_images: write the images (else only the text files).
        read_positions: returns role -> position of all motors; default
            the sample view centring motors and the zoom.
    """

    def __init__(self, directory, save_images=True, read_positions=None):
        self.directory = Path(directory)
        self.save_images = save_images
        self.read_positions = read_positions or _beamline_positions
        self.samples = []
        self.steps = []
        self.directory.mkdir(parents=True, exist_ok=True)
        (self.directory / "detections.txt").write_text(
            "# image omega x y (px, nan: not found)\n"
        )
        (self.directory / "results.txt").write_text(
            "# step kappa phi sampx sampy phiy (mm) correction_error (um)\n"
        )

    def image(self, kappa, phi, zoom, rnd, image, omega, point):
        """Save one centring image (image_cb of calibrate_kappa).

        Args:
            kappa, phi: step angles [deg].
            zoom: zoom level (None: current).
            rnd: centring round at this zoom (from 1).
            image: RGB array.
            omega: omega of the image [deg].
            point: ball position (x, y) [px] or None.
        """
        folder = f"kappa_{kappa:.0f}_kappaPhi_{phi:.0f}_zoom_{zoom}_{rnd}"
        name = _free_name(
            self.directory / folder, f"snapshot_{round(omega) % 360:03d}", ".png"
        )
        if self.save_images:
            name.parent.mkdir(parents=True, exist_ok=True)
            Image.fromarray(image).save(name)
        x, y = point if point is not None else (math.nan, math.nan)
        with (self.directory / "detections.txt").open("a") as f:
            rel = name.relative_to(self.directory)
            f.write(f"{rel} {omega:.3f} {x:.1f} {y:.1f}\n")

    def step(self, i, kappa, phi, t, predicted, error):
        """Record one centred step (step_hook of run_calibration).

        Args:
            i: step index.
            kappa, phi: angles [deg].
            t: centred (phiy, sampx, sampy) [mm].
            predicted: predicted (phiy, sampx, sampy) [mm] or None.
            error: correction error [um] or None.
        """
        self.samples.append((kappa, phi, t))
        self.steps.append(
            {
                "step": i + 1,
                "time": time.strftime("%Y-%m-%d %H:%M:%S"),
                "kappa": kappa,
                "phi": phi,
                "positions": self.read_positions(),
                "predicted": None
                if predicted is None
                else dict(zip(kgeo.MOTOR_ROLES, map(float, predicted), strict=True)),
                "correction_error_um": error,
            }
        )
        # Rewritten each step: a stopped run keeps its steps
        (self.directory / "positions.json").write_text(json.dumps(self.steps, indent=2))
        err = "nan" if error is None else f"{error:.1f}"
        with (self.directory / "results.txt").open("a") as f:
            f.write(
                f"{i + 1} {kappa:.1f} {phi:.1f} {t[1]:.4f} {t[2]:.4f} "
                f"{t[0]:.4f} {err}\n"
            )

    def finish(self, geometry, summary):
        """Write the fitted calibration and the summary.

        Args:
            geometry: KappaGeometry (also when rejected).
            summary: result or rejection message.
        """
        try:
            kgeo.save_calibration(
                self.directory / "kappa_calibration.json", geometry, self.samples
            )
        except Exception:
            log.exception("Could not write the kappa calibration")
        with (self.directory / "results.txt").open("a") as f:
            f.write(f"# {summary}\n")
        log.info("Kappa calibration results in %s", self.directory)


def _beamline_positions():
    """Returns:
    role -> position of the sample view centring motors, and zoom.
    """
    positions = {}
    motors = getattr(HWR.beamline.sample_view, "centring_motors", {}) or {}
    for role, cmotor in motors.items():
        try:
            positions[role] = float(cmotor.motor.get_value())
        except (TypeError, ValueError, AttributeError):
            positions[role] = None
    zoom = getattr(HWR.beamline.diffractometer, "zoom", None)
    if zoom is not None:
        value = zoom.get_value()
        positions["zoom"] = getattr(value, "name", value)
    return positions


def _free_name(folder, stem, suffix):
    """Returns:
    folder/stem+suffix, or with _1, _2... if it exists.
    """
    path = folder / f"{stem}{suffix}"
    n = 0
    while path.exists():
        n += 1
        path = folder / f"{stem}_{n}{suffix}"
    return path
