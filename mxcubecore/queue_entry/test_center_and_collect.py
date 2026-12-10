"""TestCenterAndCollect: simple X-ray centring followed by a data collection.

1. Mesh scan of the grid drawn in the sample view; the cell with the most
   hits gives the crystal position seen from the front.
2. Rotate omega by 90 degrees and scan a line through that cell, across the
   rotation axis, with the step and number of points of the grid in that
   direction; the point with the most hits gives the depth.
3. Collect a data set (1800 images of 0.1 degree, 180 degrees) on that point.

The hits come from the online processing published on the data publisher
(mxstreamwatch: source ``<stream_appendix_source>:<collection key>``), or, with
``simulate``, are made up: nothing is exposed, but the motors move.

The line and the best point are added to the sample view; the line scan
results are shown on the line as beam sized rectangles.
"""

import copy
import logging
import math
import random
import time

import gevent
from pydantic import BaseModel, ConfigDict, Field, model_validator

from mxcubecore import HardwareRepository as HWR
from mxcubecore.model import queue_model_objects as qmo
from mxcubecore.model.common import (
    CommonCollectionParamters,
    LegacyParameters,
    PathParameters,
    StandardCollectionParameters,
)
from mxcubecore.model.data_publisher import (
    PlotDim,
    collection_key,
    mesh_lines,
    mesh_position,
)
from mxcubecore.model.queue_model_enumerables import EXPERIMENT_TYPE
from mxcubecore.queue_entry.base_queue_entry import (
    BaseQueueEntry,
    QueueExecutionException,
    TaskPrerequisite,
)
from mxcubecore.queue_entry.data_collection import DataCollectionQueueEntry
from mxcubecore.queue_entry.test_collection import publish

__credits__ = ["MXCuBE collaboration"]
__license__ = "LGPLv3+"
__category__ = "General"

log = logging.getLogger("user_level_log")

# Time to wait for the last online processing results after a scan
RESULTS_TIMEOUT = 30.0
# Motor moves: time to reach the target, and how close (mm or degree)
MOVE_TIMEOUT = 60.0
MOVE_TOLERANCE = 0.002
# Oscillation (degree) per image of the scans and the data set: the mesh is
# still images (the diffractometer gets the oscillation of all the images)
MESH_OSC_RANGE = 0.0
LINE_OSC_RANGE = 0.1
DATA_SET_IMAGES = 1800
DATA_SET_OSC_RANGE = 0.1


class TestCenterAndCollectUserCollectionParameters(BaseModel):
    simulate: bool = Field(
        False,
        title="Simulate",
        description="Made up hits, nothing exposed (the motors still move)",
    )
    scan_exp_time: float = Field(
        0.01,
        gt=0,
        lt=10,
        title="Mesh and line exposure time",
        json_schema_extra={"unit": "s"},
    )
    exp_time: float = Field(
        0.01,
        gt=0,
        lt=10,
        title="Data collection exposure time",
        json_schema_extra={"unit": "s"},
    )

    model_config = ConfigDict(extra="ignore")


class TestCenterAndCollectTaskParameters(BaseModel):
    path_parameters: PathParameters
    common_parameters: CommonCollectionParamters
    collection_parameters: StandardCollectionParameters
    user_collection_parameters: TestCenterAndCollectUserCollectionParameters
    legacy_parameters: LegacyParameters

    @staticmethod
    def update_dependent_fields(field_data):
        return {}

    @model_validator(mode="after")
    def _data_set_images(self):
        """The task's images are the ones of the final data set."""
        self.collection_parameters.num_images = DATA_SET_IMAGES
        self.collection_parameters.osc_range = DATA_SET_OSC_RANGE
        return self


class TestCenterAndCollectQueueModel(qmo.DataCollection):
    pass


class TestCenterAndCollectQueueEntry(BaseQueueEntry):
    """Mesh, 90 degree line scan, then a data collection on the best point."""

    QMO = TestCenterAndCollectQueueModel
    DATA_MODEL = TestCenterAndCollectTaskParameters
    NAME = "TestCenterAndCollect"
    REQUIRES = [TaskPrerequisite.GRID]

    def execute(self):
        super().execute()
        model = self.get_data_model()
        params = model.task_data.user_collection_parameters
        grid = HWR.beamline.sample_view.get_shape(model.shape)
        if grid is None or grid.num_cols < 1 or grid.num_rows < 1:
            msg = f"TestCenterAndCollect: no grid {model.shape!r}"
            raise QueueExecutionException(msg, self)
        mode = "simulated" if params.simulate else "real"
        log.info("X-ray centring (%s) on %s", mode, grid.name)

        # 1. Mesh scan
        self._status("Mesh scan")
        mesh = self._mesh_collection(grid)
        mesh_data = self._run(mesh, simulate=_fake_mesh if params.simulate else None)
        col, row, hits = best_mesh_cell(mesh_data)
        log.info("Mesh: most hits (%.0f) in column %d, row %d", hits, col, row)

        # 2. Rotate 90 degrees, line through the best cell across the axis
        self._status("Line scan")
        cell = self._cell_position(grid, col - 1, row - 1)
        cell["omega"] = cell["omega"] + 90
        _move(cell)
        line = self._make_line(grid)
        line_dc = self._line_collection(line)
        line_data = self._run(line_dc, simulate=_fake_line if params.simulate else None)
        n_points = line_dc.acquisitions[0].acquisition_parameters.num_images
        index, hits = best_line_point(line_data)
        log.info("Line: most hits (%.0f) at point %d of %d", hits, index, n_points)

        # 3. Data set on the best point of the line
        p1, p2 = (HWR.beamline.sample_view.get_shape(ref).mpos() for ref in line.refs)
        t = (index - 1) / (n_points - 1) if n_points > 1 else 0.5
        best = interpolate_position(p1, p2, t)
        _move(best)
        point = self._add_point(best)
        self._status("Collecting")
        data_set = self._data_set_collection(point, best)
        self._run(data_set, simulate=_fake_data_set if params.simulate else None)
        self._status("Done")

    # -- collections -----------------------------------------------------------

    def _new_collection(self, prefix, acquisition_type, n_images, exp_time, osc=None):
        """Data collection model in the task's directory and run number; osc
        None keeps the default oscillation of the acquisition type."""
        model = self.get_data_model()
        task = model.task_data
        dc = qmo.DataCollection()
        acq = dc.acquisitions[0]
        acq.acquisition_parameters = HWR.beamline.get_default_acquisition_parameters(
            acquisition_type
        )
        ap = acq.acquisition_parameters
        cp = task.collection_parameters
        ap.num_images = n_images
        ap.first_image = 1
        ap.exp_time = exp_time
        if osc is not None:
            ap.osc_range = osc
        # energy, transmission and resolution: where the beamline is now
        ap.energy = _current(HWR.beamline.energy, cp.energy)
        ap.transmission = _current(HWR.beamline.transmission, cp.transmission)
        ap.resolution = _current(HWR.beamline.resolution, cp.resolution)
        ap.shutterless = cp.shutterless
        # no crystal snapshots or video: as fast as possible
        ap.take_snapshots = False
        ap.take_video = False
        pt = copy.deepcopy(model.acquisitions[0].path_template)
        if prefix:
            pt.base_prefix = f"{prefix}_{pt.base_prefix}"
        pt.start_num = 1
        pt.num_files = n_images
        acq.path_template = pt
        dc.processing_parameters = copy.deepcopy(model.processing_parameters)
        dc.set_requires_centring(False)
        dc.center_before_collect = False
        dc.run_offline_processing = False
        dc._parent = model.get_parent()  # noqa: SLF001, for the sample node
        dc.lims_group_id = getattr(model.get_parent(), "lims_group_id", None)
        return dc

    def _mesh_collection(self, grid):
        params = self.get_data_model().task_data.user_collection_parameters
        n_images = grid.num_cols * grid.num_rows
        dc = self._new_collection(
            "mesh", "mesh", n_images, params.scan_exp_time, MESH_OSC_RANGE
        )
        ap = dc.acquisitions[0].acquisition_parameters
        # mm between the centres of the first and last cells (the grid's
        # width and height are not in mm)
        ap.mesh_range = mesh_range_mm(grid)
        if ap.mesh_center == "top-left":
            # the raster starts on the centre of the first cell
            ap.centred_position = qmo.CentredPosition(self._cell_position(grid, 0, 0))
        else:
            ap.centred_position = grid.get_centred_positions()[-1]
        ap.osc_start = ap.centred_position.omega
        ap.num_lines = grid.get_num_lines()
        ap.mesh_steps = ap.num_lines
        dc.set_experiment_type(EXPERIMENT_TYPE.MESH)
        dc.shape = grid.id
        dc.grid = grid
        return dc

    def _line_collection(self, line):
        params = self.get_data_model().task_data.user_collection_parameters
        n_points = line.num_points
        dc = self._new_collection(
            "line", "default", n_points, params.scan_exp_time, LINE_OSC_RANGE
        )
        acq2 = qmo.Acquisition()
        acq2.acquisition_parameters = copy.deepcopy(
            dc.acquisitions[0].acquisition_parameters
        )
        acq2.path_template = dc.acquisitions[0].path_template
        dc.acquisitions.append(acq2)
        sample_view = HWR.beamline.sample_view
        for acq, ref in zip(dc.acquisitions, line.refs, strict=True):
            acq.acquisition_parameters.centred_position = sample_view.get_shape(
                ref
            ).get_centred_position()
        dc.acquisitions[0].acquisition_parameters.osc_start = dc.acquisitions[
            0
        ].acquisition_parameters.centred_position.omega
        dc.set_experiment_type(EXPERIMENT_TYPE.HELICAL)
        dc.shape = line.id
        return dc

    def _data_set_collection(self, point, position):
        params = self.get_data_model().task_data.user_collection_parameters
        dc = self._new_collection(
            "", "default", DATA_SET_IMAGES, params.exp_time, DATA_SET_OSC_RANGE
        )
        ap = dc.acquisitions[0].acquisition_parameters
        ap.centred_position = point.get_centred_position()
        ap.osc_start = position["omega"]
        dc.shape = point.id
        return dc

    def _run(self, dc, simulate=None):
        """Run the collection dc, or simulate(dc, source_id) to fake it, and
        return its online processing results {x, y, z}."""
        pt = dc.acquisitions[0].path_template
        key = collection_key(pt.directory, pt.get_prefix(), pt.run_number)
        if simulate is not None:
            source_id = f"simulated:{key}"
            simulate(dc, source_id, key)
            return _get_data(source_id)
        entry = DataCollectionQueueEntry(
            self.get_view(), dc, view_set_queue_entry=False
        )
        entry.collect_dc(dc, self.get_view())
        prefix = HWR.beamline.collect.get_property("stream_appendix_source", "online")
        return _wait_for_results(
            f"{prefix}:{key}", dc.acquisitions[0].acquisition_parameters.num_images
        )

    # -- geometry --------------------------------------------------------------

    def _cell_position(self, grid, col, row):
        """Motor positions of the centre of grid cell (col, row), from 0."""
        top_left = grid.get_centred_positions()[0]
        _move(top_left.as_dict())
        dx_mm, dy_mm = cell_offset_mm(grid, col, row)
        return self._screen_offset_position(dx_mm, dy_mm)

    @staticmethod
    def _screen_offset_position(dx_mm, dy_mm):
        """Motor positions bringing the point (dx_mm, dy_mm) away from the
        beam on screen to the beam."""
        x, y = _screen_offset(dx_mm, dy_mm)
        return HWR.beamline.sample_view.get_centred_point_from_coord(
            x, y, return_by_names=True
        )

    def _make_line(self, grid):
        """Line through the beam across the rotation axis, with the points and
        step of the grid in that direction, added to the sample view."""
        sample_view = HWR.beamline.sample_view
        n_points, step_mm, axis = line_layout(
            grid, getattr(sample_view, "chi_angle", 0) or 0
        )
        half = (n_points - 1) / 2 * step_mm
        ends = (
            [(-half, 0.0), (half, 0.0)] if axis == "x" else [(0.0, -half), (0.0, half)]
        )
        points = []
        for dx_mm, dy_mm in ends:
            mpos = self._screen_offset_position(dx_mm, dy_mm)
            points.append(
                sample_view.add_shape_from_mpos(
                    [mpos], _screen_offset(dx_mm, dy_mm), "P"
                )
            )
        line = sample_view.add_shape_from_refs([p.id for p in points], "L")
        line.num_points = n_points
        sample_view.emit("shapesChanged")
        return line

    def _add_point(self, position):
        sample_view = HWR.beamline.sample_view
        point = sample_view.add_shape_from_mpos([position], _screen_offset(0, 0), "P")
        sample_view.emit("shapesChanged")
        return point

    def _status(self, text):
        try:
            self.get_view().setText(1, text)
        except AttributeError:
            pass


# -- helpers (no hardware) -----------------------------------------------------


def best_mesh_cell(data):
    """(column, row, value), from 1, of the cell with the highest value."""
    xs, ys, zs = data.get("x") or [], data.get("y") or [], data.get("z") or []
    if not zs:
        msg = "No mesh results"
        raise ValueError(msg)
    i = max(range(len(zs)), key=zs.__getitem__)
    return round(xs[i]), round(ys[i]), zs[i]


def best_line_point(data):
    """(point, value), point from 1, of the line point with the highest value."""
    xs, ys = data.get("x") or [], data.get("y") or []
    if not ys:
        msg = "No line scan results"
        raise ValueError(msg)
    i = max(range(len(ys)), key=ys.__getitem__)
    return round(xs[i]), ys[i]


def interpolate_position(p1, p2, t):
    """Motor positions at fraction t from p1 to p2 (motors set in both)."""
    return {
        name: p1[name] + (p2[name] - p1[name]) * t
        for name in p1
        if p1[name] is not None and p2.get(name) is not None
    }


def cell_pitch_mm(grid):
    """(horizontal, vertical) distance in mm between the centres of adjacent
    cells: the cell size plus the space between cells, both in micrometre (the
    beam size when the grid was drawn)."""
    return (
        (grid.cell_width + max(grid.cell_h_space, 0)) / 1000,
        (grid.cell_height + max(grid.cell_v_space, 0)) / 1000,
    )


def mesh_range_mm(grid):
    """Mesh range for the diffractometer: mm between the centres of the
    first and last cells, horizontally and vertically on screen."""
    pitch_x, pitch_y = cell_pitch_mm(grid)
    return {
        "horizontal_range": (grid.num_cols - 1) * pitch_x,
        "vertical_range": (grid.num_rows - 1) * pitch_y,
    }


def cell_offset_mm(grid, col, row):
    """Offset in mm on screen of the centre of cell (col, row), from 0, from
    the top left corner of the grid."""
    pitch_x, pitch_y = cell_pitch_mm(grid)
    return (col + 0.5) * pitch_x, (row + 0.5) * pitch_y


def line_layout(grid, chi_angle=0):
    """(points, step in mm, screen axis) of a line across the rotation axis.

    The rotation axis is horizontal on screen, or vertical when chi_angle is
    set (as in SampleView.get_centred_point_from_coord); the line takes the
    number of cells and the cell size of the grid across it.
    """
    pitch_x, pitch_y = cell_pitch_mm(grid)
    if chi_angle:
        return grid.num_cols, pitch_x, "x"
    return grid.num_rows, pitch_y, "y"


def _screen_offset(dx_mm, dy_mm):
    """Screen position of the point (dx_mm, dy_mm) from the beam."""
    beam_x, beam_y = HWR.beamline.beam.get_beam_position_on_screen()
    ppm_x, ppm_y = HWR.beamline.diffractometer.get_pixels_per_mm()
    return beam_x + dx_mm * ppm_x, beam_y + dy_mm * ppm_y


def _move(position, timeout=MOVE_TIMEOUT):
    """Move the motors to position and wait until they read back there; the
    geometry is calculated from the read back positions."""
    target = {name: value for name, value in position.items() if value is not None}
    diffractometer = HWR.beamline.diffractometer
    diffractometer.set_value_motors(target)
    deadline = time.monotonic() + timeout
    while True:
        current = diffractometer.get_value_motors(list(target))
        if all(
            current.get(name) is None or abs(current[name] - value) <= MOVE_TOLERANCE
            for name, value in target.items()
        ):
            return
        if time.monotonic() > deadline:
            msg = f"Motors did not reach {target}, at {current}"
            raise TimeoutError(msg)
        gevent.sleep(0.05)


def _current(hardware_object, default):
    """Current value of a beamline hardware object, or default without one."""
    if hardware_object is None:
        return default
    value = hardware_object.get_value()
    return default if value is None else value


def _get_data(source_id):
    try:
        return HWR.beamline.data_publisher.get_data(source_id)
    except Exception:  # noqa: BLE001
        return {}


def _wait_for_results(source_id, n_images):
    """Results of the online processing of a collection, once complete or
    RESULTS_TIMEOUT s after the end of the collection."""
    dp = HWR.beamline.data_publisher
    if dp is None:
        msg = "No data publisher, can not read the online processing results"
        raise RuntimeError(msg)
    deadline = time.monotonic() + RESULTS_TIMEOUT
    data = {}
    while time.monotonic() < deadline:
        desc = dp.get_description(source_id)
        data = _get_data(source_id) if desc else {}
        done = desc and not desc[0].get("running", True)
        if done or len(data.get("x") or []) >= n_images:
            break
        gevent.sleep(0.5)
    if not data.get("x"):
        msg = (
            f"No online processing results for {source_id} after "
            f"{RESULTS_TIMEOUT:.0f} s: is mxstreamwatch running and receiving "
            "the detector stream?"
        )
        raise RuntimeError(msg)
    if len(data["x"]) < n_images:
        log.warning(
            "Online processing: %d of %d images for %s",
            len(data["x"]),
            n_images,
            source_id,
        )
    return data


# -- simulation ----------------------------------------------------------------


def _fake_mesh(dc, source_id, key):
    """Hits per cell, peaking on a random cell, published in scan order."""
    grid = dc.grid
    cols, rows = grid.num_cols, grid.num_rows
    ap = dc.acquisitions[0].acquisition_parameters
    lines = mesh_lines(getattr(HWR.beamline.diffractometer, "head_orientation", None))
    u0, v0 = random.uniform(0.2, 0.8), random.uniform(0.2, 0.8)  # noqa: S311
    publish(
        "register",
        source_id,
        "Centring mesh: hits per position",
        collection=key,
        axis_labels=["column", "row", "hits"],
        data_dim=PlotDim.TWO_D,
        meta={"columns": cols, "rows": rows, "shape": grid.id},
    )
    publish("start", source_id)
    try:
        for image in range(cols * rows):
            gevent.sleep(ap.exp_time)
            col, row = mesh_position(image, cols, rows=rows, lines=lines)
            u, v = col / max(cols - 1, 1), row / max(rows - 1, 1)
            hits = _peak(math.hypot(u - u0, v - v0), 0.15)
            publish("pub", source_id, {"x": col + 1, "y": row + 1, "z": hits})
    finally:
        publish("stop", source_id)


def _fake_line(dc, source_id, key):
    """Hits per point of the line, peaking on a random point."""
    ap = dc.acquisitions[0].acquisition_parameters
    n_points = ap.num_images
    t0 = random.uniform(0.25, 0.75)  # noqa: S311
    publish(
        "register",
        source_id,
        "Centring line: hits per point",
        collection=key,
        axis_labels=["point", "hits"],
        meta={"shape": dc.shape, "points": n_points},
    )
    publish("start", source_id)
    try:
        for i in range(n_points):
            gevent.sleep(ap.exp_time)
            t = i / max(n_points - 1, 1)
            publish("pub", source_id, {"x": i + 1, "y": _peak(t - t0, 0.12)})
    finally:
        publish("stop", source_id)


def _fake_data_set(dc, source_id, key):
    """Hits per image of the data set."""
    ap = dc.acquisitions[0].acquisition_parameters
    publish(
        "register",
        source_id,
        "Hits per image",
        collection=key,
        axis_labels=["image", "hits"],
    )
    publish("start", source_id)
    try:
        for image in range(ap.num_images):
            gevent.sleep(ap.exp_time)
            hits = 250 + 80 * math.sin(image / 40) + random.uniform(0, 40)  # noqa: S311
            publish("pub", source_id, {"x": image + 1, "y": hits})
    finally:
        publish("stop", source_id)


def _peak(distance, width):
    """Made up hits at a distance from the crystal centre."""
    return 20 + 300 * math.exp(-((distance / width) ** 2)) + random.uniform(0, 30)  # noqa: S311
