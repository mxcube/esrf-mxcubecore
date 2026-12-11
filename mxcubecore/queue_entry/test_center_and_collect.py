"""TestCenterAndCollect: simple X-ray centring followed by a data collection.

1. Mesh scan of the grid drawn in the sample view; the cell with the most
   hits gives the crystal position seen from the front. Added from the
   sample list, without a grid, the grid is made from the loop tip (the
   point saved by the centring after the mount): TIP_MESH_LENGTH along the
   sample from the tip, TIP_MESH_MARGIN beyond it and TIP_MESH_WIDTH across,
   in beam sized cells.
2. Rotate omega by 90 degrees, centred on that cell, and scan a finer mesh of
   beam sized cells, FINE_MESH_HALF_SIZE beam sizes in each direction from
   it; the cell with the most hits gives the crystal position seen from the
   side.
3. Collect a data set (1800 images of 0.1 degree, 180 degrees) on that cell.

The hits come from the online processing published on the data publisher
(mxstreamwatch: source ``<stream_appendix_source>:<collection key>``), or, with
``simulate``, are made up: nothing is exposed, but the motors move.

The fine mesh grid and the best point are added to the sample view; both
meshes show their results on their grid.
"""

import copy
import json
import logging
import math
import os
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
DATA_SET_IMAGES = 1800
DATA_SET_OSC_RANGE = 0.1
# Time for the detector to finish saving after a fast mesh scan
DETECTOR_TIMEOUT = 60.0
# The fine mesh extends this many beam sizes in each direction from the best
# cell of the first mesh: 2 * FINE_MESH_HALF_SIZE + 1 cells a side
FINE_MESH_HALF_SIZE = 5
# Grid made from the loop tip (task added from the sample list): mm along the
# sample from the tip, beyond the tip (the other way), and across
TIP_MESH_LENGTH = 0.2
TIP_MESH_MARGIN = 0.05
TIP_MESH_WIDTH = 0.1
# Screen direction from the loop tip along the sample (towards the pin), by
# goniometer head orientation: on a vertical goniometer the sample points
# upwards, the tip on top, so the sample runs down from it
TIP_MESH_TOWARDS = {"vertical": "down", "horizontal": "right"}


class TestCenterAndCollectUserCollectionParameters(BaseModel):
    simulate: bool = Field(
        False,
        title="Simulate",
        description="Made up hits, nothing exposed (the motors still move)",
    )
    fast_mesh: bool = Field(
        True,
        title="Fast mesh",
        description=(
            "Meshes straight on the diffractometer and detector: no LIMS"
            " record, snapshots or autoprocessing for them"
        ),
    )
    scan_exp_time: float = Field(
        0.01,
        gt=0,
        lt=10,
        title="Mesh exposure time",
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
    """Mesh, 90 degree finer mesh, then a data collection on the best cell."""

    QMO = TestCenterAndCollectQueueModel
    DATA_MODEL = TestCenterAndCollectTaskParameters
    NAME = "TestCenterAndCollect"
    REQUIRES = [TaskPrerequisite.GRID, TaskPrerequisite.SAMPLE_LIST]

    def execute(self):
        super().execute()
        self._diagnostics = {}
        try:
            self._centre_and_collect()
        except Exception as error:
            # what was gathered so far, next to the task's images
            pt = self.get_data_model().acquisitions[0].path_template
            self._diagnostics["error"] = f"{type(error).__name__}: {error}"
            _write_diagnostics(pt, self._diagnostics)
            raise

    def _centre_and_collect(self):
        model = self.get_data_model()
        params = model.task_data.user_collection_parameters
        started = time.monotonic()
        self._diagnostics = diag = _setup_diagnostics(params)
        grid = HWR.beamline.sample_view.get_shape(model.shape)
        if grid is None or getattr(grid, "t", "") != "G":
            # added from the sample list: grid from the loop tip
            grid = self._grid_from_tip()
            model.shape = grid.id
        diag["grid_source"] = diag.get("grid_source", "drawn")
        if grid.num_cols < 1 or grid.num_rows < 1:
            msg = f"TestCenterAndCollect: empty grid {grid.name}"
            raise QueueExecutionException(msg, self)
        mode = "simulated" if params.simulate else "real"
        log.info("X-ray centring (%s) on %s", mode, grid.name)

        # 1. Mesh scan
        self._status("Mesh scan")
        mesh = self._mesh_collection(grid)
        mesh_data = self._run(
            mesh,
            simulate=_fake_mesh if params.simulate else None,
            fast=params.fast_mesh,
        )
        col, row, hits = best_mesh_cell(mesh_data)
        log.info("Mesh: most hits (%.0f) in column %d, row %d", hits, col, row)
        diag["mesh"] = _mesh_diagnostics(grid, mesh, mesh_data, col, row, hits)
        diag["mesh"]["seconds"] = round(time.monotonic() - started, 1)
        _write_diagnostics(mesh.acquisitions[0].path_template, diag)
        step = time.monotonic()

        # 2. Rotate 90 degrees on the best cell, finer mesh around it
        self._status("Fine mesh scan")
        cell = self._cell_position(grid, col - 1, row - 1)
        cell["omega"] = rotated_omega(cell["omega"], _omega_limits())
        _move(cell)
        fine = self._make_fine_grid(grid)
        fine_dc = self._mesh_collection(fine, "fine_mesh")
        fine_data = self._run(
            fine_dc,
            simulate=_fake_mesh if params.simulate else None,
            fast=params.fast_mesh,
        )
        col, row, hits = best_mesh_cell(fine_data)
        log.info("Fine mesh: most hits (%.0f) in column %d, row %d", hits, col, row)
        diag["rotated_to"] = _plain(cell)
        diag["fine_mesh"] = _mesh_diagnostics(fine, fine_dc, fine_data, col, row, hits)
        diag["fine_mesh"]["seconds"] = round(time.monotonic() - step, 1)
        _write_diagnostics(fine_dc.acquisitions[0].path_template, diag)
        step = time.monotonic()

        # 3. Data set on the best cell of the fine mesh
        best = self._cell_position(fine, col - 1, row - 1)
        _move(best)
        point = self._add_point(best)
        self._status("Collecting")
        data_set = self._data_set_collection(point, best)
        diag["data_set"] = {
            "point": point.name,
            "position": _plain(best),
            "osc_start": data_set.acquisitions[0].acquisition_parameters.osc_start,
            "centring_seconds": round(time.monotonic() - step, 1),
        }
        # written to the data set's metadata.json (ICAT LIMS), section
        # "diagnostics"
        data_set.diagnostics = _plain(diag)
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
        # set by a queue entry on its model; the fast mesh has no entry
        dc.lims_session_id = model.lims_session_id
        return dc

    def _mesh_collection(self, grid, prefix="mesh"):
        params = self.get_data_model().task_data.user_collection_parameters
        n_images = grid.num_cols * grid.num_rows
        dc = self._new_collection(
            prefix, "mesh", n_images, params.scan_exp_time, MESH_OSC_RANGE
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

    def _run(self, dc, simulate=None, fast=False):
        """Run the collection dc, or simulate(dc, source_id) to fake it, and
        return its online processing results {x, y, z}. fast: a mesh run
        directly on the hardware (see _fast_mesh) when the collect object
        allows it."""
        pt = dc.acquisitions[0].path_template
        key = collection_key(pt.directory, pt.get_prefix(), pt.run_number)
        if simulate is not None:
            source_id = f"simulated:{key}"
            simulate(dc, source_id, key)
            return _get_data(source_id)
        if fast and not _can_fast_mesh(HWR.beamline.collect):
            log.warning("Fast mesh not possible here, using a standard mesh")
            fast = False
        if fast:
            self._fast_mesh(dc)
        else:
            entry = DataCollectionQueueEntry(
                self.get_view(), dc, view_set_queue_entry=False
            )
            entry.collect_dc(dc, self.get_view())
        prefix = HWR.beamline.collect.get_property("stream_appendix_source", "online")
        return _wait_for_results(
            f"{prefix}:{key}", dc.acquisitions[0].acquisition_parameters.num_images
        )

    def _fast_mesh(self, dc):
        """Mesh scan of dc driven directly on the collect object, as the SSX
        collections do: no LIMS record, snapshots, input files or
        autoprocessing, and the diffractometer stays in the data collection
        phase between scans. The images are saved and streamed (with the
        stream appendix, for the online processing) as in a standard mesh.
        """
        collect = HWR.beamline.collect
        detector = HWR.beamline.detector
        acq = dc.acquisitions[0]
        ap = acq.acquisition_parameters
        pt = acq.path_template
        params = qmo.to_collect_dict(
            dc, self.get_data_model().get_sample_node(), ap.centred_position
        )[0]
        n_images = ap.num_images
        start = ap.osc_start
        end = start + ap.osc_range * n_images
        # the diffractometer gets the time of the whole mesh
        total_time = (ap.exp_time + detector.get_deadtime()) * n_images
        image_file = os.path.join(
            pt.directory,
            f"{pt.get_prefix()}_{pt.run_number}_0001."
            f"{collect.bl_config.detector_fileext}",
        )
        log.info("Fast mesh %s: %d images", pt.get_prefix(), n_images)

        collect.create_directories(pt.directory, pt.process_directory)
        collect.set_helical(False)
        collect.set_fast_characterisation(False)
        collect.set_mesh_scan_parameters(
            ap.num_lines, n_images, ap.centred_position, ap.mesh_range
        )
        collect.set_mesh(True)
        try:
            collect.set_stream_appendix(params, num_images=n_images)
            collect.do_prepare_oscillation(start, end, total_time)
            collect.open_safety_shutter()
            try:
                HWR.beamline.beam.wait_for_beam()
            except AttributeError:
                pass
            collect.prepare_acquisition(
                0, start, ap.osc_range, ap.exp_time, 1, n_images, ""
            )
            collect.set_detector_filenames(True, 1, start, image_file, True)
            collect.start_acquisition(ap.exp_time, 1, True, True)
            try:
                collect.oscil(start, end, total_time, n_images)
                detector.wait_ready(DETECTOR_TIMEOUT)
            except BaseException:
                detector.stop_acquisition()
                raise
        finally:
            # as after a standard collection: wait for the diffractometer,
            # close the fast shutter, back light back
            collect.data_collection_cleanup()
            collect.set_mesh(False)
            collect.clear_stream_appendix()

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

    def _make_fine_grid(self, grid):
        """Grid of beam sized cells centred on the beam, FINE_MESH_HALF_SIZE
        beam sizes in each direction."""
        beam_w, beam_h = HWR.beamline.beam.get_value()[:2]
        n_cells = 2 * FINE_MESH_HALF_SIZE + 1
        return self._make_grid(
            -n_cells * beam_w / 2,
            -n_cells * beam_h / 2,
            n_cells,
            n_cells,
            grid.cell_count_fun,
        )

    def _grid_from_tip(self):
        """Grid from the loop tip, TIP_MESH_LENGTH along the sample,
        TIP_MESH_MARGIN beyond the tip and TIP_MESH_WIDTH across, in beam
        sized cells: from the newest point of
        the sample view (the centring after the mount saves one on the tip),
        else from where the sample is."""
        sample_view = HWR.beamline.sample_view
        tip = _newest_point(sample_view)
        diag = getattr(self, "_diagnostics", {})
        diag["grid_source"] = "loop_tip"
        if tip is None:
            log.warning("No centred point on the loop tip, using the current position")
            diag["tip"] = {"point": None, "position": _plain(_positions())}
        else:
            log.info("Grid from the loop tip, %s", tip.name)
            _move(tip.mpos())
            diag["tip"] = {"point": tip.name, "position": _plain(tip.mpos())}
        head = getattr(HWR.beamline.diffractometer, "head_orientation", None)
        towards = TIP_MESH_TOWARDS.get(head or "horizontal", "right")
        left, top, width, height = tip_mesh_rect(
            TIP_MESH_LENGTH, TIP_MESH_WIDTH, towards, TIP_MESH_MARGIN
        )
        diag["tip"].update(
            {
                "towards": towards,
                "length_mm": TIP_MESH_LENGTH,
                "margin_mm": TIP_MESH_MARGIN,
                "width_mm": TIP_MESH_WIDTH,
                "rect_mm": [left, top, width, height],
            }
        )
        beam_w, beam_h = HWR.beamline.beam.get_value()[:2]
        cell_counting = getattr(
            HWR.beamline.get_default_acquisition_parameters("mesh"),
            "cell_counting",
            "zig-zag",
        )
        return self._make_grid(
            left,
            top,
            cells_to_cover(width, beam_w),
            cells_to_cover(height, beam_h),
            cell_counting,
        )

    def _make_grid(self, left_mm, top_mm, n_cols, n_rows, cell_count_fun):
        """Grid of n_cols x n_rows beam sized cells, its top left corner
        (left_mm, top_mm) from the beam on screen, added to the sample view as
        if drawn there (cell sizes in micrometre, screen sizes in pixels)."""
        sample_view = HWR.beamline.sample_view
        beam_w, beam_h = HWR.beamline.beam.get_value()[:2]
        width_mm, height_mm = n_cols * beam_w, n_rows * beam_h
        top_left = self._screen_offset_position(left_mm, top_mm)
        centre = self._screen_offset_position(
            left_mm + width_mm / 2, top_mm + height_mm / 2
        )
        grid = sample_view.add_shape_from_mpos(
            [top_left, centre], _screen_offset(left_mm, top_mm), "G"
        )
        ppm = HWR.beamline.diffractometer.get_pixels_per_mm()
        grid.update_from_dict(
            {
                "num_cols": n_cols,
                "num_rows": n_rows,
                "cell_width": beam_w * 1000,
                "cell_height": beam_h * 1000,
                "cell_h_space": 0,
                "cell_v_space": 0,
                "width": width_mm * ppm[0],
                "height": height_mm * ppm[1],
                "cell_count_fun": cell_count_fun,
                "pixels_per_mm": ppm,
                "beam_pos": HWR.beamline.beam.get_beam_position_on_screen(),
                "beam_width": beam_w,
                "beam_height": beam_h,
            }
        )
        sample_view.emit("shapesChanged")
        return grid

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


def reached(name, current, target, tolerance=MOVE_TOLERANCE):
    """Whether motor name at current is at target; omega modulo 360 degrees
    (the MD2 reads 89.99 when sent to 449.99)."""
    difference = current - target
    if name == "omega":
        difference = (difference + 180) % 360 - 180
    return abs(difference) <= tolerance


def rotated_omega(omega, limits=(None, None)):
    """omega + 90, or omega - 90 when that is out of the limits (low, high,
    None when not limited): either gives the view at a right angle."""
    low, high = limits
    for angle in (omega + 90, omega - 90):
        if (low is None or angle >= low) and (high is None or angle <= high):
            return angle
    return omega + 90


def tip_mesh_rect(length, width, towards, margin=0.0):
    """(left, top, width, height) in mm on screen, from the loop tip, of a
    mesh length along the sample (towards: "up", "down", "left" or "right"
    on screen from the tip), margin beyond the tip, and width across it,
    centred on the tip."""
    along = length + margin
    if towards in ("up", "down"):
        top = -length if towards == "up" else -margin
        return -width / 2, top, width, along
    if towards in ("left", "right"):
        left = -length if towards == "left" else -margin
        return left, -width / 2, along, width
    msg = f"Unknown direction {towards!r}"
    raise ValueError(msg)


def cells_to_cover(size, cell):
    """Number of cells of size cell to cover size (at least one)."""
    return max(1, math.ceil(size / cell - 1e-6))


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


def diagnostics_path(path_template):
    """File for the diagnostics of a collection, next to its images; not
    metadata.json, which the data set in the same directory writes."""
    return os.path.join(
        path_template.directory,
        f"{path_template.get_prefix()}_{path_template.run_number}_diagnostics.json",
    )


def _write_diagnostics(path_template, diag):
    """Write the diagnostics gathered so far next to a collection's images
    (at diagnostics_path); a failure is only logged."""
    path = diagnostics_path(path_template)
    try:
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "w") as f:
            json.dump(_plain(diag), f, indent=4)
        logging.getLogger("HWR").info("Wrote centring diagnostics to %s", path)
    except Exception:  # noqa: BLE001
        logging.getLogger("HWR").warning(
            "Could not write diagnostics to %s", path, exc_info=True
        )


def _plain(value):
    """value with JSON types only (for metadata.json), floats rounded."""
    if isinstance(value, dict):
        return {str(k): _plain(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_plain(v) for v in value]
    if isinstance(value, bool) or value is None or isinstance(value, (int, str)):
        return value
    if isinstance(value, float):
        return round(value, 6)
    try:
        return round(float(value), 6)
    except (TypeError, ValueError):
        return str(value)


def _positions():
    """Current motor positions of the sample view, {} without them."""
    try:
        return HWR.beamline.sample_view.get_positions()
    except Exception:  # noqa: BLE001
        return {}


def _setup_diagnostics(params):
    """Beamline and task settings, for metadata.json."""
    diag = {
        "task": "TestCenterAndCollect",
        "simulate": params.simulate,
        "fast_mesh": params.fast_mesh,
        "scan_exp_time": params.scan_exp_time,
        "exp_time": params.exp_time,
        "start_position": _positions(),
    }
    try:
        beam_w, beam_h = HWR.beamline.beam.get_value()[:2]
        diag["beam_size_mm"] = [beam_w, beam_h]
        diag["beam_position_px"] = HWR.beamline.beam.get_beam_position_on_screen()
    except Exception:  # noqa: BLE001
        log.debug("No beam size for the diagnostics", exc_info=True)
    diffractometer = HWR.beamline.diffractometer
    try:
        diag["pixels_per_mm"] = diffractometer.get_pixels_per_mm()
    except Exception:  # noqa: BLE001
        log.debug("No pixels per mm for the diagnostics", exc_info=True)
    diag["head_orientation"] = getattr(diffractometer, "head_orientation", None)
    diag["chi_angle"] = getattr(HWR.beamline.sample_view, "chi_angle", None)
    return diag


def _grid_diagnostics(grid):
    """Position and dimensions of a grid, for metadata.json."""
    cpos = grid.get_centred_positions()
    pitch_x, pitch_y = cell_pitch_mm(grid)
    return {
        "id": grid.id,
        "name": grid.name,
        "columns": grid.num_cols,
        "rows": grid.num_rows,
        "cell_um": [grid.cell_width, grid.cell_height],
        "cell_space_um": [grid.cell_h_space, grid.cell_v_space],
        "cell_pitch_mm": [pitch_x, pitch_y],
        "size_mm": [grid.num_cols * pitch_x, grid.num_rows * pitch_y],
        "cell_count_fun": grid.cell_count_fun,
        "screen_coord_px": list(grid.screen_coord or []),
        "top_left": cpos[0].as_dict(),
        "centre": cpos[-1].as_dict(),
    }


def _mesh_diagnostics(grid, dc, data, col, row, hits):
    """Grid, scan and best cell of a mesh, for metadata.json."""
    ap = dc.acquisitions[0].acquisition_parameters
    pt = dc.acquisitions[0].path_template
    return {
        "grid": _grid_diagnostics(grid),
        "prefix": pt.get_prefix(),
        "images": ap.num_images,
        "lines": ap.num_lines,
        "mesh_range_mm": ap.mesh_range,
        "osc_start": ap.osc_start,
        "osc_range": ap.osc_range,
        "exp_time": ap.exp_time,
        "first_cell_position": ap.centred_position.as_dict(),
        "results": len(data.get("x") or []),
        "best_cell": {"column": col, "row": row, "hits": hits},
    }


def _newest_point(sample_view):
    """The point (centred position) added last to the sample view, or None."""
    points = [s for s in sample_view.get_shapes() if getattr(s, "t", "") == "P"]

    def number(point):
        digits = "".join(c for c in str(point.id) if c.isdigit())
        return int(digits) if digits else -1

    return max(points, key=number, default=None)


def _omega_limits():
    """Limits (low, high) of omega, (None, None) when not known."""
    try:
        low, high = HWR.beamline.diffractometer.omega.get_limits()
    except Exception:  # noqa: BLE001
        return None, None
    if low is None or high is None or low >= high:
        return None, None
    return low, high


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
            current.get(name) is None or reached(name, current[name], value)
            for name, value in target.items()
        ):
            return
        if time.monotonic() > deadline:
            msg = f"Motors did not reach {target}, at {current}"
            raise TimeoutError(msg)
        gevent.sleep(0.05)


def _can_fast_mesh(collect):
    """Whether the collect object has what _fast_mesh drives (the ESRF
    multi-collect objects do)."""
    return all(
        hasattr(collect, name)
        for name in (
            "create_directories",
            "set_mesh_scan_parameters",
            "set_mesh",
            "set_helical",
            "set_fast_characterisation",
            "set_stream_appendix",
            "clear_stream_appendix",
            "do_prepare_oscillation",
            "open_safety_shutter",
            "prepare_acquisition",
            "set_detector_filenames",
            "start_acquisition",
            "oscil",
            "data_collection_cleanup",
            "bl_config",
        )
    )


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
