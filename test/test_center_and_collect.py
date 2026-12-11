"""Helpers of the TestCenterAndCollect queue entry (no hardware)."""

from types import SimpleNamespace

import pytest

from mxcubecore.queue_entry.test_center_and_collect import (
    _current,
    best_mesh_cell,
    cell_offset_mm,
    cells_to_cover,
    mesh_range_mm,
    reached,
    rotated_omega,
    tip_mesh_rect,
)


def _grid(cols=4, rows=3, h_space=-1, v_space=-1):
    """Grid as drawn in the web UI: cell sizes and spaces in micrometre, the
    spaces -1 when not set."""
    return SimpleNamespace(
        num_cols=cols,
        num_rows=rows,
        cell_width=20,
        cell_height=10,
        cell_h_space=h_space,
        cell_v_space=v_space,
        pixels_per_mm=(1000, 500),
    )


def test_best_mesh_cell():
    data = {"x": [1, 2, 3, 2], "y": [1, 1, 1, 2], "z": [5, 40, 7, 12]}
    assert best_mesh_cell(data) == (2, 1, 40)
    with pytest.raises(ValueError, match="No mesh results"):
        best_mesh_cell({"x": [], "y": [], "z": None})


def test_cell_offset_mm():
    """Cell centres from the top left corner, cell sizes in micrometre
    (independent of the zoom the grid was drawn at)."""
    assert cell_offset_mm(_grid(), 0, 0) == pytest.approx((0.01, 0.005))
    assert cell_offset_mm(_grid(), 3, 2) == pytest.approx((0.07, 0.025))
    spaced = _grid(h_space=5, v_space=2)
    assert cell_offset_mm(spaced, 3, 2) == pytest.approx((0.0875, 0.03))


def test_current_value():
    """Energy, transmission and resolution: the beamline's current values."""
    assert _current(SimpleNamespace(get_value=lambda: 12.7), 14.3) == 12.7
    assert _current(SimpleNamespace(get_value=lambda: None), 14.3) == 14.3
    assert _current(None, 3.0) == 3.0


def test_mesh_range_mm():
    """mm between the first and last cell centres, spaces included."""
    assert mesh_range_mm(_grid()) == {
        "horizontal_range": pytest.approx(0.06),
        "vertical_range": pytest.approx(0.02),
    }
    assert mesh_range_mm(_grid(h_space=5, v_space=2)) == {
        "horizontal_range": pytest.approx(0.075),
        "vertical_range": pytest.approx(0.024),
    }


class _Recorder:
    """Records the calls made on it, in order, as (name, args)."""

    def __init__(self, calls, prefix, **values):
        self._calls = calls
        self._prefix = prefix
        self.__dict__.update(values)

    def __getattr__(self, name):
        def method(*args, **kwargs):
            self._calls.append((f"{self._prefix}.{name}", args))
            if name == "oscil" and self.__dict__.get("fail"):
                msg = "MD2 refused the scan"
                raise RuntimeError(msg)

        return method


def _fast_mesh_setup(monkeypatch, fail=False):
    from mxcubecore import HardwareRepository as HWR
    from mxcubecore.model import queue_model_objects as qmo
    from mxcubecore.queue_entry import test_center_and_collect as tcc

    calls = []
    collect = _Recorder(
        calls,
        "collect",
        bl_config=SimpleNamespace(detector_fileext="h5"),
        fail=fail,
    )
    detector = _Recorder(calls, "detector", get_deadtime=lambda: 0.001)
    beamline = SimpleNamespace(
        collect=collect,
        detector=detector,
        beam=SimpleNamespace(wait_for_beam=lambda: calls.append(("beam", ()))),
    )
    monkeypatch.setattr(HWR, "beamline", beamline, raising=False)
    monkeypatch.setattr(
        qmo, "to_collect_dict", lambda dc, sample, cpos: [{"fileinfo": "params"}]
    )
    ap = SimpleNamespace(
        num_images=6,
        num_lines=2,
        osc_start=20.0,
        osc_range=0.0,
        exp_time=0.01,
        centred_position="centre",
        mesh_range={"horizontal_range": 0.02, "vertical_range": 0.01},
    )
    pt = SimpleNamespace(
        directory="/data/run_1",
        process_directory="/proc/run_1",
        run_number=1,
        get_prefix=lambda: "mesh_S",
    )
    dc = SimpleNamespace(
        acquisitions=[SimpleNamespace(acquisition_parameters=ap, path_template=pt)]
    )
    entry = SimpleNamespace(
        get_data_model=lambda: SimpleNamespace(get_sample_node=lambda: "sample")
    )
    return tcc, entry, dc, calls


def test_fast_mesh_drives_the_hardware(monkeypatch):
    """Mesh straight on the collect object: stream appendix before the
    detector is armed, the diffractometer scan, then the cleanup."""
    tcc, entry, dc, calls = _fast_mesh_setup(monkeypatch)
    tcc.TestCenterAndCollectQueueEntry._fast_mesh(entry, dc)

    names = [name for name, _args in calls]
    assert names == [
        "collect.create_directories",
        "collect.set_helical",
        "collect.set_fast_characterisation",
        "collect.set_mesh_scan_parameters",
        "collect.set_mesh",
        "collect.set_stream_appendix",
        "collect.do_prepare_oscillation",
        "collect.open_safety_shutter",
        "beam",
        "collect.prepare_acquisition",
        "collect.set_detector_filenames",
        "collect.start_acquisition",
        "collect.oscil",
        "detector.wait_ready",
        "collect.data_collection_cleanup",
        "collect.set_mesh",
        "collect.clear_stream_appendix",
    ]
    args = dict(calls)
    assert args["collect.set_mesh_scan_parameters"] == (
        2,
        6,
        "centre",
        {"horizontal_range": 0.02, "vertical_range": 0.01},
    )
    assert args["collect.prepare_acquisition"] == (0, 20.0, 0.0, 0.01, 1, 6, "")
    assert args["collect.set_detector_filenames"] == (
        True,
        1,
        20.0,
        "/data/run_1/mesh_S_1_0001.h5",
        True,
    )
    # still images; the diffractometer gets the time of the whole mesh
    start, end, total_time, n_images = args["collect.oscil"]
    assert (start, end, n_images) == (20.0, 20.0, 6)
    assert total_time == pytest.approx(6 * 0.011)
    assert ("collect.set_mesh", (True,)) in calls
    assert calls[-2] == ("collect.set_mesh", (False,))


def test_fast_mesh_cleans_up_after_a_failure(monkeypatch):
    """A refused scan stops the detector and still cleans up."""
    tcc, entry, dc, calls = _fast_mesh_setup(monkeypatch, fail=True)
    with pytest.raises(RuntimeError, match="refused"):
        tcc.TestCenterAndCollectQueueEntry._fast_mesh(entry, dc)
    names = [name for name, _args in calls]
    assert names[names.index("collect.oscil") :] == [
        "collect.oscil",
        "detector.stop_acquisition",
        "collect.data_collection_cleanup",
        "collect.set_mesh",
        "collect.clear_stream_appendix",
    ]


def test_can_fast_mesh():
    """The fast mesh needs a multi-collect object, else the standard path."""
    from mxcubecore.queue_entry.test_center_and_collect import _can_fast_mesh

    assert _can_fast_mesh(_Recorder([], "collect", bl_config=None))
    assert not _can_fast_mesh(SimpleNamespace(collect=lambda *a: None))


def test_rotated_omega():
    """+90 degrees, or -90 when that is past the omega limits."""
    assert rotated_omega(20.0) == 110.0
    assert rotated_omega(300.0, (0, 360)) == 210.0
    assert rotated_omega(300.0, (None, None)) == 390.0
    assert rotated_omega(50.0, (0, 360)) == 140.0


def test_reached():
    """Omega is compared modulo 360 degrees, the other motors as they are."""
    assert reached("omega", 89.991, 449.991)
    assert reached("omega", 359.999, 0.0)
    assert not reached("omega", 89.991, 359.991)
    assert reached("phiy", -0.7046, -0.7048)
    assert not reached("phiy", 0.5, 360.5)


def test_tip_mesh_rect():
    """The mesh starts at the tip and runs along the sample, centred across."""
    # vertical goniometer, sample above the tip: 0.2 up, 0.1 wide
    assert tip_mesh_rect(0.2, 0.1, "up") == pytest.approx((-0.05, -0.2, 0.1, 0.2))
    assert tip_mesh_rect(0.2, 0.1, "down") == pytest.approx((-0.05, 0.0, 0.1, 0.2))
    # horizontal goniometer, sample right of the tip
    assert tip_mesh_rect(0.2, 0.1, "right") == pytest.approx((0.0, -0.05, 0.2, 0.1))
    assert tip_mesh_rect(0.2, 0.1, "left") == pytest.approx((-0.2, -0.05, 0.2, 0.1))
    with pytest.raises(ValueError, match="Unknown direction"):
        tip_mesh_rect(0.2, 0.1, "sideways")
    # with a margin beyond the tip: 0.05 above it, 0.2 below
    assert tip_mesh_rect(0.2, 0.1, "down", 0.05) == pytest.approx(
        (-0.05, -0.05, 0.1, 0.25)
    )
    assert tip_mesh_rect(0.2, 0.1, "up", 0.05) == pytest.approx(
        (-0.05, -0.2, 0.1, 0.25)
    )
    assert tip_mesh_rect(0.2, 0.1, "right", 0.05) == pytest.approx(
        (-0.05, -0.05, 0.25, 0.1)
    )
    assert tip_mesh_rect(0.2, 0.1, "left", 0.05) == pytest.approx(
        (-0.2, -0.05, 0.25, 0.1)
    )


def test_cells_to_cover():
    assert cells_to_cover(0.2, 0.01) == 20
    assert cells_to_cover(0.1, 0.03) == 4
    assert cells_to_cover(0.001, 0.05) == 1


def test_plain():
    """Diagnostics are made JSON-only for metadata.json."""
    import json

    from mxcubecore.queue_entry.test_center_and_collect import _plain

    class Odd:
        def __str__(self):
            return "odd"

    value = {1: (0.1234567891, True, None), "s": [Odd(), "x"], "n": 3}
    plain = _plain(value)
    assert plain == {"1": [0.123457, True, None], "s": ["odd", "x"], "n": 3}
    json.dumps(plain)


def test_write_diagnostics(tmp_path):
    """Diagnostics go next to the collection's images, named after them, as
    JSON; an unwritable place is only logged."""
    import json
    from types import SimpleNamespace

    from mxcubecore.queue_entry.test_center_and_collect import (
        _write_diagnostics,
        diagnostics_path,
    )

    pt = SimpleNamespace(
        directory=str(tmp_path / "raw"),
        run_number=2,
        get_prefix=lambda: "mesh_sample",
    )
    path = diagnostics_path(pt)
    assert path == str(tmp_path / "raw" / "mesh_sample_2_diagnostics.json")
    _write_diagnostics(pt, {"mesh": {"columns": 3, "size_mm": (0.1, 0.2)}})
    with open(path) as f:
        assert json.load(f) == {"mesh": {"columns": 3, "size_mm": [0.1, 0.2]}}

    (tmp_path / "file").write_text("")
    pt.directory = str(tmp_path / "file" / "raw")
    _write_diagnostics(pt, {})  # no exception
