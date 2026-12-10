"""Helpers of the TestCenterAndCollect queue entry (no hardware)."""

from types import SimpleNamespace

import pytest

from mxcubecore.queue_entry.test_center_and_collect import (
    _current,
    best_line_point,
    best_mesh_cell,
    cell_offset_mm,
    interpolate_position,
    line_layout,
    mesh_range_mm,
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


def test_best_line_point():
    assert best_line_point({"x": [2, 1, 3], "y": [9, 4, 30]}) == (3, 30)
    with pytest.raises(ValueError, match="No line scan results"):
        best_line_point({})


def test_interpolate_position():
    p1 = {"phiy": 0.0, "sampx": 1.0, "omega": 90.0, "kappa": None}
    p2 = {"phiy": 1.0, "sampx": 3.0, "omega": 90.0, "kappa": None}
    assert interpolate_position(p1, p2, 0.25) == {
        "phiy": 0.25,
        "sampx": 1.5,
        "omega": 90.0,
    }


def test_cell_offset_mm():
    """Cell centres from the top left corner, cell sizes in micrometre
    (independent of the zoom the grid was drawn at)."""
    assert cell_offset_mm(_grid(), 0, 0) == pytest.approx((0.01, 0.005))
    assert cell_offset_mm(_grid(), 3, 2) == pytest.approx((0.07, 0.025))
    spaced = _grid(h_space=5, v_space=2)
    assert cell_offset_mm(spaced, 3, 2) == pytest.approx((0.0875, 0.03))


def test_line_layout():
    """The line crosses the rotation axis with the grid's cells that way."""
    assert line_layout(_grid()) == (3, pytest.approx(0.01), "y")  # horizontal axis
    assert line_layout(_grid(), chi_angle=90) == (4, pytest.approx(0.02), "x")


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
