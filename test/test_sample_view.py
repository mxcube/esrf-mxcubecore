# encoding: utf-8
#
# This file is part of MXCuBE.
#
# MXCuBE is free software: you can redistribute it and/or modify
# it under the terms of the GNU Lesser General Public License as published by
# the Free Software Foundation, either version 3 of the License, or
# (at your option) any later version.
#
# MXCuBE is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
# GNU Lesser General Public License for more details.
#
# You should have received a copy of the GNU Lesser General Public License
# along with MXCuBE. If not, see <https://www.gnu.org/licenses/>.

from __future__ import (
    absolute_import,
    division,
    print_function,
    unicode_literals,
)

import pytest

__copyright__ = """ Copyright © 2010 - 2020 by MXCuBE Collaboration """
__license__ = "LGPLv3+"


@pytest.fixture
def sample_view(beamline):
    assert beamline.sample_view is not None, "sample_view is None (not initialized)"

    # Add a shape to work with
    beamline.sample_view.add_shape_from_mpos(
        [
            {
                "phi": 0,
                "phiz": 0,
                "phiy": 0,
                "sampx": 0,
                "sampy": 0,
                "kappa": 0,
                "kappa_phi": 0,
            }
        ],
        (0, 0),
        "P",
    )

    beamline.sample_view.add_shape_from_mpos(
        [
            {
                "phi": 0,
                "phiz": 0,
                "phiy": 0,
                "sampx": 0,
                "sampy": 0,
                "kappa": 0,
                "kappa_phi": 0,
            },
            {
                "phi": 1,
                "phiz": 1,
                "phiy": 1,
                "sampx": 1,
                "sampy": 1,
                "kappa": 1,
                "kappa_phi": 1,
            },
        ],
        [(0, 0)],
        "L",
    )

    beamline.sample_view.add_shape_from_mpos(
        [
            {
                "phi": 0,
                "phiz": 0,
                "phiy": 0,
                "sampx": 0,
                "sampy": 0,
                "kappa": 0,
                "kappa_phi": 0,
            }
        ],
        [(0, 0)],
        "G",
    )

    return beamline.sample_view


def test_sample_view_get_shape(sample_view):
    assert len(sample_view.get_points()) == 1

    s = sample_view.get_points()[0]
    assert sample_view.get_shape(s.id) is not None


def test_sample_view_add_shape(sample_view):
    assert len(sample_view.get_points()) == 1
    assert len(sample_view.get_lines()) == 1
    assert len(sample_view.get_grids()) == 1


def test_sample_view_delete_shape(sample_view):
    s = sample_view.get_points()[0]

    sample_view.delete_shape(s.id)
    assert len(sample_view.get_points()) == 0


def test_sample_view_clear_all(sample_view):
    sample_view.clear_all()
    assert len(sample_view.get_shapes()) == 0


def test_sample_view_select_shape(sample_view):
    s = sample_view.get_points()[0]

    sample_view.select_shape(s.id)
    assert sample_view.is_selected(s.id)

    s = sample_view.get_selected_shapes()[0]

    sample_view.de_select_shape(s.id)
    assert not sample_view.is_selected(s.id)

    sample_view.select_shape(s.id)
    assert sample_view.is_selected(s.id)

    sample_view.de_select_all()
    assert len(sample_view.get_selected_shapes()) == 0


def test_shape_positions_follow_moving_motors(beamline):
    """Shapes follow moving motors, at most every SHAPE_UPDATE_INTERVAL"""
    import gevent

    from mxcubecore.HardwareObjects.SampleView import SHAPE_UPDATE_INTERVAL

    sample_view = beamline.sample_view
    for centring_motor in sample_view.centring_motors.values():
        centring_motor.motor.wait_ready(timeout=10)
    phiy = sample_view.centring_motors["phiy"].motor
    phiy.set_value(0, timeout=None)
    point = sample_view.add_shape_from_mpos([sample_view.get_positions()], (0, 0), "P")
    sample_view._update_shape_positions()
    x0, y0 = point.screen_coord

    xs = []

    def on_positions():
        xs.append(point.screen_coord[0])

    sample_view.connect("shapePositionsChanged", on_positions)
    velocity = phiy.get_velocity()
    phiy.set_velocity(0.1)  # 1 s move
    try:
        phiy.set_value(0.1, timeout=None)
    finally:
        phiy.set_velocity(velocity)
    gevent.sleep(SHAPE_UPDATE_INTERVAL * 2)

    ppm_x = beamline.diffractometer.get_pixels_per_mm()[0]
    x_end = x0 - 0.1 * ppm_x * sample_view.centring_motors["phiy"].direction
    # updated while moving, throttled
    assert 3 <= len(xs) <= 1 / SHAPE_UPDATE_INTERVAL + 2
    assert any(abs(x - x0) > 10 and abs(x - x_end) > 10 for x in xs)
    assert abs(point.screen_coord[0] - x_end) <= 1  # exact once stopped
    assert point.screen_coord[1] == y0


def test_grid_spins_with_omega(beamline):
    """A grid stays visible when omega turns, scaled by cos(omega rotation)"""
    import math

    sample_view = beamline.sample_view
    for centring_motor in sample_view.centring_motors.values():
        centring_motor.motor.wait_ready(timeout=10)
    omega = sample_view.centring_motors["omega"].motor
    omega.set_value(0, timeout=None)
    mpos = sample_view.get_positions()
    grid = sample_view.add_shape_from_mpos([mpos, mpos], (0, 0), "G")

    for angle in (0, 60, 120):
        omega.set_value(angle, timeout=None)
        sample_view._update_shape_positions()
        assert grid.state == "SAVED"
        assert grid.projection == pytest.approx(math.cos(math.radians(angle)))
        assert grid.projection_axis == "y"


def test_grid_projection_axis_vertical_head(beamline, monkeypatch):
    """With chi_angle 90 the omega axis is vertical: grids squash horizontally"""
    sample_view = beamline.sample_view
    for centring_motor in sample_view.centring_motors.values():
        centring_motor.motor.wait_ready(timeout=10)
    mpos = sample_view.get_positions()
    grid = sample_view.add_shape_from_mpos([mpos, mpos], (0, 0), "G")
    monkeypatch.setattr(sample_view, "chi_angle", 90)
    sample_view._update_shape_positions()
    assert grid.projection_axis == "x"
