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
"""Optical (on-axis video) sample centring.

Centring = put the sample on the rotation axis (sampx, sampy) and the
rotation axis on the beam (phiy, phiz). The sample is located in the image
at N omega angles; a sine fit of its vertical position against omega gives
its offset from the axis.

Manual centring takes the N points from user clicks. Automatic centring
(``auto_centre``, implemented by subclasses) produces the same clicks from
images, so both share the same fit and motor moves.
"""

import abc
import itertools
import logging

import gevent
import gevent.event

from mxcubecore import HardwareRepository as HWR
from mxcubecore.BaseHardwareObjects import HardwareObject
from mxcubecore.utils.centring_geometry import (
    CentringGeometry,
    CentringMotor,
    centred_positions,
    fit_rotation_axis,
    move_motors,
    rotation_fit_residual,
)

__all__ = ["AbstractOpticalCentring", "CentringGeometry", "CentringMotor"]

__copyright__ = """ Copyright © by MXCuBE Collaboration """
__license__ = "LGPLv3+"

log = logging.getLogger("HWR")


class AbstractOpticalCentring(HardwareObject):
    """Click driven N point centring, with an abstract automatic mode.

    Properties:
        num_centring_rounds: automatic centring repetitions (default 1).
        omega_range: total rotation over the N points, degrees (default 180).
    """

    def __init__(self, name):
        super().__init__(name)
        self.num_centring_rounds = 1
        self.omega_range = 180
        self._task = None
        self._click = gevent.event.AsyncResult()
        self._point_done = gevent.event.Event()
        self._saved_positions = {}

    def init(self):
        super().init()
        self.num_centring_rounds = int(self.get_property("num_centring_rounds", 1))
        self.omega_range = float(self.get_property("omega_range", 180))
        self.update_state(self.STATES.READY)

    # Entry points: each returns the running centring greenlet. Its result is
    # the centred motor positions; call end() to move there.

    def start_manual(self, geometry, n_points=3):
        self._prepare(geometry)
        self._task = gevent.spawn(self.centre, geometry, n_points)
        return self._task

    def start_auto(
        self, geometry, sample_view, n_points=3, msg_cb=None, new_point_cb=None
    ):
        self._prepare(geometry)
        self._task = gevent.spawn(
            self.auto_centre, geometry, sample_view, n_points, msg_cb, new_point_cb
        )
        return self._task

    def start_plate_1_click(self, geometry, plate_vertical, omega_min, omega_max):
        """Plate mode: each click moves the clicked point to the beam, then
        omega swaps between its limits. Runs until killed."""
        plate_vertical()
        self._task = gevent.spawn(self._plate_1_click, geometry, omega_min, omega_max)
        return self._task

    def centre_sample(self, n_points=3):
        """Automatic centring with the beamline sample view, without its
        accept step; ends at the centred position.

        Args:
            n_points: centring points.

        Returns:
            role -> centred position (sample view centring motors).
        """
        sample_view = HWR.beamline.sample_view
        diffr = HWR.beamline.diffractometer
        geometry = CentringGeometry.from_motors(
            sample_view.centring_motors,
            *diffr.get_pixels_per_mm(),
            *HWR.beamline.beam.get_beam_position_on_screen(),
            sample_view.chi_angle,
        )
        task = self.start_auto(geometry, sample_view, n_points)
        try:
            positions = task.get()
        except BaseException:
            task.kill()
            raise
        roles = {m.motor: r for r, m in sample_view.centring_motors.items()}
        return {roles[m]: v for m, v in positions.items() if m in roles}

    @abc.abstractmethod
    def auto_centre(self, geometry, sample_view, n_points, msg_cb, new_point_cb):
        """Centre without the user; return the centred positions.

        Typically runs centre() in a greenlet and feeds it with user_click().
        """

    def user_click(self, x, y, wait=False):
        """Give the next centring point (image pixels).

        Args:
            wait: block until the point is taken and omega has moved on.
        """
        self._point_done.clear()
        self._click.set((x, y))
        log.debug("Centring click at %s, %s", x, y)
        if wait:
            self._point_done.wait()

    def end(self, centred_pos=None):
        """Move to the centred position (by default the running result)."""
        if centred_pos is None:
            centred_pos = self._task.get(timeout=1)
        try:
            move_motors(centred_pos)
        except Exception as ex:
            self._point_done.set()
            move_motors(self._saved_positions)
            msg = "Centring aborted"
            raise RuntimeError(msg) from ex

    # Centring core

    def centre(self, geometry, n_points=3):
        """Collect n_points clicks, rotating omega between them, and return
        the centred motor positions (does not move there)."""
        g = geometry
        step = self.omega_range / (n_points - 1)
        x_mm, y_mm, omegas = [], [], []
        try:
            for i in range(n_points):
                x, y = self._next_click()
                x_mm.append(x / g.pixels_per_mm_x)
                y_mm.append(y / g.pixels_per_mm_y)
                omegas.append(g.omega_radians())
                if i < n_points - 1:
                    g.omega.set_value_relative(g.omega.direction * step, timeout=10)
                self._point_done.set()
        except Exception as ex:
            log.exception("Exception while centring")
            move_motors(self._saved_positions)
            self._point_done.set()
            msg = "Exception while centring"
            raise RuntimeError(msg) from ex

        log.debug("Centring points X=%s, Y=%s", x_mm, y_mm)
        fit = fit_rotation_axis(x_mm, y_mm, omegas, g.chi_angle)
        if n_points > 3:
            rms = rotation_fit_residual(x_mm, y_mm, omegas, fit, g.chi_angle)
            log.info("Centring fit residual %.1f px", rms * g.pixels_per_mm_x)
        return centred_positions(g, self._saved_positions, *fit)

    def _prepare(self, geometry):
        """Stop any running centring, go to the reference positions and save
        the start positions (restored on failure)."""
        if self._task and not self._task.ready():
            self._task.kill()
        # Release a waiter stuck on the previous click
        if not self._click.ready():
            self._click.set(None)
        self._click = gevent.event.AsyncResult()
        self._point_done = gevent.event.Event()

        motors = geometry.motors
        move_motors(
            {
                m.motor: m.reference_position
                for m in motors
                if m.reference_position is not None
            }
        )
        self._saved_positions = {m.motor: m.motor.get_value() for m in motors}

    def _next_click(self):
        try:
            x, y = self._click.get()
        except Exception as ex:
            msg = "Aborted while waiting for point selection"
            raise RuntimeError(msg) from ex
        self._click = gevent.event.AsyncResult()
        return x, y

    def _plate_1_click(self, g, omega_min, omega_max):
        self._click = gevent.event.AsyncResult()
        try:
            for i in itertools.count():
                x, y = self._next_click()
                g.phiz.set_value_relative((y - g.beam_y) / g.pixels_per_mm_y)
                g.phiy.set_value_relative(-(x - g.beam_x) / g.pixels_per_mm_x)
                # Keep a user-adjusted omega as the new limit
                if i % 2 == 0:
                    omega_min = g.omega.get_value()
                    g.omega.set_value(omega_max)
                else:
                    omega_max = g.omega.get_value()
                    g.omega.set_value(omega_min)
                self._point_done.set()
        except Exception as ex:
            log.exception("Exception while centring")
            move_motors(self._saved_positions)
            msg = "Exception while centring"
            raise RuntimeError(msg) from ex
