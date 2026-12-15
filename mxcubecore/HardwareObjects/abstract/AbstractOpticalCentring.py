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

Configuration (both sections optional)::

    configuration:
      manual:
        n_points: 3          # clicks
        omega_range: 180     # deg over the points
      automatic:
        n_points: 5
        omega_range: null    # null: evenly over 360 deg (step 360/N)
        max_rounds: 3        # centring rounds at most
        tolerance: 2         # um: stop when the correction is smaller
        max_point_error: 10  # um: drop a point this far off the fit (5+ pts)
        max_residual: 5      # um: a round with a larger fit residual fails
        settle_time: null    # s before an image; null: camera exposure + 0.05

Old top level keys omega_range, num_centring_rounds and settle_time are
read as fallbacks.
"""

import abc
import dataclasses
import itertools
import logging
import math
from ast import literal_eval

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
    omega_step,
    point_errors,
)

__all__ = [
    "AbstractOpticalCentring",
    "AutomaticSettings",
    "CentringGeometry",
    "CentringMotor",
    "CentringNotReliable",
    "ManualSettings",
]

__copyright__ = """ Copyright © by MXCuBE Collaboration """
__license__ = "LGPLv3+"

log = logging.getLogger("HWR")

# Marks a point the automatic centring could not find
SKIP = object()
# Fewest points a fit needs, and fewest left after rejecting one
MIN_POINTS = 3
MIN_POINTS_AFTER_REJECT = 4


@dataclasses.dataclass
class ManualSettings:
    """Click centring settings (section manual)."""

    n_points: int = 3
    omega_range: float = 180.0


@dataclasses.dataclass
class AutomaticSettings:
    """Automatic centring settings (section automatic); limits in um."""

    n_points: int = 3
    omega_range: float | None = None
    max_rounds: int = 1
    tolerance: float | None = None
    max_point_error: float | None = None
    max_residual: float | None = None
    settle_time: float | None = None


class CentringNotReliable(RuntimeError):
    """Fit residual above the limit; carries residual [um]."""

    def __init__(self, residual):
        super().__init__(f"Centring fit residual {residual:.1f} um too large")
        self.residual = residual


class AbstractOpticalCentring(HardwareObject):
    """Click driven N point centring, with an abstract automatic mode."""

    def __init__(self, name):
        super().__init__(name)
        self.manual = ManualSettings()
        self.automatic = AutomaticSettings()
        # automatic keys set in the configuration
        self.configured_automatic = set()
        self._task = None
        self._click = gevent.event.AsyncResult()
        self._point_done = gevent.event.Event()
        self._saved_positions = {}

    def init(self):
        super().init()
        legacy = {
            "omega_range": self.get_property("omega_range"),
            "max_rounds": self.get_property("num_centring_rounds"),
            "settle_time": self.get_property("settle_time"),
        }
        legacy = {k: v for k, v in legacy.items() if v is not None}
        manual = self._section("manual")
        automatic = self._section("automatic")
        if "omega_range" in legacy:
            manual.setdefault("omega_range", legacy["omega_range"])
        self.configured_automatic = set(automatic) | set(legacy)
        self.manual = _settings(ManualSettings, manual, "manual")
        self.automatic = _settings(
            AutomaticSettings, {**legacy, **automatic}, "automatic"
        )
        self.update_state(self.STATES.READY)

    def _section(self, name):
        """Args:
            name: configuration key.

        Returns:
            Its dict (a string is parsed, as from XML), or {}.
        """
        value = self.get_property(name) or {}
        if isinstance(value, str):
            value = literal_eval(value)
        return dict(value)

    # Entry points: each returns the running centring greenlet. Its result is
    # the centred motor positions; call end() to move there.

    def start_manual(self, geometry, n_points=None):
        """Click centring.

        Args:
            geometry: CentringGeometry.
            n_points: clicks; None: manual.n_points.

        Returns:
            Centring greenlet.
        """
        n_points = n_points or self.manual.n_points
        step = omega_step(n_points, self.manual.omega_range)
        self._prepare(geometry)
        self._task = gevent.spawn(self.centre, geometry, n_points, step)
        return self._task

    def start_auto(
        self, geometry, sample_view, n_points=None, msg_cb=None, new_point_cb=None
    ):
        """Automatic centring.

        Args:
            geometry: CentringGeometry.
            sample_view: gives the images (get_snapshot).
            n_points: images per round; None: automatic.n_points.
            msg_cb: called with progress messages.
            new_point_cb: called with each point found (x, y).

        Returns:
            Centring greenlet.
        """
        self._prepare(geometry)
        self._task = gevent.spawn(
            self.auto_centre,
            geometry,
            sample_view,
            n_points or self.automatic.n_points,
            msg_cb,
            new_point_cb,
        )
        return self._task

    def start_plate_1_click(self, geometry, plate_vertical, omega_min, omega_max):
        """Plate mode: each click moves the clicked point to the beam, then
        omega swaps between its limits. Runs until killed."""
        plate_vertical()
        self._task = gevent.spawn(self._plate_1_click, geometry, omega_min, omega_max)
        return self._task

    def centre_sample(self, n_points=None, **settings):
        """Automatic centring with the beamline sample view, without its
        accept step; ends at the centred position.

        Args:
            n_points: images per round; None: automatic.n_points.
            settings: AutomaticSettings fields overriding the configured
                ones for this centring.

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
        configured = self.automatic
        self.automatic = dataclasses.replace(configured, **settings)
        try:
            task = self.start_auto(geometry, sample_view, n_points)
            try:
                positions = task.get()
            except BaseException:
                task.kill()
                raise
        finally:
            self.automatic = configured
        roles = {m.motor: r for r, m in sample_view.centring_motors.items()}
        return {roles[m]: v for m, v in positions.items() if m in roles}

    @abc.abstractmethod
    def auto_centre(self, geometry, sample_view, n_points, msg_cb, new_point_cb):
        """Centre without the user; return the centred positions.

        Typically runs centre() in a greenlet and feeds it with user_click()
        or skip_point().
        """

    def user_click(self, x, y, wait=False):
        """Give the next centring point.

        Args:
            x, y: image position [px].
            wait: block until the point is taken and omega has moved on.
        """
        self._point_done.clear()
        self._click.set((x, y))
        log.debug("Centring click at %s, %s", x, y)
        if wait:
            self._point_done.wait()

    def skip_point(self, wait=False):
        """No point at the current angle (automatic centring).

        Args:
            wait: block until omega has moved on.
        """
        self._point_done.clear()
        self._click.set(SKIP)
        log.info("Centring point skipped")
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

    def centre(
        self, geometry, n_points=3, step=None, max_point_error=None, max_residual=None
    ):
        """Collect n_points clicks, rotating omega between them, and fit.

        Args:
            geometry: CentringGeometry.
            n_points: clicks (skipped points included).
            step: omega step [deg]; None: 180 deg over the points.
            max_point_error: drop points farther from the fit [mm] (5+ points).
            max_residual: largest accepted fit residual [mm].

        Returns:
            Centred motor positions (not moved there).

        Raises:
            CentringNotReliable: residual above max_residual.
            RuntimeError: aborted, or fewer than 3 points.
        """
        g = geometry
        if step is None:
            step = omega_step(n_points, 180)
        x_mm, y_mm, omegas = [], [], []
        try:
            for i in range(n_points):
                click = self._next_click()
                if click is not SKIP:
                    x_mm.append(click[0] / g.pixels_per_mm_x)
                    y_mm.append(click[1] / g.pixels_per_mm_y)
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

        if len(omegas) < MIN_POINTS:
            msg = f"Only {len(omegas)} centring points found"
            raise RuntimeError(msg)
        log.debug("Centring points X=%s, Y=%s", x_mm, y_mm)
        fit = fit_rotation_axis(x_mm, y_mm, omegas, g.chi_angle)
        errors = point_errors(x_mm, y_mm, omegas, fit, g.chi_angle)
        # Drop the worst point while it is off and enough points remain
        while (
            max_point_error is not None
            and len(omegas) > MIN_POINTS_AFTER_REJECT
            and errors.max() > max_point_error
        ):
            worst = int(errors.argmax())
            log.info(
                "Centring point at omega %.0f dropped: %.1f um off the fit",
                math.degrees(g.omega.direction * omegas[worst]),
                errors[worst] * 1000,
            )
            for values in (x_mm, y_mm, omegas):
                del values[worst]
            fit = fit_rotation_axis(x_mm, y_mm, omegas, g.chi_angle)
            errors = point_errors(x_mm, y_mm, omegas, fit, g.chi_angle)
        if len(omegas) > MIN_POINTS:
            rms = float((errors**2).mean() ** 0.5)
            log.info(
                "Centring fit residual %.1f um (%.1f px), %d points",
                rms * 1000,
                rms * g.pixels_per_mm_x,
                len(omegas),
            )
            if max_residual is not None and rms > max_residual:
                raise CentringNotReliable(rms * 1000)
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
        """Returns:
        (x, y) [px], or SKIP.
        """
        click = self._click.get()
        if click is None:
            msg = "Aborted while waiting for point selection"
            raise RuntimeError(msg)
        self._click = gevent.event.AsyncResult()
        return click

    def _plate_1_click(self, g, omega_min, omega_max):
        self._click = gevent.event.AsyncResult()
        try:
            for i in itertools.count():
                click = self._next_click()
                if click is SKIP:
                    continue
                x, y = click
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


def _settings(cls, values, section):
    """Args:
        cls: settings dataclass.
        values: configured values.
        section: section name, for errors.

    Returns:
        cls instance.

    Raises:
        ValueError: unknown key.
    """
    names = {f.name for f in dataclasses.fields(cls)}
    unknown = set(values) - names
    if unknown:
        msg = f"Unknown optical centring {section} settings: {sorted(unknown)}"
        raise ValueError(msg)
    return cls(**values)
