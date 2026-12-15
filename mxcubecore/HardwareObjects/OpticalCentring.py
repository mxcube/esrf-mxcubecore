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
"""Automatic optical centring with an exchangeable loop finder.

Available as HWR.beamline.optical_centring when listed in beamline.yaml::

    objects:
      - optical_centring: optical_centring.yml

Example optical_centring.yml (see AbstractOpticalCentring for the
manual / automatic keys)::

    class: OpticalCentring.OpticalCentring
    configuration:
      loop_finder: bbox          # lucid (default), bbox or ball
      loop_finder_parameters:    # passed to the loop finder
        dark_ratio: 0.8
      manual:
        n_points: 3
        omega_range: 180
      automatic:
        n_points: 5
        max_rounds: 3
        tolerance: 2
        max_point_error: 10
        max_residual: 5
"""

import logging
from ast import literal_eval

import gevent

from mxcubecore import HardwareRepository as HWR
from mxcubecore.HardwareObjects.abstract.AbstractOpticalCentring import (
    AbstractOpticalCentring,
    CentringNotReliable,
)
from mxcubecore.utils.centring_geometry import move_motors, omega_step
from mxcubecore.utils.loop_finders import create_loop_finder

__copyright__ = """ Copyright © by MXCuBE Collaboration """
__license__ = "LGPLv3+"

log = logging.getLogger("HWR")

# Settle time without a known camera exposure, and margin over it [s]
DEFAULT_SETTLE_TIME = 0.2
SETTLE_MARGIN = 0.05


class OpticalCentring(AbstractOpticalCentring):
    """Heuristic: find the loop, then feed its position at each centring
    angle to the click driven centring.

    - No loop at the start: rotate by search_step (90 deg) up to
      search_tries times.
    - Loop lost at a centring angle, 3 points: step by recover_step (5 deg)
      up to recover_tries times, use the point found there, rotate back.
      More points: up to skip_tries steps, then skip the angle.
    - Point far off the fit: dropped (max_point_error); residual too large:
      round repeated (max_residual); rounds repeated until the correction
      is below tolerance (max_rounds).
    """

    search_step = 90
    search_tries = 5
    recover_step = 5
    recover_tries = 17
    skip_tries = 2

    def __init__(self, name):
        super().__init__(name)
        self.loop_finder = None
        # image_cb(image, omega, point) for each analysed image, or None
        self.image_cb = None
        self._last_image = None

    def init(self):
        super().init()
        parameters = self.get_property("loop_finder_parameters") or {}
        if isinstance(parameters, str):
            parameters = literal_eval(parameters)
        self.loop_finder = create_loop_finder(
            self.get_property("loop_finder", "lucid"), **parameters
        )

    def find_loop(self, sample_view, chi_angle=0):
        """Args:
            sample_view: gives the image (get_snapshot).
            chi_angle: rotation axis angle in the image [deg].

        Returns:
            Loop position (x, y) [px] in the current image, or None.
        """
        image = sample_view.get_snapshot(overlay=False, return_as_array=True)
        self._last_image = image
        return self.loop_finder.find(image, chi_angle)

    def centre_sample(self, n_points=None, loop_finder=None, image_cb=None, **settings):
        """See AbstractOpticalCentring.centre_sample.

        Args:
            n_points: images per round; None: automatic.n_points.
            loop_finder: finder name (e.g. bbox) to use instead of the
                configured one.
            image_cb: called as image_cb(image, omega, point) for each
                analysed image; point None if nothing found.
            settings: AutomaticSettings overrides.

        Returns:
            role -> centred position.
        """
        configured = self.loop_finder
        if loop_finder is not None:
            self.loop_finder = create_loop_finder(loop_finder)
        self.image_cb = image_cb
        try:
            return super().centre_sample(n_points, **settings)
        finally:
            self.loop_finder = configured
            self.image_cb = None

    def auto_centre(self, geometry, sample_view, n_points, msg_cb, new_point_cb):
        """See AbstractOpticalCentring.auto_centre.

        Args:
            geometry: CentringGeometry.
            sample_view: gives the images.
            n_points: images per round.
            msg_cb: called with progress messages.
            new_point_cb: called with each point found (x, y).

        Returns:
            Centred motor positions (moved there).

        Raises:
            RuntimeError: no loop, too few points or not reliable.
        """
        s = self.automatic
        omega = geometry.omega
        settle_time = self.settle_time()
        step = omega_step(n_points, s.omega_range)
        limits = {
            k: None if v is None else v / 1000
            for k, v in (
                ("max_point_error", s.max_point_error),
                ("max_residual", s.max_residual),
            )
        }

        def notify(msg):
            log.info(msg)
            if callable(msg_cb):
                msg_cb(msg)

        def locate():
            self._settle(omega, settle_time)
            point = self.find_loop(sample_view, geometry.chi_angle)
            if callable(self.image_cb) and self._last_image is not None:
                try:
                    self.image_cb(self._last_image, omega.get_value(), point)
                except Exception:
                    log.exception("Centring image callback failed")
            if point is not None:
                notify("Loop found at (%d, %d)" % point)
                if callable(new_point_cb):
                    new_point_cb(point)
            return point

        for _ in range(self.search_tries):
            if locate() is not None:
                break
            omega.set_value_relative(self.search_step, timeout=30)
        else:
            notify("No loop detected, aborting")
            msg = "No loop detected"
            raise RuntimeError(msg)

        # Skip lost points only if enough remain for a fit
        tries = self.recover_tries if n_points <= 3 else self.skip_tries
        centred_pos = None
        for rnd in range(1, s.max_rounds + 1):
            notify(f"Doing automatic centring ({n_points} points, round {rnd})")
            before = {m.motor: m.motor.get_value() for m in geometry.motors}
            centring = gevent.spawn(self.centre, geometry, n_points, step, **limits)
            try:
                for _ in range(n_points):
                    point, steps = locate(), 0
                    while point is None and steps < tries:
                        omega.set_value_relative(self.recover_step, timeout=10)
                        steps += 1
                        point = locate()
                    if point is not None:
                        self.user_click(*point, wait=True)
                    elif n_points > 3:
                        self.skip_point(wait=True)
                    else:
                        msg = "Could not centre sample automatically"
                        raise RuntimeError(msg)
                    if steps:
                        omega.set_value_relative(-steps * self.recover_step, timeout=30)
                result = centring.get()
            except CentringNotReliable as ex:
                notify(str(ex))
                move_motors({omega.motor: before[omega.motor]})
                continue
            except BaseException:
                centring.kill()
                raise
            centred_pos = result
            self.end(centred_pos)
            correction = _correction_mm(geometry, before, centred_pos)
            notify(f"Centring correction {correction * 1000:.1f} um")
            if s.tolerance is not None and correction * 1000 < s.tolerance:
                break
        if centred_pos is None:
            msg = "Centring not reliable"
            raise RuntimeError(msg)
        return centred_pos

    def settle_time(self):
        """Returns:
        Wait before an image [s]: automatic.settle_time, else the camera
        exposure plus a margin, else DEFAULT_SETTLE_TIME.
        """
        if self.automatic.settle_time is not None:
            return float(self.automatic.settle_time)
        exposure = _camera_exposure()
        if exposure is None:
            return DEFAULT_SETTLE_TIME
        return exposure + SETTLE_MARGIN

    def _settle(self, omega, settle_time, timeout=10):
        """Wait until omega is ready and its readback stable, then
        settle_time (a frame exposed after the move).

        Args:
            omega: omega CentringMotor.
            settle_time: wait after omega stopped [s].
            timeout: maximum wait for omega [s].
        """
        with gevent.Timeout(timeout, False):
            last = omega.get_value()
            while True:
                gevent.sleep(0.05)
                value = omega.get_value()
                if omega.is_ready() and abs(value - last) < 1e-4:
                    break
                last = value
        gevent.sleep(settle_time)


def _correction_mm(geometry, before, after):
    """Args:
        geometry: CentringGeometry.
        before, after: motor -> position.

    Returns:
        Size of the translation move [mm].
    """
    moves = [
        m.units_to_mm(after[m.motor] - before[m.motor])
        for m in (geometry.sampx, geometry.sampy, geometry.phiy, geometry.phiz)
        if m.motor in after and m.motor in before
    ]
    return float(sum(d * d for d in moves) ** 0.5)


def _camera_exposure():
    """Returns:
    Sample view camera exposure time [s], or None if unknown.
    """
    camera = getattr(getattr(HWR.beamline, "sample_view", None), "camera", None)
    if camera is None:
        return None
    getter = getattr(camera, "get_exposure_time", None)
    try:
        value = getter() if callable(getter) else camera.get_property("exposure_time")
        return float(value) if value else None
    except Exception:  # noqa: BLE001
        return None
