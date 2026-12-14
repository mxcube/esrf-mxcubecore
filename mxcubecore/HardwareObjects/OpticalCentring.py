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

Example optical_centring.yml::

    class: OpticalCentring.OpticalCentring
    configuration:
      loop_finder: bbox          # lucid (default) or bbox
      loop_finder_parameters:    # passed to the loop finder
        dark_ratio: 0.8
      num_centring_rounds: 1
      settle_time: 0.2           # wait before a snapshot after omega moves [s]
"""

import logging
from ast import literal_eval

import gevent

from mxcubecore.HardwareObjects.abstract.AbstractOpticalCentring import (
    AbstractOpticalCentring,
)
from mxcubecore.utils.loop_finders import create_loop_finder

__copyright__ = """ Copyright © by MXCuBE Collaboration """
__license__ = "LGPLv3+"

log = logging.getLogger("HWR")


class OpticalCentring(AbstractOpticalCentring):
    """Heuristic: find the loop, then feed its position at each centring
    angle to the click driven centring.

    - No loop at the start: rotate by search_step (90 deg) up to
      search_tries times.
    - Loop lost at a centring angle: step by recover_step (5 deg) up to
      recover_tries times, use the point found there (the fit uses the
      actual omega), then rotate back.
    """

    search_step = 90
    search_tries = 5
    recover_step = 5
    recover_tries = 17
    # wait after omega stops, before a snapshot [s] (camera exposure)
    settle_time = 0.2

    def __init__(self, name):
        super().__init__(name)
        self.loop_finder = None
        # image_cb(image, omega, point) for each analysed image, or None
        self.image_cb = None
        self._last_image = None

    def init(self):
        super().init()
        self.settle_time = float(self.get_property("settle_time", self.settle_time))
        parameters = self.get_property("loop_finder_parameters") or {}
        if isinstance(parameters, str):
            parameters = literal_eval(parameters)
        self.loop_finder = create_loop_finder(
            self.get_property("loop_finder", "lucid"), **parameters
        )

    def find_loop(self, sample_view, chi_angle=0):
        """Loop position (x, y) in the current image, or None."""
        image = sample_view.get_snapshot(overlay=False, return_as_array=True)
        self._last_image = image
        return self.loop_finder.find(image, chi_angle)

    def centre_sample(self, n_points=3, loop_finder=None, image_cb=None):
        """See AbstractOpticalCentring.centre_sample.

        Args:
            n_points: centring points.
            loop_finder: finder name (e.g. bbox) to use instead of the
                configured one.
            image_cb: called as image_cb(image, omega, point) for each
                analysed image; point None if nothing found.

        Returns:
            role -> centred position.
        """
        configured = self.loop_finder
        if loop_finder is not None:
            self.loop_finder = create_loop_finder(loop_finder)
        self.image_cb = image_cb
        try:
            return super().centre_sample(n_points)
        finally:
            self.loop_finder = configured
            self.image_cb = None

    def auto_centre(self, geometry, sample_view, n_points, msg_cb, new_point_cb):
        omega = geometry.omega

        def notify(msg):
            log.info(msg)
            if callable(msg_cb):
                msg_cb(msg)

        def locate():
            self._settle(omega)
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

        centred_pos = None
        for _ in range(self.num_centring_rounds):
            notify("Doing automatic centring")
            centring = gevent.spawn(self.centre, geometry, n_points)
            try:
                for _ in range(n_points):
                    point, steps = locate(), 0
                    while point is None and steps < self.recover_tries:
                        omega.set_value_relative(self.recover_step, timeout=10)
                        steps += 1
                        point = locate()
                    if point is None:
                        msg = "Could not centre sample automatically"
                        raise RuntimeError(msg)
                    self.user_click(*point, wait=True)
                    if steps:
                        omega.set_value_relative(-steps * self.recover_step, timeout=30)
            except BaseException:
                centring.kill()
                raise
            centred_pos = centring.get()
            self.end(centred_pos)
        return centred_pos

    def _settle(self, omega, timeout=10):
        """Wait until omega is ready and its readback stable, then
        settle_time (a frame exposed after the move).

        Args:
            omega: omega CentringMotor.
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
        gevent.sleep(self.settle_time)
