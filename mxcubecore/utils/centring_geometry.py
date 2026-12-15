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
"""Goniometer geometry shared by optical centring and object location.

A point at distance r and phase phi from the rotation axis appears, at
angle omega, at v = r*sin(omega + phi) + c perpendicular to the axis in the
image, i.e. v = a*sin(omega) + b*cos(omega) + c with a = r*cos(phi) (sampx)
and b = r*sin(phi) (sampy): linear in a, b, c.
"""

import math
from dataclasses import dataclass

import gevent
import numpy as np

__copyright__ = """ Copyright © by MXCuBE Collaboration """
__license__ = "LGPLv3+"


class CentringMotor:
    """A motor as seen by the centring: direction, unit and reference position.

    Other attributes are delegated to the wrapped motor.
    """

    def __init__(self, motor, reference_position=None, direction=1, units="mm"):
        self.motor = motor
        self.direction = direction
        # Fixed position used instead of the fitted one (e.g. phiy/phiz)
        self.reference_position = reference_position
        self.units = units.lower()
        self._scale = 1000.0 if self.units in ("micron", "microns") else 1.0

    def mm_to_units(self, mm_dist):
        return mm_dist * self._scale

    def units_to_mm(self, dist):
        return dist / self._scale

    def __getattr__(self, attr):
        if attr.startswith("__"):
            raise AttributeError(attr)
        return getattr(self.motor, attr)


@dataclass
class CentringGeometry:
    """Everything a centring needs to know about motors and image."""

    omega: CentringMotor
    phiy: CentringMotor
    phiz: CentringMotor
    sampx: CentringMotor
    sampy: CentringMotor
    pixels_per_mm_x: float
    pixels_per_mm_y: float
    beam_x: float
    beam_y: float
    chi_angle: float = 0
    # Other motors: restored on failure, kept in the centred position
    others: tuple = ()

    @property
    def motors(self):
        return (self.omega, self.phiy, self.phiz, self.sampx, self.sampy, *self.others)

    @classmethod
    def from_motors(
        cls, motors, pixels_per_mm_x, pixels_per_mm_y, beam_x, beam_y, chi_angle=0
    ):
        """Build from a role -> CentringMotor dict ("phi" accepted for omega)."""
        motors = dict(motors)
        omega = motors.pop("omega") if "omega" in motors else motors.pop("phi")
        return cls(
            omega,
            motors.pop("phiy"),
            motors.pop("phiz"),
            motors.pop("sampx"),
            motors.pop("sampy"),
            float(pixels_per_mm_x),
            float(pixels_per_mm_y),
            beam_x,
            beam_y,
            chi_angle or 0,
            tuple(motors.values()),
        )

    def omega_radians(self):
        """Current omega, radians, sign corrected for the motor direction."""
        return self.omega.direction * math.radians(self.omega.get_value())


def _chi_rotation(chi_angle):
    chi = math.radians(chi_angle)
    return np.array([[math.cos(chi), -math.sin(chi)], [math.sin(chi), math.cos(chi)]])


def fit_rotation_axis(x_mm, y_mm, omegas, chi_angle=0):
    """Fit the positions of one sample point seen at several omega angles.

    Args:
        x_mm, y_mm: image positions (mm), one per angle (at least 3 angles).
        omegas: omega angles (radians, sign corrected for motor direction).
        chi_angle: angle (degrees) of the rotation axis in the image.

    Returns:
        (dx, dy, axis_x, axis_y): sample offset from the axis along sampx and
        sampy (mm), and the position of the axis in the image (mm).
    """
    rot = _chi_rotation(chi_angle)
    # Along the axis (u) and perpendicular to it (v)
    u, v = rot @ np.array([x_mm, y_mm], dtype=float)
    omegas = np.asarray(omegas, dtype=float)
    design = np.stack([np.sin(omegas), np.cos(omegas), np.ones_like(omegas)], 1)
    (dx, dy, offset), *_ = np.linalg.lstsq(design, v, rcond=None)
    axis_x, axis_y = rot.T @ np.array([u.mean(), offset])
    return float(dx), float(dy), float(axis_x), float(axis_y)


def point_errors(x_mm, y_mm, omegas, fit, chi_angle=0):
    """Distance of each point from the fitted motion.

    Args:
        x_mm, y_mm, omegas, chi_angle: as for fit_rotation_axis.
        fit: result of fit_rotation_axis.

    Returns:
        Distance per point [mm] (array).
    """
    dx, dy, axis_x, axis_y = fit
    rot = _chi_rotation(chi_angle)
    u, v = rot @ np.array([x_mm, y_mm], dtype=float)
    axis_u, offset = rot @ np.array([axis_x, axis_y])
    omegas = np.asarray(omegas, dtype=float)
    model = dx * np.sin(omegas) + dy * np.cos(omegas) + offset
    return np.hypot(v - model, u - axis_u)


def rotation_fit_residual(x_mm, y_mm, omegas, fit, chi_angle=0):
    """Args:
        x_mm, y_mm, omegas, chi_angle: as for fit_rotation_axis.
        fit: result of fit_rotation_axis.

    Returns:
        RMS distance of the points from the fitted motion [mm].
    """
    errors = point_errors(x_mm, y_mm, omegas, fit, chi_angle)
    return float(np.sqrt(np.mean(errors**2)))


def omega_step(n_points, omega_range=None):
    """Omega step between centring points.

    Args:
        n_points: number of points.
        omega_range: total rotation [deg]; None: evenly over 360 deg.

    Returns:
        Step [deg].
    """
    if omega_range is None:
        return 360.0 / n_points
    return omega_range / (n_points - 1)


def centred_positions(geometry, start_positions, dx, dy, axis_x, axis_y):
    """Motor positions that put a fitted point on the beam.

    Args:
        geometry: CentringGeometry.
        start_positions: motor -> position when the points were taken.
        dx, dy, axis_x, axis_y: result of fit_rotation_axis.

    Returns:
        motor -> position: start_positions with sampx/sampy moved by the
        offset and phiy/phiz moved to put the axis on the beam (or at their
        reference positions).
    """
    g = geometry
    # Axis offset from the beam (mm)
    d_hor = axis_x - g.beam_x / g.pixels_per_mm_x
    d_ver = axis_y - g.beam_y / g.pixels_per_mm_y

    positions = dict(start_positions)
    positions[g.sampx.motor] = _moved(g.sampx, dx)
    positions[g.sampy.motor] = _moved(g.sampy, dy)
    positions[g.phiz.motor] = _moved(g.phiz, d_ver, use_reference=True)
    positions[g.phiy.motor] = _moved(g.phiy, d_hor, use_reference=True)
    return positions


def _moved(cmotor, delta_mm, use_reference=False):
    """Target position of cmotor after moving by delta_mm."""
    if use_reference and cmotor.reference_position is not None:
        return cmotor.reference_position
    return float(cmotor.get_value() + cmotor.direction * cmotor.mm_to_units(delta_mm))


def move_motors(positions, retries=5):
    """Move motors (motor -> position) and wait; retry on failure."""
    if not positions:
        return
    for attempt in range(1, retries + 1):
        try:
            _wait_ready(positions, timeout=30)
            for motor, position in positions.items():
                motor.set_value(position)
            _wait_ready(positions, timeout=60)
            return
        except Exception as ex:
            if attempt == retries:
                msg = f"Failed to move centring motors after {retries} attempts"
                raise RuntimeError(msg) from ex
            gevent.sleep(1)


def _wait_ready(motors, timeout):
    with gevent.Timeout(timeout):
        while not all(m.is_ready() for m in motors):
            gevent.sleep(0.1)
