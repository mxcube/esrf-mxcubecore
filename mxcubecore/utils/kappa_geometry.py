"""Mini-kappa translation correction and calibration.

Frame: turns with omega, mm, origin at the centred position C.
t = (phiy, sampx, sampy), motor directions applied.

Model (phi first, then kappa), crystal mounted at m:

    X = t + g(kappa, phi, m)
    g = a_k + R_k (a_p + R_p (m - a_p) - a_k)

The crystal is centred when X = 0, i.e. t = -g(kappa, phi, m).
"""

import json
import time
from pathlib import Path
from typing import NamedTuple

import numpy as np
from scipy.optimize import least_squares

MOTOR_ROLES = ("phiy", "sampx", "sampy")

# Initial guesses: phi along phiy, kappa tilted 24 deg from it
D_PHI0 = (1.0, 0.0, 0.0)
D_KAPPA0 = (np.cos(np.radians(24)), np.sin(np.radians(24)), 0.0)


def rot(d, angle_deg):
    """Rotation matrix about an axis.

    Args:
        d: axis direction (normalised here).
        angle_deg: angle [deg].

    Returns:
        3x3 rotation matrix.
    """
    d = np.asarray(d, float) / np.linalg.norm(d)
    a = np.radians(angle_deg)
    k = np.array([[0, -d[2], d[1]], [d[2], 0, -d[0]], [-d[1], d[0], 0]])
    return np.eye(3) * np.cos(a) + (1 - np.cos(a)) * np.outer(d, d) + np.sin(a) * k


class KappaGeometry:
    """Kappa and phi axes.

    Args:
        d_kappa, d_phi: axis directions.
        a_kappa, a_phi: a point on each axis [mm].
        rms: fit residual [mm], if fitted.
        residuals: residual per fitted sample [mm], if fitted.
    """

    def __init__(self, d_kappa, a_kappa, d_phi, a_phi, rms=None, residuals=None):
        self.d_kappa = np.asarray(d_kappa, float) / np.linalg.norm(d_kappa)
        self.d_phi = np.asarray(d_phi, float) / np.linalg.norm(d_phi)
        self.a_kappa = np.asarray(a_kappa, float)
        self.a_phi = np.asarray(a_phi, float)
        self.rms = rms
        self.residuals = residuals
        # Stage 1 rings, if fitted
        self.rings = []

    def g(self, kappa, phi, m):
        """Crystal position relative to the table reference.

        Args:
            kappa, phi: angles [deg].
            m: mount position [mm].

        Returns:
            Position vector [mm].
        """
        r_k, r_p = rot(self.d_kappa, kappa), rot(self.d_phi, phi)
        inner = self.a_phi + r_p @ (np.asarray(m, float) - self.a_phi)
        return self.a_kappa + r_k @ (inner - self.a_kappa)

    def mount_from_centred(self, t, kappa, phi):
        """Mount position of a crystal centred at t (inverse of g).

        Args:
            t: centred translation (phiy, sampx, sampy) [mm].
            kappa, phi: angles [deg].

        Returns:
            Mount position m [mm].
        """
        r_k, r_p = rot(self.d_kappa, kappa), rot(self.d_phi, phi)
        inner = r_k.T @ (-np.asarray(t, float) - self.a_kappa) + self.a_kappa
        return self.a_phi + r_p.T @ (inner - self.a_phi)

    def corrected_translation(self, t1, kappa1, phi1, kappa2, phi2):
        """Translation keeping a centred crystal on C after a kappa/phi move.

        Args:
            t1: centred translation at (kappa1, phi1) [mm].
            kappa1, phi1: start angles [deg].
            kappa2, phi2: end angles [deg].

        Returns:
            Translation at (kappa2, phi2) [mm].
        """
        m = self.mount_from_centred(t1, kappa1, phi1)
        return -self.g(kappa2, phi2, m)

    def as_dict(self):
        """Returns:
        JSON serialisable dict (inverse of from_dict).
        """
        return {
            "d_kappa": self.d_kappa.tolist(),
            "a_kappa": self.a_kappa.tolist(),
            "d_phi": self.d_phi.tolist(),
            "a_phi": self.a_phi.tolist(),
            "rms": self.rms,
        }

    @classmethod
    def from_dict(cls, data):
        """Args:
            data: dict as from as_dict (extra keys ignored).

        Returns:
            KappaGeometry.
        """
        return cls(
            data["d_kappa"],
            data["a_kappa"],
            data["d_phi"],
            data["a_phi"],
            data.get("rms"),
        )


class CalibrationRejected(RuntimeError):
    """Fit residual above the limit; the rejected fit is in .geometry."""

    def __init__(self, msg, geometry):
        super().__init__(msg)
        self.geometry = geometry


def _unit(theta, phi):
    return np.array(
        [np.cos(theta), np.sin(theta) * np.cos(phi), np.sin(theta) * np.sin(phi)]
    )


def _angles(d):
    d = np.asarray(d, float) / np.linalg.norm(d)
    return np.arccos(np.clip(d[0], -1, 1)), np.arctan2(d[2], d[1])


class Ring(NamedTuple):
    """Pin positions at one kappa, fitted as a circle (g frame, mm)."""

    kappa: float
    centre: np.ndarray  # point on the phi axis
    normal: np.ndarray  # phi axis direction (right handed with phi)
    radius: float


def _circle(points, phis):
    """Plane by PCA, circle by an algebraic (Kasa) fit in it.

    Args:
        points: (n, 3) positions, n >= 3.
        phis: phi of each point [deg], orients the normal.

    Returns:
        (centre, normal, radius).
    """
    c0 = points.mean(0)
    e1, e2, n = np.linalg.svd(points - c0)[2]
    x, y = (points - c0) @ e1, (points - c0) @ e2
    a = np.c_[2 * x, 2 * y, np.ones_like(x)]
    (u, v, w), *_ = np.linalg.lstsq(a, x**2 + y**2, rcond=None)
    centre = c0 + u * e1 + v * e2
    # Phi turns right handed about the normal
    spin = sum(
        np.sin(np.radians(phis[j] - phis[i]))
        * np.cross(points[i] - centre, points[j] - centre)
        for i in range(len(phis))
        for j in range(i + 1, len(phis))
    )
    if spin @ n < 0:
        n = -n
    return centre, n, float(np.sqrt(max(w + u**2 + v**2, 0.0)))


def fit_rings(samples, min_points=3):
    """Stage 1: one circle per kappa value.

    Args:
        samples: (kappa, phi, t) tuples [deg, deg, mm].
        min_points: points needed for a ring.

    Returns:
        Ring per kappa with enough points, by kappa.
    """
    rings = []
    for kappa in sorted({k for k, _, _ in samples}):
        sel = [(p, -np.asarray(t, float)) for k, p, t in samples if k == kappa]
        if len(sel) < min_points:
            continue
        phis = np.array([p for p, _ in sel])
        centre, normal, radius = _circle(np.array([g for _, g in sel]), phis)
        rings.append(Ring(kappa, centre, normal, radius))
    return rings


def _gauge(a, d):
    """Point on the line closest to the origin."""
    return a - (a @ d) * d


def fit_axes_from_rings(rings, d_kappa0=D_KAPPA0):
    """Stage 2: kappa axis and kappa 0 phi axis from the ring axes, with the
    known kappa angles.

    Args:
        rings: from fit_rings, >= 2.
        d_kappa0: kappa direction tried as a start, with the ring based one.

    Returns:
        KappaGeometry (no rms).
    """
    if len(rings) < 2:
        msg = "Ring fit needs >= 2 kappa values"
        raise ValueError(msg)
    scale = np.mean([r.radius for r in rings]) or 1.0

    def unpack(x):
        return _unit(*x[0:2]), x[4:7], _unit(*x[2:4]), x[7:10]

    def residuals(x):
        d_k, a_k, d_p, a_p = unpack(x)
        res = []
        for r in rings:
            rk = rot(d_k, r.kappa)
            q, d = a_k + rk @ (a_p - a_k), rk @ d_p
            v = r.centre - q
            res.append(v - (v @ d) * d)
            res.append(scale * (d - r.normal))
        res.append([a_k @ d_k, a_p @ d_p, 0.0])
        return np.concatenate(res)

    starts = [np.asarray(d_kappa0, float)]
    normals = np.array([r.normal for r in rings])
    if len(rings) >= 3:
        # Ring normals lie on a cone about the kappa axis
        cone = np.linalg.svd(normals - normals.mean(0))[2][2]
        starts += [cone, -cone]
    best = None
    for d_k in starts:
        d_k = d_k / np.linalg.norm(d_k)
        first = rings[0]
        d_p = rot(d_k, -first.kappa) @ first.normal
        x0 = np.concatenate([_angles(d_k), _angles(d_p), first.centre, first.centre])
        sol = least_squares(residuals, x0)
        if best is None or sol.cost < best.cost:
            best = sol
    d_k, a_k, d_p, a_p = unpack(best.x)
    return KappaGeometry(d_k, _gauge(a_k, d_k), d_p, _gauge(a_p, d_p))


def fit_mount(geometry, samples):
    """Mount position fitting the samples best (linear least squares).

    Args:
        geometry: KappaGeometry.
        samples: (kappa, phi, t) tuples.

    Returns:
        Mount position m [mm].
    """
    a, b = [], []
    for k, p, t in samples:
        a.append(rot(geometry.d_kappa, k) @ rot(geometry.d_phi, p))
        b.append(-np.asarray(t, float) - geometry.g(k, p, np.zeros(3)))
    m, *_ = np.linalg.lstsq(np.vstack(a), np.concatenate(b), rcond=None)
    return m


def fit_calibration(samples, d_kappa0=D_KAPPA0, d_phi0=D_PHI0):
    """Fit axes from centred positions of one pin: ring fit (stage 1 and 2)
    for the start, then all points together. The design start is also
    tried; the better fit is kept.

    Args:
        samples: (kappa, phi, t) tuples, t the centred translation at
            (kappa, phi) [deg, deg, mm]. Needs >= 2 kappa values.
        d_kappa0, d_phi0: design axis directions (start without rings).

    Returns:
        KappaGeometry, with rms, residuals and rings set [mm].
    """
    samples = [(k, p, np.asarray(t, float)) for k, p, t in samples]
    if len({k for k, _, _ in samples}) < 2 or len(samples) < 5:
        msg = "Kappa calibration needs >= 5 samples at >= 2 kappa values"
        raise ValueError(msg)

    def unpack(x):
        return _unit(*x[0:2]), x[4:7], _unit(*x[2:4]), x[7:10], x[10:13]

    def residuals(x):
        d_k, a_k, d_p, a_p, m = unpack(x)
        geo = KappaGeometry(d_k, a_k, d_p, a_p)
        res = [t + geo.g(k, p, m) for k, p, t in samples]
        # Gauge: axis points closest to the table reference
        res.append([a_k @ d_k, a_p @ d_p, 0.0])
        return np.concatenate(res)

    starts = [
        np.concatenate(
            [_angles(d_kappa0), _angles(d_phi0), np.zeros(6), -samples[0][2]]
        )
    ]
    rings = fit_rings(samples)
    if len(rings) >= 2:
        try:
            geo = fit_axes_from_rings(rings, d_kappa0)
        except (ValueError, np.linalg.LinAlgError):
            geo = None
        if geo is not None:
            starts.insert(
                0,
                np.concatenate(
                    [
                        _angles(geo.d_kappa),
                        _angles(geo.d_phi),
                        geo.a_kappa,
                        geo.a_phi,
                        fit_mount(geo, samples),
                    ]
                ),
            )
    sol = min((least_squares(residuals, x0) for x0 in starts), key=lambda s: s.cost)
    d_k, a_k, d_p, a_p, _ = unpack(sol.x)
    res = sol.fun[:-3].reshape(-1, 3)
    rms = float(np.sqrt(np.mean(res**2)))
    geometry = KappaGeometry(d_k, a_k, d_p, a_p, rms, np.linalg.norm(res, axis=1))
    geometry.rings = rings
    return geometry


def save_calibration(path, geometry, samples=()):
    """Write a calibration as JSON.

    Args:
        path: file path.
        geometry: KappaGeometry.
        samples: (kappa, phi, t) used for the fit, stored for reference.
    """
    data = geometry.as_dict()
    data["date"] = time.strftime("%Y-%m-%d %H:%M:%S")
    data["samples"] = [[k, p, list(map(float, t))] for k, p, t in samples]
    data["rings"] = [
        {
            "kappa": float(r.kappa),
            "centre": r.centre.tolist(),
            "normal": r.normal.tolist(),
            "radius": r.radius,
        }
        for r in geometry.rings
    ]
    Path(path).write_text(json.dumps(data, indent=2))


def load_calibration(path):
    """Args:
        path: JSON file from save_calibration.

    Returns:
        KappaGeometry.
    """
    return KappaGeometry.from_dict(json.loads(Path(path).read_text()))


def motors_to_t(positions, directions):
    """Args:
        positions: role -> motor position.
        directions: role -> motor direction (+1/-1).

    Returns:
        t vector [mm].
    """
    return np.array([directions[r] * positions[r] for r in MOTOR_ROLES])


def t_to_motors(t, directions):
    """Args:
        t: translation vector [mm].
        directions: role -> motor direction (+1/-1).

    Returns:
        role -> motor position.
    """
    return {r: float(t[i] * directions[r]) for i, r in enumerate(MOTOR_ROLES)}
