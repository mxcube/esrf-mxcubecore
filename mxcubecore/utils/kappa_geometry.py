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


def fit_calibration(samples, d_kappa0=D_KAPPA0, d_phi0=D_PHI0):
    """Fit axes from centred positions of one pin.

    Args:
        samples: (kappa, phi, t) tuples, t the centred translation at
            (kappa, phi) [deg, deg, mm]. Needs >= 2 kappa values.
        d_kappa0, d_phi0: initial axis directions.

    Returns:
        KappaGeometry, with rms and residuals set [mm].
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

    x0 = np.concatenate(
        [
            _angles(d_kappa0),
            _angles(d_phi0),
            np.zeros(3),
            np.zeros(3),
            -samples[0][2],
        ]
    )
    sol = least_squares(residuals, x0)
    d_k, a_k, d_p, a_p, _ = unpack(sol.x)
    res = sol.fun[:-3].reshape(-1, 3)
    rms = float(np.sqrt(np.mean(res**2)))
    return KappaGeometry(d_k, a_k, d_p, a_p, rms, np.linalg.norm(res, axis=1))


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
