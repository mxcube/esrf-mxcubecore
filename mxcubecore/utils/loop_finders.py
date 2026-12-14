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
"""Loop finding algorithms for automatic optical centring.

A loop finder takes an RGB image (numpy, height x width x 3) and returns the
point to centre, in pixels, or None. Implementations only handle a pin
entering from the left; LoopFinder.find rotates other orientations.
"""

import abc
import logging

import numpy as np

__copyright__ = """ Copyright © by MXCuBE Collaboration """
__license__ = "LGPLv3+"


class LoopFinder(abc.ABC):
    """Base class: orientation handling around find_in_image."""

    def find(self, image, chi_angle=0):
        """Find the loop in image.

        Args:
            image: RGB image, numpy array (height, width, 3).
            chi_angle: rotation axis angle in the image, degrees; only
                multiples of 90 are supported (0: pin from the left).

        Returns:
            (x, y) in pixels of image, or None if no loop is found.
        """
        quarter_turns = round(chi_angle / 90)
        if quarter_turns * 90 != chi_angle:
            logging.getLogger("HWR").warning(
                "Loop finding: chi %s rounded to %s", chi_angle, quarter_turns * 90
            )
        # Counter-clockwise quarter turns that bring the pin to the left
        k = -quarter_turns % 4
        point = self.find_in_image(np.rot90(image, k))
        if point is None:
            return None
        return _unrotate_point(point, image.shape, k)

    @abc.abstractmethod
    def find_in_image(self, image):
        """Find the loop in an RGB image with the pin entering from the left.

        Returns:
            (x, y) in pixels, or None.
        """


def _unrotate_point(point, shape, k):
    """Map (x, y) in np.rot90(image, k) back to image of the given shape."""
    x, y = point
    height, width = shape[:2]
    if k == 1:
        return width - 1 - y, x
    if k == 2:
        return width - 1 - x, height - 1 - y
    if k == 3:
        return y, height - 1 - x
    return x, y


class LucidLoopFinder(LoopFinder):
    """Lucid3: contour of the Laplacian, point near the loop tip.

    See https://github.com/mxcube/lucid3
    """

    def __init__(self, closing_iterations=6):
        import lucid3  # noqa: PLC0415  (slow import, pulls in matplotlib)

        self._lucid = lucid3
        self.closing_iterations = int(closing_iterations)

    def find_in_image(self, image):
        status, x, y = self._lucid.find_loop(
            np.ascontiguousarray(image),
            rotation=False,
            IterationClosing=self.closing_iterations,
        )
        if status != "Coord":
            return None
        return float(x), float(y)


class BBoxLoopFinder(LoopFinder):
    """Dark silhouette against a fitted background; returns the centre of the
    loop's bounding box (stem excluded).

    Steps: bin to gray; fit the vignetting as a 2D polynomial; mask pixels
    darker than dark_ratio * background; the pin tip is the first column
    whose silhouette is no longer pin-tall; the largest blob to its right is
    stem + loop; a vertical opening taller than the stem removes the stem.

    Size parameters are in full resolution pixels and depend on the zoom.
    """

    def __init__(
        self, scale=2, dark_ratio=0.8, pin_min_height=150, bar_height=33, poly_degree=4
    ):
        self.scale = int(scale)
        self.dark_ratio = float(dark_ratio)
        self.pin_min_height = int(pin_min_height)
        # Must exceed the stem thickness
        self.bar_height = int(bar_height)
        self.poly_degree = int(poly_degree)

    def find_in_image(self, image):
        box = self.find_box(image)
        if box is None:
            return None
        x, y, w, h = box
        return x + w / 2, y + h / 2

    def find_box(self, image):
        """Return the loop bounding box (x, y, w, h) in pixels, or None."""
        import cv2  # noqa: PLC0415

        s = self.scale
        gray = cv2.cvtColor(np.ascontiguousarray(image), cv2.COLOR_RGB2GRAY)
        if s > 1:
            h, w = gray.shape
            gray = cv2.resize(gray, (w // s, h // s), interpolation=cv2.INTER_AREA)

        # The background is refitted per image: zoom and light change
        # between centrings.
        dark = cv2.compare(gray, self._threshold_image(gray), cv2.CMP_LT)
        dark = cv2.morphologyEx(dark, cv2.MORPH_CLOSE, np.ones((3, 3), np.uint8))

        # Pin tip: first column from the left that is not pin-tall
        col_height = cv2.reduce(dark, 0, cv2.REDUCE_SUM, dtype=cv2.CV_32S).ravel()
        short = np.flatnonzero(col_height // 255 < self.pin_min_height // s)
        x0 = (int(short[0]) if len(short) else 0) + max(1, 6 // s)

        # Largest blob right of the pin = stem + loop
        n, labels, stats, _ = cv2.connectedComponentsWithStats(
            dark[:, x0:], connectivity=8
        )
        if n < 2:
            return None
        i = 1 + int(np.argmax(stats[1:, cv2.CC_STAT_AREA]))
        bx, by, bw, bh = stats[i, :4]
        blob = (labels[by : by + bh, bx : bx + bw] == i).astype(np.uint8)

        # Remove the stem: keep columns surviving a vertical opening; the
        # loop starts at the last contiguous run of them.
        bar = np.ones((max(3, self.bar_height // s), 1), np.uint8)
        cols = np.flatnonzero(cv2.morphologyEx(blob, cv2.MORPH_OPEN, bar).any(axis=0))
        if len(cols) == 0:
            return None
        gaps = np.flatnonzero(np.diff(cols) > max(1, 8 // s))
        left = cols[gaps[-1] + 1] if len(gaps) else cols[0]

        # Box from the unopened blob, so thin wire arcs are included
        loop = blob[:, left:]
        rows = np.flatnonzero(loop.any(axis=1))
        cols = np.flatnonzero(loop.any(axis=0))
        x = x0 + bx + left + cols[0]
        y = by + rows[0]
        return (
            int(x) * s,
            int(y) * s,
            int(cols[-1] - cols[0] + 1) * s,
            int(rows[-1] - rows[0] + 1) * s,
        )

    def _threshold_image(self, gray, iterations=5):
        """Fit the background (vignetting) with a 2D polynomial, rejecting
        dark object pixels, and return dark_ratio * background."""
        import cv2  # noqa: PLC0415

        step = max(1, 8 // self.scale)
        h, w = gray.shape
        ys, xs = np.mgrid[0:h:step, 0:w:step]
        z = gray[::step, ::step].astype(np.float32).ravel()
        u = (xs.ravel() / w - 0.5) * 2
        v = (ys.ravel() / h - 0.5) * 2
        d = self.poly_degree
        terms = np.stack(
            [u**i * v**j for i in range(d + 1) for j in range(d + 1 - i)], 1
        )
        background = np.ones_like(z, bool)
        for _ in range(iterations):
            coef, *_ = np.linalg.lstsq(terms[background], z[background], rcond=None)
            background = z > 0.85 * (terms @ coef)
        coarse = (terms @ coef).reshape(xs.shape).astype(np.float32)
        fitted = cv2.resize(coarse, (w, h), interpolation=cv2.INTER_LINEAR)
        return np.clip(fitted * self.dark_ratio, 0, 255).astype(np.uint8)


class BallTipFinder(BBoxLoopFinder):
    """Centre of the ball at the tip of a calibration pin.

    Steps: dark silhouette (as BBoxLoopFinder); the pin is the largest blob
    touching the image border; the tip is its pixel farthest from the
    border contact; the ball centre is the farthest point from the tip
    whose distance to the edge equals its distance to the tip (inscribed
    circle through the tip); a circle fit on the contour around it refines
    the centre. Independent of zoom and pin direction.
    """

    def __init__(self, scale=1, dark_ratio=0.8, poly_degree=4, tolerance=1.5):
        """Args:
        scale: binning factor.
        dark_ratio: object threshold, fraction of the background.
        poly_degree: background polynomial degree.
        tolerance: inscribed circle tolerance [binned pixels].
        """
        super().__init__(scale=scale, dark_ratio=dark_ratio, poly_degree=poly_degree)
        self.tolerance = float(tolerance)

    def find_in_image(self, image):
        ball = self.find_ball(image)
        return None if ball is None else ball[0]

    def find_ball(self, image):
        """Args:
            image: RGB image, pin from any side.

        Returns:
            ((x, y), radius) in pixels, or None.
        """
        import cv2  # noqa: PLC0415

        s = self.scale
        gray = cv2.cvtColor(np.ascontiguousarray(image), cv2.COLOR_RGB2GRAY)
        if s > 1:
            h, w = gray.shape
            gray = cv2.resize(gray, (w // s, h // s), interpolation=cv2.INTER_AREA)
        dark = cv2.compare(gray, self._threshold_image(gray), cv2.CMP_LT)
        kernel = np.ones((3, 3), np.uint8)
        dark = cv2.morphologyEx(dark, cv2.MORPH_OPEN, kernel)
        dark = cv2.morphologyEx(dark, cv2.MORPH_CLOSE, kernel)

        mask, contact = self._pin_blob(dark)
        if mask is None:
            return None
        ys, xs = np.nonzero(mask)
        k = np.argmax(np.hypot(xs - contact[0], ys - contact[1]))
        tip = np.array([xs[k], ys[k]], float)
        h, w = mask.shape
        if not (0 < tip[0] < w - 1 and 0 < tip[1] < h - 1):
            return None  # tip outside the image

        dist = cv2.distanceTransform(mask, cv2.DIST_L2, 5)[ys, xs]
        to_tip = np.hypot(xs - tip[0], ys - tip[1])
        j = np.argmax(np.where(dist >= to_tip - self.tolerance, to_tip, -1))
        centre = np.array([xs[j], ys[j]], float)
        radius = float(dist[j])
        if radius < 1.5:
            return None
        centre, radius = self._fit_circle(mask, centre, radius, tip)
        return (float(centre[0] * s), float(centre[1] * s)), radius * s

    @staticmethod
    def _pin_blob(dark):
        """Largest blob touching the border, and its contact centre."""
        import cv2  # noqa: PLC0415

        n, labels, stats, _ = cv2.connectedComponentsWithStats(dark, connectivity=8)
        edge = np.zeros(dark.shape, bool)
        edge[0, :] = edge[-1, :] = edge[:, 0] = edge[:, -1] = True
        touching = set(np.unique(labels[edge])) - {0}
        if not touching:
            return None, None
        i = max(touching, key=lambda i: stats[i, cv2.CC_STAT_AREA])
        mask = (labels == i).astype(np.uint8)
        cy, cx = np.nonzero(mask.astype(bool) & edge)
        return mask, (cx.mean(), cy.mean())

    @staticmethod
    def _fit_circle(mask, centre, radius, tip):
        """Least squares circle on the contour around the tip side of the
        ball; the start values if too few points."""
        import cv2  # noqa: PLC0415

        contours, _ = cv2.findContours(mask, cv2.RETR_EXTERNAL, cv2.CHAIN_APPROX_NONE)
        pts = np.vstack([c.reshape(-1, 2) for c in contours]).astype(float)
        v = pts - centre
        axis = tip - centre
        axis /= max(np.linalg.norm(axis), 1e-9)
        p = pts[(np.hypot(*v.T) < 1.4 * radius + 2) & (v @ axis > -0.3 * radius)]
        if len(p) < 8:
            return centre, radius
        a = np.c_[2 * p, np.ones(len(p))]
        cx, cy, c = np.linalg.lstsq(a, (p**2).sum(1), rcond=None)[0]
        return np.array([cx, cy]), float(np.sqrt(c + cx**2 + cy**2))


LOOP_FINDERS = {
    "lucid": LucidLoopFinder,
    "bbox": BBoxLoopFinder,
    "ball": BallTipFinder,
}


def create_loop_finder(name, **parameters):
    """Create a loop finder by name (see LOOP_FINDERS)."""
    try:
        cls = LOOP_FINDERS[name]
    except KeyError:
        msg = f"Unknown loop finder {name!r}, choose from {sorted(LOOP_FINDERS)}"
        raise ValueError(msg) from None
    return cls(**parameters)
