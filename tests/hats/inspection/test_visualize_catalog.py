import logging
from unittest.mock import MagicMock

import astropy.units as u
import numpy as np
import pandas as pd
import pytest
from astropy.coordinates import Angle, SkyCoord
from mocpy import MOC, WCS
from mocpy.moc.plot import fill
from mocpy.moc.plot.culling_backfacing_cells import from_moc
from mocpy.moc.plot.utils import build_plotting_moc

import hats.pixel_math.healpix_shim as hp
from hats import read_hats
from hats.inspection import plot_density, plot_pixels
from hats.inspection._plotting import (
    _compute_healpix_vertices,
    _cull_from_pixel_map,
    _cull_to_fov,
    _get_fov_moc_from_wcs,
    _merge_too_small_pixels,
)
from hats.inspection.visualize_catalog import plot_healpix_map, plot_moc

# pylint: disable=no-member

DEFAULT_CMAP_NAME = "viridis"
DEFAULT_FOV = (320 * u.deg, 160 * u.deg)
DEFAULT_CENTER = SkyCoord(0, 0, unit="deg", frame="icrs")
DEFAULT_COORDSYS = "icrs"
DEFAULT_ROTATION = Angle(0, u.degree)
DEFAULT_PROJECTION = "MOL"


@pytest.fixture(autouse=True)
def reset_matplotlib():
    yield
    plt = pytest.importorskip("matplotlib.pyplot")
    import matplotlib as mpl

    mpl.use("Agg")
    plt.close("all")


def test_healpix_vertices():
    plt = pytest.importorskip("matplotlib.pyplot")
    depth = 3
    ipix = np.array([10, 11])
    fig = plt.figure()
    wcs = WCS(
        fig,
        fov=DEFAULT_FOV,
        center=DEFAULT_CENTER,
        coordsys=DEFAULT_COORDSYS,
        rotation=DEFAULT_ROTATION,
        projection=DEFAULT_PROJECTION,
    ).w
    paths, codes = _compute_healpix_vertices(depth, ipix, wcs)
    mocpy_paths, mocpy_codes = fill.compute_healpix_vertices(depth, ipix, wcs)
    np.testing.assert_array_equal(paths, mocpy_paths)
    np.testing.assert_array_equal(codes, mocpy_codes)


def test_healpix_vertices_step():
    plt = pytest.importorskip("matplotlib.pyplot")
    from matplotlib.path import Path

    depth = 1
    ipix = np.array([10, 11])
    fig = plt.figure()
    step = 4
    wcs = WCS(
        fig,
        fov=DEFAULT_FOV,
        center=DEFAULT_CENTER,
        coordsys=DEFAULT_COORDSYS,
        rotation=DEFAULT_ROTATION,
        projection=DEFAULT_PROJECTION,
    ).w
    paths, codes = _compute_healpix_vertices(depth, ipix, wcs, step=step)
    # checks the codes match the expected matplotlib path codes
    np.testing.assert_array_equal(
        codes, np.tile(np.array([Path.MOVETO] + [Path.LINETO] * (step * 4 - 1) + [Path.CLOSEPOLY]), len(ipix))
    )
    mocpy_paths, _ = fill.compute_healpix_vertices(depth, ipix, wcs)
    # mocpy only generates path points at the healpix corner vertices. So we subsample our generated vertices
    # to check the corners match the expected mocpy generated ones
    first_path_vertex_indices = np.array([0, step, 2 * step, 3 * step, 4 * step])
    start_path_index = np.array(([0] * 5) + ([first_path_vertex_indices[-1] + 1] * 5))
    vertex_indices = start_path_index + np.tile(first_path_vertex_indices, len(ipix))
    np.testing.assert_array_equal(paths[vertex_indices], mocpy_paths)


def test_plot_healpix_pixels():
    pytest.importorskip("matplotlib.pyplot")

    from astropy.visualization.wcsaxes.frame import EllipticalFrame
    from matplotlib.colors import Normalize
    from matplotlib.pyplot import get_cmap

    order = 3
    length = 10
    ipix = np.arange(length)
    pix_map = np.arange(length)
    depth = np.full(length, fill_value=order)
    fig, ax = plot_healpix_map(pix_map, ipix=ipix, depth=depth)
    assert len(ax.collections) > 0
    col = ax.collections[0]
    paths = col.get_paths()
    assert len(paths) == length
    assert col.get_cmap() == get_cmap(DEFAULT_CMAP_NAME)
    assert isinstance(col.norm, Normalize)
    assert col.norm.vmin == min(pix_map)
    assert col.norm.vmax == max(pix_map)
    assert col.colorbar is not None
    assert col.colorbar.cmap == get_cmap(DEFAULT_CMAP_NAME)
    assert col.colorbar.norm == col.norm
    wcs = WCS(
        fig,
        fov=DEFAULT_FOV,
        center=DEFAULT_CENTER,
        coordsys=DEFAULT_COORDSYS,
        rotation=DEFAULT_ROTATION,
        projection=DEFAULT_PROJECTION,
    ).w
    for path, ipix in zip(paths, ipix):
        verts, codes = _compute_healpix_vertices(order, np.array([ipix]), wcs)
        np.testing.assert_array_equal(path.vertices, verts)
        np.testing.assert_array_equal(path.codes, codes)
    np.testing.assert_array_equal(col.get_array(), pix_map)
    assert ax.frame_class == EllipticalFrame


def test_plot_healpix_pixels_different_order():
    pytest.importorskip("matplotlib.pyplot")

    order = 6
    length = 1000
    ipix = np.arange(length)
    pix_map = np.arange(length)
    depth = np.full(length, fill_value=order)
    fig, ax = plot_healpix_map(pix_map, ipix=ipix, depth=depth)
    assert len(ax.collections) > 0
    col = ax.collections[0]
    paths = col.get_paths()
    assert len(paths) == length
    wcs = WCS(
        fig,
        fov=DEFAULT_FOV,
        center=DEFAULT_CENTER,
        coordsys=DEFAULT_COORDSYS,
        rotation=DEFAULT_ROTATION,
        projection=DEFAULT_PROJECTION,
    ).w

    all_verts, all_codes = _compute_healpix_vertices(order, ipix, wcs)
    for i, (path, ipix) in enumerate(zip(paths, ipix)):
        verts, codes = all_verts[i * 5 : (i + 1) * 5], all_codes[i * 5 : (i + 1) * 5]
        np.testing.assert_array_equal(path.vertices, verts)
        np.testing.assert_array_equal(path.codes, codes)
    np.testing.assert_array_equal(col.get_array(), pix_map)


def test_order_0_pixel_plots_with_step():
    pytest.importorskip("matplotlib.pyplot")

    map_value = 0.5
    order_0_pix = 4
    ipix = np.array([order_0_pix])
    pix_map = np.array([map_value])
    depth = np.array([0])
    fig, ax = plot_healpix_map(pix_map, ipix=ipix, depth=depth)
    assert len(ax.collections) > 0
    col = ax.collections[0]
    paths = col.get_paths()
    length = 1
    assert len(paths) == length
    wcs = WCS(
        fig,
        fov=DEFAULT_FOV,
        center=DEFAULT_CENTER,
        coordsys=DEFAULT_COORDSYS,
        rotation=DEFAULT_ROTATION,
        projection=DEFAULT_PROJECTION,
    ).w
    all_verts, all_codes = _compute_healpix_vertices(0, ipix, wcs, step=2**3)
    # assert the number of vertices == number of pixels * 4 sides per pixel * steps per side + 1 for the
    # close polygon
    assert len(all_verts) == len(ipix) * 4 * (2**3) + 1
    np.testing.assert_array_equal(paths[0].vertices, all_verts)
    np.testing.assert_array_equal(paths[0].codes, all_codes)
    np.testing.assert_array_equal(col.get_array(), np.full(length, fill_value=map_value))


def test_edge_pixels_split_to_order_7():
    pytest.importorskip("matplotlib.pyplot")

    map_value = 0.5
    order_0_pix = 2
    ipix = np.array([order_0_pix])
    pix_map = np.array([map_value])
    depth = np.array([0])
    fig, ax = plot_healpix_map(pix_map, ipix=ipix, depth=depth)
    assert len(ax.collections) > 0

    # Generate a dictionary of pixel indices that have sides that align with the meridian at ra = 180deg, the
    # right edge of the plot
    edge_pixels = {0: [order_0_pix]}
    for iter_ord in range(1, 8):
        edge_pixels[iter_ord] = [p * 4 + i for p in edge_pixels[iter_ord - 1] for i in (2, 3)]

    # Generate a dictionary of subpixels of the order 0 pixel that are not on the edge of the plot, i.e. the
    # pixels that should be in the culled plot
    non_edge_pixels = {}
    pixels_ord1 = np.arange(4 * order_0_pix, 4 * (order_0_pix + 1))
    non_edge_pixels[1] = pixels_ord1[~np.isin(pixels_ord1, edge_pixels[1])]
    for iter_ord in range(2, 8):
        pixels_ord = np.concatenate([np.arange(4 * pix, 4 * (pix + 1)) for pix in edge_pixels[iter_ord - 1]])
        non_edge_pixels[iter_ord] = pixels_ord[~np.isin(pixels_ord, edge_pixels[iter_ord])]
    col = ax.collections[0]
    paths = col.get_paths()

    # Check that the plotted paths match the non_edge_pixels generated
    length = sum(len(x) for x in non_edge_pixels.values())
    assert len(paths) == length
    wcs = WCS(
        fig,
        fov=DEFAULT_FOV,
        center=DEFAULT_CENTER,
        coordsys=DEFAULT_COORDSYS,
        rotation=DEFAULT_ROTATION,
        projection=DEFAULT_PROJECTION,
    ).w
    ords = np.concatenate([np.full(len(x), fill_value=o) for o, x in non_edge_pixels.items()])
    pixels = np.concatenate([np.array(x) for _, x in non_edge_pixels.items()])
    for path, iter_ord, pix in zip(paths, ords, pixels):
        step = 1 if iter_ord >= 3 else 2 ** (3 - iter_ord)
        verts, codes = _compute_healpix_vertices(iter_ord, np.array([pix]), wcs, step=step)
        np.testing.assert_array_equal(path.vertices, verts)
        np.testing.assert_array_equal(path.codes, codes)
    np.testing.assert_array_equal(col.get_array(), np.full(length, fill_value=map_value))


def test_cull_from_pixel_map():
    plt = pytest.importorskip("matplotlib.pyplot")

    order = 3
    ipix = np.arange(12 * 4**order)
    pix_map = np.arange(12 * 4**order)
    map_dict = {order: (ipix, pix_map)}
    fig = plt.figure(figsize=(10, 5))
    wcs = WCS(
        fig,
        fov=DEFAULT_FOV,
        center=DEFAULT_CENTER,
        coordsys=DEFAULT_COORDSYS,
        rotation=DEFAULT_ROTATION,
        projection=DEFAULT_PROJECTION,
    ).w
    culled_dict = _cull_from_pixel_map(map_dict, wcs)
    mocpy_culled = from_moc({str(order): ipix}, wcs)
    for iter_ord, (pixels, m) in culled_dict.items():
        np.testing.assert_array_equal(pixels, mocpy_culled[str(iter_ord)])
        map_indices = pixels >> (2 * (iter_ord - order))
        np.testing.assert_array_equal(m, pix_map[map_indices])


@pytest.mark.parametrize("ipix_dtype", [np.int32, np.int64, np.uint32, np.uint64])
@pytest.mark.parametrize("val_dtype", [np.int32, np.int64, np.float32, np.float64])
def test_cull_from_pixel_map_dtype_combinations(ipix_dtype, val_dtype):
    plt = pytest.importorskip("matplotlib.pyplot")

    order = 5
    ipix = np.arange(12 * 4**order, dtype=ipix_dtype)
    pix_map = np.arange(12 * 4**order, dtype=val_dtype)
    map_dict = {order: (ipix, pix_map)}
    fig = plt.figure(figsize=(10, 5))
    wcs = WCS(
        fig,
        fov=DEFAULT_FOV,
        center=DEFAULT_CENTER,
        coordsys=DEFAULT_COORDSYS,
        rotation=DEFAULT_ROTATION,
        projection=DEFAULT_PROJECTION,
    ).w
    culled_dict = _cull_from_pixel_map(map_dict, wcs)
    assert isinstance(culled_dict, dict)
    for _ord, (pixels, vals) in culled_dict.items():
        assert pixels.dtype == ipix_dtype
        assert vals.dtype == val_dtype


def test_fov_moc():
    plt = pytest.importorskip("matplotlib.pyplot")

    fig = plt.figure(figsize=(10, 5))
    fov = (20 * u.deg, 10 * u.deg)
    center = SkyCoord(10, 10, unit="deg", frame="icrs")
    wcs = WCS(
        fig,
        fov=fov,
        center=center,
        coordsys=DEFAULT_COORDSYS,
        rotation=DEFAULT_ROTATION,
        projection=DEFAULT_PROJECTION,
    ).w
    fov_moc = _get_fov_moc_from_wcs(wcs)
    fov_hp_order = hp.avgsize2order((fov[0]).value * 3600)
    assert fov_moc.max_order >= fov_hp_order
    ras_in = np.linspace(center.ra - (fov[0] / 2), center.ra + (fov[0] / 2))
    decs_in = np.linspace(center.dec - (fov[1] / 2), center.dec + (fov[1] / 2))
    assert np.all(fov_moc.contains_lonlat(ras_in, decs_in))
    ras_out = np.linspace(-180 * u.deg, center.ra - 3 * (fov[0]))
    decs_out = np.linspace(-90 * u.deg, center.dec - 3 * (fov[1]))
    assert not np.any(fov_moc.contains_lonlat(ras_out, decs_out))


def test_fov_moc_small():
    plt = pytest.importorskip("matplotlib.pyplot")

    fig = plt.figure(figsize=(10, 5))
    fov = (20 * u.arcsec, 10 * u.arcsec)
    center = SkyCoord(10, 10, unit="deg", frame="icrs")
    wcs = WCS(
        fig,
        fov=fov,
        center=center,
        coordsys=DEFAULT_COORDSYS,
        rotation=DEFAULT_ROTATION,
        projection=DEFAULT_PROJECTION,
    ).w
    fov_moc = _get_fov_moc_from_wcs(wcs)
    fov_hp_order = hp.avgsize2order((fov[0]).value)
    assert fov_moc.max_order >= fov_hp_order
    ras_in = np.linspace(center.ra - (fov[0] / 2), center.ra + (fov[0] / 2))
    decs_in = np.linspace(center.dec - (fov[1] / 2), center.dec + (fov[1] / 2))
    assert np.all(fov_moc.contains_lonlat(ras_in, decs_in))
    ras_out = np.linspace(-180 * u.deg, center.ra - 3 * (fov[0]))
    decs_out = np.linspace(-90 * u.deg, center.dec - 3 * (fov[1]))
    assert not np.any(fov_moc.contains_lonlat(ras_out, decs_out))


def test_cull_to_fov():
    plt = pytest.importorskip("matplotlib.pyplot")

    order = 4
    ipix = np.arange(12 * 4**order)
    pix_map = np.arange(12 * 4**order)
    map_dict = {order: (ipix, pix_map)}
    fig = plt.figure(figsize=(10, 5))
    wcs = WCS(
        fig,
        fov=(20 * u.deg, 10 * u.deg),
        center=DEFAULT_CENTER,
        coordsys=DEFAULT_COORDSYS,
        rotation=DEFAULT_ROTATION,
        projection=DEFAULT_PROJECTION,
    ).w
    culled_dict = _cull_to_fov(map_dict, wcs)
    moc = MOC.from_healpix_cells(ipix, np.full(ipix.shape, fill_value=order), max_depth=order)
    mocpy_culled = build_plotting_moc(moc, wcs)
    for iter_ord, (pixels, m) in culled_dict.items():
        for p in pixels:
            assert (
                len(
                    MOC.from_healpix_cells(np.array([p]), np.array([iter_ord]), max_depth=iter_ord)
                    .intersection(mocpy_culled)
                    .to_depth29_ranges
                )
                > 0
            )
        ord_ipix = np.arange(12 * 4**iter_ord)
        ord_non_pixels = ord_ipix[~np.isin(ord_ipix, pixels)]
        for p in ord_non_pixels:
            assert (
                len(
                    MOC.from_healpix_cells(np.array([p]), np.array([iter_ord]), max_depth=iter_ord)
                    .intersection(mocpy_culled)
                    .to_depth29_ranges
                )
                == 0
            )
        map_indices = pixels >> (2 * (iter_ord - order))
        np.testing.assert_array_equal(m, pix_map[map_indices])


def test_cull_to_fov_averages_high_order():
    plt = pytest.importorskip("matplotlib.pyplot")

    order = 10
    ipix = np.arange(12 * 4**order)
    pix_map = np.arange(12 * 4**order)
    map_dict = {order: (ipix, pix_map)}
    fig = plt.figure(figsize=(10, 5))
    wcs = WCS(
        fig,
        fov=DEFAULT_FOV,
        center=DEFAULT_CENTER,
        coordsys=DEFAULT_COORDSYS,
        rotation=DEFAULT_ROTATION,
        projection=DEFAULT_PROJECTION,
    ).w
    culled_dict = _cull_to_fov(map_dict, wcs)
    # Get the WCS cdelt giving the deg.px^(-1) resolution.
    cdelt = wcs.wcs.cdelt
    # Convert in rad.px^(-1)
    cdelt = np.abs((2 * np.pi / 360) * cdelt[0])
    # Get the minimum depth such as the resolution of a cell is contained in 1px.
    depth_res = int(np.floor(np.log2(np.sqrt(np.pi / 3) / cdelt)))
    depth_res = max(depth_res, 0)
    assert depth_res < order

    for iter_ord, (pixels, merged_values) in culled_dict.items():
        assert iter_ord == depth_res
        assert np.all(np.isin(ipix >> (2 * (order - depth_res)), pixels))
        map_indices = pixels << (2 * (order - depth_res))
        # pix_map is arange, so the mean of a merged pixel's consecutive children is first + (n - 1) / 2
        n_children = 4 ** (order - depth_res)
        np.testing.assert_allclose(merged_values, pix_map[map_indices] + (n_children - 1) / 2)


def test_cull_to_fov_keeps_sparse_values():
    """A map with a few non-zero cells keeps them when merged, instead of sampling them away."""
    plt = pytest.importorskip("matplotlib.pyplot")

    order = 10
    pix_map = np.zeros(12 * 4**order)
    # Set the last child of a few order-0 pixels, never the first child of any merged pixel.
    nonzero = (np.arange(12) + 1) * 4**order - 1
    pix_map[nonzero] = 100.0
    map_dict = {order: (np.arange(12 * 4**order), pix_map)}
    fig = plt.figure(figsize=(10, 5))
    wcs = WCS(
        fig,
        fov=DEFAULT_FOV,
        center=DEFAULT_CENTER,
        coordsys=DEFAULT_COORDSYS,
        rotation=DEFAULT_ROTATION,
        projection=DEFAULT_PROJECTION,
    ).w
    culled_dict = _cull_to_fov(map_dict, wcs)
    ((merged_order, (_, merged_values)),) = culled_dict.items()
    assert (merged_values > 0).sum() == len(nonzero)
    # Averaging preserves the total: each merged value times its number of children sums to the original.
    n_children = 4 ** (order - merged_order)
    assert merged_values.sum() * n_children == pytest.approx(pix_map.sum())


def test_cull_to_fov_averages_multiple_orders():
    plt = pytest.importorskip("matplotlib.pyplot")

    depth = np.array([0, 5, 8, 10])
    ipix = np.array([10, 5, 4, 2])
    pix_map = np.array([1, 2, 3, 4])
    map_dict = {depth[i]: (ipix[[i]], pix_map[[i]]) for i in range(len(depth))}
    fig = plt.figure(figsize=(10, 5))
    wcs = WCS(
        fig,
        fov=DEFAULT_FOV,
        center=DEFAULT_CENTER,
        coordsys=DEFAULT_COORDSYS,
        rotation=DEFAULT_ROTATION,
        projection=DEFAULT_PROJECTION,
    ).w
    culled_dict = _cull_to_fov(map_dict, wcs)
    # Get the WCS cdelt giving the deg.px^(-1) resolution.
    cdelt = wcs.wcs.cdelt
    # Convert in rad.px^(-1)
    cdelt = np.abs((2 * np.pi / 360) * cdelt[0])
    # Get the minimum depth such as the resolution of a cell is contained in 1px.
    depth_res = int(np.floor(np.log2(np.sqrt(np.pi / 3) / cdelt)))
    depth_res = max(depth_res, 0)
    assert depth_res < max(depth)

    assert list(culled_dict.keys()) == [0, 5, depth_res]

    assert culled_dict[0] == (np.array([10]), np.array([1]))
    assert culled_dict[5] == (np.array([5]), np.array([2]))
    small_pixels_map = pix_map[2:]
    small_pixels_converted = ipix[2:] >> (2 * (depth[2:] - depth_res))
    small_pixels_argsort = np.argsort(small_pixels_converted)
    assert np.all(culled_dict[depth_res][0] == small_pixels_converted[small_pixels_argsort])
    assert np.all(culled_dict[depth_res][1] == small_pixels_map[small_pixels_argsort])


def test_plot_healpix_map():
    pytest.importorskip("matplotlib.pyplot")

    order = 1
    ipix = np.arange(12 * 4**order)
    pix_map = np.arange(12 * 4**order)
    fig, ax = plot_healpix_map(pix_map)
    assert len(ax.collections) > 0
    col = ax.collections[0]
    paths = col.get_paths()
    wcs = WCS(
        fig,
        fov=DEFAULT_FOV,
        center=DEFAULT_CENTER,
        coordsys=DEFAULT_COORDSYS,
        rotation=DEFAULT_ROTATION,
        projection=DEFAULT_PROJECTION,
    ).w
    map_dict = {order: (ipix, pix_map)}
    culled_dict = _cull_from_pixel_map(map_dict, wcs)
    all_vals = []
    start_i = 0
    for iter_ord, (pixels, pix_map) in culled_dict.items():
        step = 1 if iter_ord >= 3 else 2 ** (3 - iter_ord)
        vert_len = step * 4 + 1
        all_verts, all_codes = _compute_healpix_vertices(iter_ord, pixels, wcs, step=step)
        for i, _ in enumerate(pixels):
            verts, codes = (
                all_verts[i * vert_len : (i + 1) * vert_len],
                all_codes[i * vert_len : (i + 1) * vert_len],
            )
            path = paths[start_i + i]
            np.testing.assert_array_equal(path.vertices, verts)
            np.testing.assert_array_equal(path.codes, codes)
        all_vals.append(pix_map)
        start_i += len(pixels)
    assert start_i == len(paths)
    np.testing.assert_array_equal(np.concatenate(all_vals), col.get_array())


def test_plot_wcs_params():
    pytest.importorskip("matplotlib.pyplot")

    from astropy.visualization.wcsaxes.frame import RectangularFrame

    order = 3
    length = 10
    ipix = np.arange(length)
    pix_map = np.arange(length)
    depth = np.full(length, fill_value=order)
    fig, ax = plot_healpix_map(
        pix_map,
        ipix=ipix,
        depth=depth,
        fov=(100 * u.deg, 50 * u.deg),
        center=SkyCoord(10, 10, unit="deg", frame="icrs"),
        projection="AIT",
    )
    assert len(ax.collections) > 0
    col = ax.collections[0]
    paths = col.get_paths()
    assert len(paths) == length
    wcs = WCS(
        fig,
        fov=(100 * u.deg, 50 * u.deg),
        center=SkyCoord(10, 10, unit="deg", frame="icrs"),
        coordsys=DEFAULT_COORDSYS,
        rotation=DEFAULT_ROTATION,
        projection="AIT",
    ).w
    for path, ipix in zip(paths, np.arange(len(pix_map))):
        verts, codes = _compute_healpix_vertices(order, np.array([ipix]), wcs)
        np.testing.assert_array_equal(path.vertices, verts)
        np.testing.assert_array_equal(path.codes, codes)
    np.testing.assert_array_equal(col.get_array(), pix_map)
    assert ax.get_transform("icrs") is not None
    assert ax.frame_class == RectangularFrame


def test_plot_wcs_params_frame():
    pytest.importorskip("matplotlib.pyplot")

    from astropy.visualization.wcsaxes.frame import EllipticalFrame

    order = 3
    length = 10
    ipix = np.arange(length)
    pix_map = np.arange(length)
    depth = np.full(length, fill_value=order)
    fig, ax = plot_healpix_map(
        pix_map,
        ipix=ipix,
        depth=depth,
        fov=(100 * u.deg, 50 * u.deg),
        center=SkyCoord(10, 10, unit="deg", frame="icrs"),
        projection="AIT",
        frame_class=EllipticalFrame,
    )
    assert len(ax.collections) > 0
    col = ax.collections[0]
    paths = col.get_paths()
    assert len(paths) == length
    wcs = WCS(
        fig,
        fov=(100 * u.deg, 50 * u.deg),
        center=SkyCoord(10, 10, unit="deg", frame="icrs"),
        coordsys=DEFAULT_COORDSYS,
        rotation=DEFAULT_ROTATION,
        projection="AIT",
    ).w
    for path, ipix in zip(paths, np.arange(len(pix_map))):
        verts, codes = _compute_healpix_vertices(order, np.array([ipix]), wcs)
        np.testing.assert_array_equal(path.vertices, verts)
        np.testing.assert_array_equal(path.codes, codes)
    np.testing.assert_array_equal(col.get_array(), pix_map)
    assert ax.get_transform("icrs") is not None
    assert ax.frame_class == EllipticalFrame


def test_plot_fov_culling():
    pytest.importorskip("matplotlib.pyplot")

    from astropy.visualization.wcsaxes.frame import RectangularFrame

    order = 3
    length = 10
    ipix = np.arange(length)
    pix_map = np.arange(length)
    depth = np.full(length, fill_value=order)
    fig, ax = plot_healpix_map(
        pix_map,
        ipix=ipix,
        depth=depth,
        fov=(30 * u.deg, 20 * u.deg),
        center=SkyCoord(10, 10, unit="deg", frame="icrs"),
        projection="AIT",
    )
    assert len(ax.collections) > 0
    col = ax.collections[0]
    paths = col.get_paths()
    wcs = WCS(
        fig,
        fov=(30 * u.deg, 20 * u.deg),
        center=SkyCoord(10, 10, unit="deg", frame="icrs"),
        coordsys=DEFAULT_COORDSYS,
        rotation=DEFAULT_ROTATION,
        projection="AIT",
    ).w
    map_dict = {order: (ipix, pix_map)}
    culled_dict = _cull_to_fov(map_dict, wcs)
    all_vals = []
    start_i = 0
    for iter_ord, (pixels, pix_map) in culled_dict.items():
        all_verts, all_codes = _compute_healpix_vertices(iter_ord, pixels, wcs)
        for i, _ in enumerate(pixels):
            verts, codes = all_verts[i * 5 : (i + 1) * 5], all_codes[i * 5 : (i + 1) * 5]
            path = paths[start_i + i]
            np.testing.assert_array_equal(path.vertices, verts)
            np.testing.assert_array_equal(path.codes, codes)
        all_vals.append(pix_map)
        start_i += len(pixels)
    assert start_i == len(paths)
    np.testing.assert_array_equal(np.concatenate(all_vals), col.get_array())
    assert ax.get_transform("icrs") is not None
    assert ax.frame_class == RectangularFrame


def test_plot_wcs():
    plt = pytest.importorskip("matplotlib.pyplot")

    order = 3
    length = 10
    ipix = np.arange(length)
    pix_map = np.arange(length)
    depth = np.full(length, fill_value=order)
    fig = plt.figure(figsize=(10, 5))
    wcs = WCS(
        fig,
        fov=(100 * u.deg, 50 * u.deg),
        center=SkyCoord(10, 10, unit="deg", frame="icrs"),
        coordsys=DEFAULT_COORDSYS,
        rotation=DEFAULT_ROTATION,
        projection="AIT",
    ).w
    fig2, ax = plot_healpix_map(pix_map, ipix=ipix, depth=depth, fig=fig, wcs=wcs)
    assert fig2 is fig
    assert len(ax.collections) > 0
    col = ax.collections[0]
    paths = col.get_paths()
    assert len(paths) == length
    for path, ipix in zip(paths, np.arange(len(pix_map))):
        verts, codes = _compute_healpix_vertices(order, np.array([ipix]), wcs)
        np.testing.assert_array_equal(path.vertices, verts)
        np.testing.assert_array_equal(path.codes, codes)
    np.testing.assert_array_equal(col.get_array(), pix_map)
    assert ax.get_transform("icrs") is not None


def test_plot_wcs_and_ax():
    plt = pytest.importorskip("matplotlib.pyplot")

    from astropy.visualization.wcsaxes.frame import EllipticalFrame

    order = 3
    length = 10
    ipix = np.arange(length)
    pix_map = np.arange(length)
    depth = np.full(length, fill_value=order)
    fig = plt.figure(figsize=(10, 5))
    wcs = WCS(
        fig,
        fov=(100 * u.deg, 50 * u.deg),
        center=SkyCoord(10, 10, unit="deg", frame="icrs"),
        coordsys=DEFAULT_COORDSYS,
        rotation=DEFAULT_ROTATION,
        projection="AIT",
    ).w
    ax = fig.add_subplot(1, 1, 1, projection=wcs, frame_class=EllipticalFrame)
    assert len(ax.collections) == 0
    fig2, ax2 = plot_healpix_map(pix_map, ipix=ipix, depth=depth, fig=fig, wcs=wcs, ax=ax)
    assert fig2 is fig
    assert ax2 is ax
    assert len(ax.collections) > 0
    col = ax.collections[0]
    paths = col.get_paths()
    assert len(paths) == length
    for path, ipix in zip(paths, np.arange(len(pix_map))):
        verts, codes = _compute_healpix_vertices(order, np.array([ipix]), wcs)
        np.testing.assert_array_equal(path.vertices, verts)
        np.testing.assert_array_equal(path.codes, codes)
    np.testing.assert_array_equal(col.get_array(), pix_map)
    assert ax.get_transform("icrs") is not None


def test_plot_ax_no_wcs():
    plt = pytest.importorskip("matplotlib.pyplot")

    from astropy.visualization.wcsaxes.frame import EllipticalFrame

    order = 3
    length = 10
    ipix = np.arange(length)
    pix_map = np.arange(length)
    depth = np.full(length, fill_value=order)
    fig = plt.figure(figsize=(10, 5))
    wcs = WCS(
        fig,
        fov=(100 * u.deg, 50 * u.deg),
        center=SkyCoord(10, 10, unit="deg", frame="icrs"),
        coordsys=DEFAULT_COORDSYS,
        rotation=DEFAULT_ROTATION,
        projection="AIT",
    ).w
    ax = fig.add_subplot(1, 1, 1, projection=wcs, frame_class=EllipticalFrame)
    assert len(ax.collections) == 0
    fig2, ax2 = plot_healpix_map(pix_map, ipix=ipix, depth=depth, fig=fig, ax=ax)
    assert fig2 is fig
    assert ax2 is ax
    assert len(ax.collections) > 0
    col = ax.collections[0]
    paths = col.get_paths()
    assert len(paths) == length
    for path, ipix in zip(paths, np.arange(len(pix_map))):
        verts, codes = _compute_healpix_vertices(order, np.array([ipix]), wcs)
        np.testing.assert_array_equal(path.vertices, verts)
        np.testing.assert_array_equal(path.codes, codes)
    np.testing.assert_array_equal(col.get_array(), pix_map)
    assert ax.get_transform("icrs") is not None


def test_plot_cmaps():
    pytest.importorskip("matplotlib.pyplot")

    from matplotlib.pyplot import get_cmap

    order = 3
    length = 10
    cmap_name = "plasma"
    ipix = np.arange(length)
    pix_map = np.arange(length)
    depth = np.full(length, fill_value=order)
    fig, ax = plot_healpix_map(pix_map, ipix=ipix, depth=depth, cmap=cmap_name)
    assert len(ax.collections) > 0
    col = ax.collections[0]
    paths = col.get_paths()
    assert col.get_cmap() == get_cmap(cmap_name)
    assert col.colorbar is not None
    assert col.colorbar.cmap == get_cmap(cmap_name)
    assert len(paths) == length
    wcs = WCS(
        fig,
        fov=DEFAULT_FOV,
        center=DEFAULT_CENTER,
        coordsys=DEFAULT_COORDSYS,
        rotation=DEFAULT_ROTATION,
        projection=DEFAULT_PROJECTION,
    ).w
    for path, ipix in zip(paths, np.arange(len(pix_map))):
        verts, codes = _compute_healpix_vertices(order, np.array([ipix]), wcs)
        np.testing.assert_array_equal(path.vertices, verts)
        np.testing.assert_array_equal(path.codes, codes)
    np.testing.assert_array_equal(col.get_array(), pix_map)

    ipix = np.arange(length)
    pix_map = np.arange(length)
    depth = np.full(length, fill_value=order)
    fig, ax = plot_healpix_map(pix_map, ipix=ipix, depth=depth, cmap=get_cmap(cmap_name))
    assert len(ax.collections) > 0
    col = ax.collections[0]
    paths = col.get_paths()
    assert col.get_cmap() == get_cmap(cmap_name)
    assert col.colorbar is not None
    assert col.colorbar.cmap == get_cmap(cmap_name)
    assert len(paths) == length
    for path, ipix in zip(paths, np.arange(len(pix_map))):
        verts, codes = _compute_healpix_vertices(order, np.array([ipix]), wcs)
        np.testing.assert_array_equal(path.vertices, verts)
        np.testing.assert_array_equal(path.codes, codes)
    np.testing.assert_array_equal(col.get_array(), pix_map)


def test_plot_norm():
    pytest.importorskip("matplotlib.pyplot")
    from matplotlib.colors import LogNorm

    order = 3
    length = 10
    norm = LogNorm()
    ipix = np.arange(length)
    pix_map = np.arange(length)
    depth = np.full(length, fill_value=order)
    fig, ax = plot_healpix_map(pix_map, ipix=ipix, depth=depth, norm=norm)
    assert len(ax.collections) > 0
    col = ax.collections[0]
    paths = col.get_paths()
    assert col.norm == norm
    assert col.colorbar is not None
    assert col.colorbar.norm == norm
    assert len(paths) == length
    wcs = WCS(
        fig,
        fov=DEFAULT_FOV,
        center=DEFAULT_CENTER,
        coordsys=DEFAULT_COORDSYS,
        rotation=DEFAULT_ROTATION,
        projection=DEFAULT_PROJECTION,
    ).w
    for path, ipix in zip(paths, np.arange(len(pix_map))):
        verts, codes = _compute_healpix_vertices(order, np.array([ipix]), wcs)
        np.testing.assert_array_equal(path.vertices, verts)
        np.testing.assert_array_equal(path.codes, codes)
    np.testing.assert_array_equal(col.get_array(), pix_map)


def test_plot_no_cbar():
    pytest.importorskip("matplotlib.pyplot")

    order = 3
    length = 10
    ipix = np.arange(length)
    pix_map = np.arange(length)
    depth = np.full(length, fill_value=order)
    fig, ax = plot_healpix_map(pix_map, ipix=ipix, depth=depth, cbar=False)
    assert len(ax.collections) > 0
    col = ax.collections[0]
    assert col.colorbar is None
    paths = col.get_paths()
    assert len(paths) == length
    wcs = WCS(
        fig,
        fov=DEFAULT_FOV,
        center=DEFAULT_CENTER,
        coordsys=DEFAULT_COORDSYS,
        rotation=DEFAULT_ROTATION,
        projection=DEFAULT_PROJECTION,
    ).w
    for path, ipix in zip(paths, np.arange(len(pix_map))):
        verts, codes = _compute_healpix_vertices(order, np.array([ipix]), wcs)
        np.testing.assert_array_equal(path.vertices, verts)
        np.testing.assert_array_equal(path.codes, codes)
    np.testing.assert_array_equal(col.get_array(), pix_map)


def test_plot_kwargs():
    pytest.importorskip("matplotlib.pyplot")

    order = 3
    length = 10
    label = "test"
    ipix = np.arange(length)
    pix_map = np.arange(length)
    depth = np.full(length, fill_value=order)
    fig, ax = plot_healpix_map(pix_map, ipix=ipix, depth=depth, label=label)
    assert len(ax.collections) > 0
    col = ax.collections[0]
    assert col.get_label() == label
    paths = col.get_paths()
    assert len(paths) == length
    wcs = WCS(
        fig,
        fov=DEFAULT_FOV,
        center=DEFAULT_CENTER,
        coordsys=DEFAULT_COORDSYS,
        rotation=DEFAULT_ROTATION,
        projection=DEFAULT_PROJECTION,
    ).w
    for path, ipix in zip(paths, np.arange(len(pix_map))):
        verts, codes = _compute_healpix_vertices(order, np.array([ipix]), wcs)
        np.testing.assert_array_equal(path.vertices, verts)
        np.testing.assert_array_equal(path.codes, codes)
    np.testing.assert_array_equal(col.get_array(), pix_map)


def test_plot_healpix_map_types():
    """Pass healpix map, using various list-like types."""
    pytest.importorskip("matplotlib.pyplot")

    # First, use all numpy arrays to get the golden value.
    length = 192
    pix_map_np = np.arange(length)
    _, ax = plot_healpix_map(pix_map_np)
    num_np_paths = len(ax.collections[0].get_paths())

    pix_map = list(np.arange(length))
    _, ax = plot_healpix_map(pix_map)
    assert len(ax.collections) > 0
    assert len(ax.collections[0].get_paths()) == num_np_paths

    order = 2
    ipix = list(np.arange(length))
    pix_map = list(range(0, length))
    depth = list(np.full(length, fill_value=order))
    _, ax = plot_healpix_map(pix_map, ipix=ipix, depth=depth)
    assert len(ax.collections) > 0
    assert len(ax.collections[0].get_paths()) == num_np_paths

    ipix = pd.Series(range(0, length))
    pix_map = range(0, length)
    depth = pd.Series(np.full(length, fill_value=order))
    _, ax = plot_healpix_map(pix_map, ipix=ipix, depth=depth)
    assert len(ax.collections) > 0
    assert len(ax.collections[0].get_paths()) == num_np_paths


def test_plot_existing_fig():
    plt = pytest.importorskip("matplotlib.pyplot")

    order = 3
    length = 10
    ipix = np.arange(length)
    pix_map = np.arange(length)
    depth = np.full(length, fill_value=order)
    fig = plt.figure()
    assert len(fig.axes) == 0
    fig_ret, ax_ret = plot_healpix_map(pix_map, ipix=ipix, depth=depth)
    assert fig is fig_ret
    ax = fig.get_axes()[0]
    assert ax is ax_ret
    assert len(ax.collections) > 0
    col = ax.collections[0]
    paths = col.get_paths()
    assert len(paths) == length
    wcs = WCS(
        fig,
        fov=DEFAULT_FOV,
        center=DEFAULT_CENTER,
        coordsys=DEFAULT_COORDSYS,
        rotation=DEFAULT_ROTATION,
        projection=DEFAULT_PROJECTION,
    ).w
    for path, ipix in zip(paths, np.arange(len(pix_map))):
        verts, codes = _compute_healpix_vertices(order, np.array([ipix]), wcs)
        np.testing.assert_array_equal(path.vertices, verts)
        np.testing.assert_array_equal(path.codes, codes)
    np.testing.assert_array_equal(col.get_array(), pix_map)


def test_plot_existing_wcsaxes():
    plt = pytest.importorskip("matplotlib.pyplot")

    order = 3
    length = 10
    ipix = np.arange(length)
    pix_map = np.arange(length)
    depth = np.full(length, fill_value=order)
    fig = plt.figure()
    wcs = WCS(
        fig,
        fov=DEFAULT_FOV,
        center=DEFAULT_CENTER,
        coordsys=DEFAULT_COORDSYS,
        rotation=DEFAULT_ROTATION,
        projection=DEFAULT_PROJECTION,
    ).w
    ax = fig.add_subplot(1, 1, 1, projection=wcs)
    assert len(fig.axes) == 1
    assert len(ax.collections) == 0
    fig_ret, ax_ret = plot_healpix_map(pix_map, ipix=ipix, depth=depth)
    assert fig is fig_ret
    assert ax is ax_ret
    assert len(ax.collections) > 0
    col = ax.collections[0]
    paths = col.get_paths()
    assert len(paths) == length
    for path, ipix in zip(paths, np.arange(len(pix_map))):
        verts, codes = _compute_healpix_vertices(order, np.array([ipix]), wcs)
        np.testing.assert_array_equal(path.vertices, verts)
        np.testing.assert_array_equal(path.codes, codes)
    np.testing.assert_array_equal(col.get_array(), pix_map)


def test_plot_existing_wrong_axes():
    plt = pytest.importorskip("matplotlib.pyplot")

    order = 3
    length = 10
    ipix = np.arange(length)
    pix_map = np.arange(length)
    depth = np.full(length, fill_value=order)
    fig = plt.figure()
    ax = fig.add_subplot(1, 1, 1)
    assert len(fig.axes) == 1
    assert len(ax.collections) == 0
    with pytest.warns(match="WCSAxes"):
        fig_ret, ax_ret = plot_healpix_map(pix_map, ipix=ipix, depth=depth)
    assert fig is not fig_ret
    assert ax is not ax_ret
    assert len(ax.collections) == 0
    assert len(ax_ret.collections) == 1
    col = ax_ret.collections[0]
    paths = col.get_paths()
    wcs = WCS(
        fig_ret,
        fov=DEFAULT_FOV,
        center=DEFAULT_CENTER,
        coordsys=DEFAULT_COORDSYS,
        rotation=DEFAULT_ROTATION,
        projection=DEFAULT_PROJECTION,
    ).w
    assert len(paths) == length
    for path, ipix in zip(paths, np.arange(len(pix_map))):
        verts, codes = _compute_healpix_vertices(order, np.array([ipix]), wcs)
        np.testing.assert_array_equal(path.vertices, verts)
        np.testing.assert_array_equal(path.codes, codes)
    np.testing.assert_array_equal(col.get_array(), pix_map)


@pytest.mark.timeout(20)
def test_catalog_plot_density(small_sky_dir):
    """Test plotting pixel-density for on-disk catalog.
    Confirm plotting at lower order doesn't have a warning, and creates fewer plot paths."""
    pytest.importorskip("matplotlib.pyplot")

    small_sky_source_catalog = read_hats(small_sky_dir)
    _, ax = plot_density(small_sky_source_catalog)
    order10_col = ax.collections[0]
    order10_paths = order10_col.get_paths()
    assert "Angular density of catalog small_sky" == ax.get_title()
    # edgecolors default to "face", so they should match the face colors
    np.testing.assert_array_equal(order10_col.get_edgecolors(), order10_col.get_facecolors())

    _, ax = plot_density(small_sky_source_catalog, order=3)
    order3_col = ax.collections[-1]
    order3_paths = order3_col.get_paths()
    assert "Angular density of catalog small_sky" == ax.get_title()
    np.testing.assert_array_equal(order3_col.get_edgecolors(), order3_col.get_facecolors())

    assert len(order3_paths) < len(order10_paths)


@pytest.mark.timeout(20)
def test_catalog_plot_density_method(small_sky_dir):
    """Test plotting pixel-density through the catalog method."""
    pytest.importorskip("matplotlib.pyplot")

    small_sky_catalog = read_hats(small_sky_dir)
    _, ax = small_sky_catalog.plot_density()

    assert "Angular density of catalog small_sky" == ax.get_title()
    col = ax.collections[-1]
    np.testing.assert_array_equal(col.get_edgecolors(), col.get_facecolors())


@pytest.mark.timeout(20)
def test_collection_plot_density(small_sky_collection_dir):
    """Test plotting pixel-density for a collection, which plots its main catalog."""
    pytest.importorskip("matplotlib.pyplot")

    collection = read_hats(small_sky_collection_dir)
    _, ax = collection.plot_density()
    assert "Angular density of catalog small_sky_order1" == ax.get_title()

    _, ax = plot_density(collection)
    assert "Angular density of catalog small_sky_order1" == ax.get_title()


def test_catalog_plot_density_errors(small_sky_source_dir):
    pytest.importorskip("matplotlib.pyplot")

    small_sky_source_catalog = read_hats(small_sky_source_dir)
    with pytest.raises(ValueError, match="order should be less"):
        plot_density(small_sky_source_catalog, order=13)

    with pytest.raises(ValueError, match="not convertible"):
        plot_density(small_sky_source_catalog, unit="arcmin")

    with pytest.raises(ValueError, match="catalog required"):
        plot_density(None)


def test_catalog_plot_density_modified_catalog(small_sky_order1_catalog, small_sky_order1_pixels, caplog):
    """Test that plotting the density of a modified catalog warns, as the skymap is read from disk."""
    pytest.importorskip("matplotlib.pyplot")

    filtered_catalog = small_sky_order1_catalog.filter_from_pixel_list(small_sky_order1_pixels[:1])
    assert not filtered_catalog.unmodified

    with caplog.at_level(logging.WARNING):
        plot_density(filtered_catalog)
    assert "modified catalog" in caplog.text

    caplog.clear()
    with caplog.at_level(logging.WARNING):
        plot_density(small_sky_order1_catalog)
    assert caplog.text == ""


def test_plot_pixels_empty_region_or_no_remaining():
    mock_catalog = MagicMock()
    mock_catalog.catalog_name = "Test Empty Catalog"
    mock_catalog.get_healpix_pixels.return_value = []
    with pytest.raises(
        ValueError,
        match="No pixels to plot for 'Catalog pixel map - Test Empty Catalog'. Cannot generate plot.",
    ):
        plot_pixels(mock_catalog)

    empty_depth_ipix_d = {}
    mock_wcs = MagicMock()
    with pytest.raises(
        ValueError,
        match="No pixels remain. Cannot merge or plot an empty pixel map.",
    ):
        _merge_too_small_pixels(empty_depth_ipix_d, mock_wcs)


def test_catalog_plot(small_sky_order1_catalog):
    pytest.importorskip("matplotlib.pyplot")

    fig, ax = plot_pixels(small_sky_order1_catalog)
    pixels = sorted(small_sky_order1_catalog.get_healpix_pixels())
    col = ax.collections[0]
    paths = col.get_paths()
    assert len(paths) == len(pixels)
    wcs = WCS(
        fig,
        fov=DEFAULT_FOV,
        center=DEFAULT_CENTER,
        coordsys=DEFAULT_COORDSYS,
        rotation=DEFAULT_ROTATION,
        projection=DEFAULT_PROJECTION,
    ).w
    for p, path in zip(pixels, paths):
        step = 2 ** (3 - p.order)
        verts, codes = _compute_healpix_vertices(p.order, np.array([p.pixel]), wcs, step=step)
        np.testing.assert_array_equal(path.vertices, verts)
        np.testing.assert_array_equal(path.codes, codes)
    np.testing.assert_array_equal(col.get_array(), np.array([p.order for p in pixels]))
    assert ax.get_title() == f"Catalog pixel map - {small_sky_order1_catalog.catalog_name}"


def test_collection_plot_pixels(small_sky_collection_dir):
    """Test plotting pixels for a collection, which plots the pixels of its main catalog."""
    pytest.importorskip("matplotlib.pyplot")

    collection = read_hats(small_sky_collection_dir)
    orders = [pixel.order for pixel in sorted(collection.get_healpix_pixels())]
    _, ax = collection.plot_pixels()
    assert ax.get_title() == "Catalog pixel map - small_sky_order1"
    np.testing.assert_array_equal(ax.collections[-1].get_array(), orders)

    _, ax = plot_pixels(collection)
    assert ax.get_title() == "Catalog pixel map - small_sky_order1"
    np.testing.assert_array_equal(ax.collections[-1].get_array(), orders)


def test_catalog_plot_no_color_by_order(small_sky_order1_catalog):
    pytest.importorskip("matplotlib.pyplot")
    from matplotlib import colors

    fc = "white"
    ec = "black"
    fig, ax = plot_pixels(small_sky_order1_catalog, color_by_order=False, facecolor=fc, edgecolor=ec)
    pixels = sorted(small_sky_order1_catalog.get_healpix_pixels())
    col = ax.collections[0]
    paths = col.get_paths()
    assert len(paths) == len(pixels)
    wcs = WCS(
        fig,
        fov=DEFAULT_FOV,
        center=DEFAULT_CENTER,
        coordsys=DEFAULT_COORDSYS,
        rotation=DEFAULT_ROTATION,
        projection=DEFAULT_PROJECTION,
    ).w
    for p, path in zip(pixels, paths):
        step = 2 ** (3 - p.order)
        verts, codes = _compute_healpix_vertices(p.order, np.array([p.pixel]), wcs, step=step)
        np.testing.assert_array_equal(path.vertices, verts)
        np.testing.assert_array_equal(path.codes, codes)
    assert col.get_array() is None
    np.testing.assert_array_equal(col.get_facecolor()[0], colors.to_rgba(fc))
    np.testing.assert_array_equal(col.get_edgecolor()[0], colors.to_rgba(ec))
    assert ax.get_title() == f"Catalog pixel map - {small_sky_order1_catalog.catalog_name}"


def test_plot_moc(small_sky_order1_catalog):
    pytest.importorskip("matplotlib.pyplot")

    small_sky_order1_catalog.moc.fill = MagicMock()
    _, ax = plot_moc(small_sky_order1_catalog.moc)
    small_sky_order1_catalog.moc.fill.assert_called_once()
    assert small_sky_order1_catalog.moc.fill.call_args[0][0] is ax
    wcs = ax.wcs
    assert small_sky_order1_catalog.moc.fill.call_args[0][1] is wcs


def test_plot_moc_catalog(small_sky_order1_catalog):
    pytest.importorskip("matplotlib.pyplot")

    small_sky_order1_catalog.moc.fill = MagicMock()
    _, ax = small_sky_order1_catalog.plot_moc()
    small_sky_order1_catalog.moc.fill.assert_called_once()
    assert small_sky_order1_catalog.moc.fill.call_args[0][0] is ax
    wcs = ax.wcs
    assert small_sky_order1_catalog.moc.fill.call_args[0][1] is wcs


def test_collection_plot_moc(small_sky_collection_dir):
    """Test plotting the coverage of a collection, which plots the moc of its main catalog."""
    pytest.importorskip("matplotlib.pyplot")

    collection = read_hats(small_sky_collection_dir)
    main_catalog_moc = collection.main_catalog.moc
    main_catalog_moc.fill = MagicMock()
    _, ax = collection.plot_moc()

    main_catalog_moc.fill.assert_called_once()
    assert main_catalog_moc.fill.call_args[0][0] is ax
    assert main_catalog_moc.fill.call_args[0][1] is ax.wcs
    assert ax.get_title() == "Coverage of small_sky_order1"
