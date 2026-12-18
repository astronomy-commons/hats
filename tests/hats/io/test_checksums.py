import shutil

import pytest

from hats.io.checksums import _read_hashes_from_file, check_manifest, create_manifest
from hats.io.file_io import write_string_to_file


def test_basic_checksum(small_sky_dir):
    create_manifest(small_sky_dir, overwrite=True)
    check_manifest(small_sky_dir)


def test_checksum_changed_file(tmp_path, small_sky_dir, caplog):
    writable_dir = tmp_path / "changed_hashes"
    shutil.copytree(small_sky_dir, writable_dir)
    create_manifest(writable_dir, overwrite=True)

    check_manifest(writable_dir)

    hashes = _read_hashes_from_file(writable_dir)

    hashes["hats.properties"] = "deadbeef"
    create_manifest(writable_dir, overwrite=True, known_hashes=hashes)

    caplog.clear()
    with pytest.raises(ValueError, match="File hashes have changed from existing manifest"):
        check_manifest(writable_dir)

    captured = caplog.text
    assert "File hashes have changed from existing manifest" in captured
    assert "hats.properties original hash deadbeef" in captured


def test_checksum_missing_file(tmp_path, small_sky_dir, caplog):
    writable_dir = tmp_path / "missing_hashes"
    shutil.copytree(small_sky_dir, writable_dir)
    create_manifest(writable_dir, overwrite=True)

    check_manifest(writable_dir)

    hashes = _read_hashes_from_file(writable_dir)

    hashes["missing.properties"] = "deadbeef"
    create_manifest(writable_dir, overwrite=True, known_hashes=hashes)

    caplog.clear()
    with pytest.raises(ValueError, match="Files missing from existing manifest file"):
        check_manifest(writable_dir)

    captured = caplog.text
    assert "Files missing from existing manifest file" in captured
    assert "missing.properties" in captured


def test_checksum_added_root_file(tmp_path, small_sky_dir, caplog):
    writable_dir = tmp_path / "added_root"
    shutil.copytree(small_sky_dir, writable_dir)
    create_manifest(writable_dir, overwrite=True)

    check_manifest(writable_dir)

    write_string_to_file(writable_dir / "benign.properties", "happy happy", encoding="utf-8")

    caplog.clear()
    # with pytest.raises(ValueError, match="Files missing from existing manifest file"):
    check_manifest(writable_dir)

    captured = caplog.text
    assert "New files added outside the dataset, not in existing manifest file" in captured
    assert "benign.properties" in captured


def test_checksum_added_directory(tmp_path, small_sky_dir, caplog):
    writable_dir = tmp_path / "added_directory"
    shutil.copytree(small_sky_dir, writable_dir)
    create_manifest(writable_dir, overwrite=True)

    check_manifest(writable_dir)

    other_subdir = writable_dir / "hips_data"
    other_subdir.mkdir(parents=True, exist_ok=True)
    write_string_to_file(other_subdir / "benign.properties", "happy happy", encoding="utf-8")

    caplog.clear()
    # with pytest.raises(ValueError, match="Files missing from existing manifest file"):
    check_manifest(writable_dir)

    captured = caplog.text
    assert "New files added outside the dataset, not in existing manifest file" in captured
    assert "hips_data/benign.properties" in captured


def test_checksum_added_dataset_file(tmp_path, small_sky_dir, caplog):
    writable_dir = tmp_path / "added_to_dataset"
    shutil.copytree(small_sky_dir, writable_dir)
    create_manifest(writable_dir, overwrite=True)

    check_manifest(writable_dir)

    write_string_to_file(writable_dir / "dataset" / "scary.properties", "happy happy", encoding="utf-8")

    caplog.clear()
    with pytest.raises(ValueError, match="New files added to the dataset, not in existing manifest file"):
        check_manifest(writable_dir)

    captured = caplog.text
    assert "New files added to the dataset, not in existing manifest file" in captured
    assert "dataset/scary.properties" in captured
