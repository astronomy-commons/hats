import hashlib
import logging
from pathlib import Path

from upath import UPath

from hats.io import paths
from hats.io.file_io import load_text_file
from hats.io.file_io.file_pointer import get_upath


def _get_hashes_for_directory(catalog_path: UPath):
    hashes = {}

    for path in sorted(catalog_path.rglob("*")):
        # Skip directories and avoid hashing any existing manifest file itself
        if not path.is_dir() and path.name != paths.CHECKSUM_MANIFEST:
            with path.open("rb") as f:
                hasher = hashlib.file_digest(f, "sha256")
            file_hash = hasher.hexdigest()
            relative_path = path.relative_to(catalog_path).as_posix()
            hashes[relative_path] = file_hash

    return hashes


def _read_hashes_from_file(catalog_path: UPath):
    manifest_path = catalog_path / paths.CHECKSUM_MANIFEST
    if not manifest_path.exists():
        raise FileNotFoundError("No manifest file found in directory")

    lines = load_text_file(manifest_path)
    return {parts[1]: parts[0] for parts in [line.split() for line in lines]}


def create_manifest(
    catalog_path: str | Path | UPath, overwrite: bool = False, *, known_hashes: dict = None
) -> str:
    """Create a manifest file (checksum file) for the contents of a directory.

    Parameters
    -------------
    catalog_path : str or Path or UPath
        base directory of a catalog to build a manifest for
    overwrite: bool (defaults to False)
        If there is already a manifest file, should we overwrite it?
        Attempting to run with an existing file without overwriting will result
        in a FileExistsError.
    known_hashes: dict
        If you have already computed hashes for all files, you can pass them here
        to be written to the manifest file.

    Raises
    ------
    FileExistsError
        If not overwriting, and an existing manifest file already exists.
    """
    catalog_path = get_upath(catalog_path)
    manifest_path = catalog_path / paths.CHECKSUM_MANIFEST
    if manifest_path.exists() and not overwrite:
        raise FileExistsError("Overwriting existing manifest file.")
    hashes = _get_hashes_for_directory(catalog_path=catalog_path) if known_hashes is None else known_hashes

    # Two spaces between hash and path is the standard sha256sum format
    manifest_path.write_text(
        "\n".join([f"{file_hash}  {relative_path}" for relative_path, file_hash in hashes.items()]),
        encoding="utf-8",
        newline="\n",
    )


# Allow f-strings here - this is all very logging-forward functionality.
# pylint: disable=logging-fstring-interpolation,too-many-branches


def check_manifest(catalog_path: str | Path | UPath):
    """Check a manifest file (checksum file) against the current directory contents.

    Parameters
    -------------
    catalog_path: str or Path or UPath
        base directory to check against

    Raises
    ------
    ValueError
        if any of the failure conditions are met:

        - parquet leaf file missing
        - parquet leaf file changed hash
        - new parquet leaf file
        - root metadata file missing
        - root metadata file changed hash
    """
    catalog_path = get_upath(catalog_path)
    manifest_path = catalog_path / paths.CHECKSUM_MANIFEST
    if not manifest_path.exists():
        logging.warning("No manifest file found in directory")
        return

    ## Calculate the paths + hashes for the directory as it is now
    new_hashes = _get_hashes_for_directory(catalog_path=catalog_path)

    ## Find any differences.
    # - reasons to error:
    #     - parquet leaf file missing
    #     - parquet leaf file changed hash
    #     - new parquet leaf file
    #     - root metadata file missing
    #     - root metadata file changed hash
    # - reasons to warn:
    #     - new root metadata file
    hashes_from_file = _read_hashes_from_file(catalog_path)
    for a, b in hashes_from_file.items():
        print(a, b)
    added_files = set(new_hashes) - set(hashes_from_file)
    if len(added_files) > 0:
        dataset_files = [file_name for file_name in added_files if file_name.startswith("dataset")]
        if len(dataset_files) > 0:
            logging.error("New files added to the dataset, not in existing manifest file:")
            for file in dataset_files:
                logging.error(f".. file {file}")
            raise ValueError("New files added to the dataset, not in existing manifest file.")
        logging.warning("New files added outside the dataset, not in existing manifest file:")
        for file in added_files:
            logging.warning(f".. file {file}")

    missing_files = set(hashes_from_file) - set(new_hashes)
    if len(missing_files) > 0:
        logging.error("Files missing from existing manifest file:")
        for file in missing_files:
            logging.error(f".. file {file}")
        raise ValueError("Files missing from existing manifest file.")

    shared_files = set(hashes_from_file) & set(new_hashes)
    different_files = [file for file in shared_files if new_hashes[file] != hashes_from_file[file]]
    if len(different_files) > 0:
        logging.error("File hashes have changed from existing manifest:")
        for file in different_files:
            logging.error(
                f".. file {file} original hash {hashes_from_file[file]} new hash {new_hashes[file]}"
            )
        raise ValueError("File hashes have changed from existing manifest:")
