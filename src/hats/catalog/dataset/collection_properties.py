from pathlib import Path
from typing import Annotated, Optional

from pydantic import (
    BeforeValidator,
    Field,
    PlainSerializer,
    model_validator,
)
from typing_extensions import Self
from upath import UPath

from hats.catalog.dataset.hats_properties import HatsProperties
from hats.io import file_io


class CollectionProperties(HatsProperties):
    """Container class for catalog metadata"""

    name: str = Field(alias="obs_collection")

    hats_primary_table_url: str = Field(..., alias="hats_primary_table_url")
    """Reference to object catalog. Relevant for nested, margin, association, and index."""

    all_margins: Annotated[
        Optional[list[str]],
        Field(default=None),
        PlainSerializer(HatsProperties.serialize_list_as_space_delimited_list),
        BeforeValidator(HatsProperties.space_delimited_list),
    ]
    default_margin: Optional[str] = Field(default=None)

    all_indexes: Annotated[
        Optional[dict[str, str]],
        Field(default=None),
        PlainSerializer(HatsProperties.serialize_dict_as_space_delimited_list),
        BeforeValidator(HatsProperties.space_delimited_dict),
    ]
    default_index: Optional[str] = Field(default=None)

    all_extensions: Annotated[
        Optional[dict[str, str]],
        Field(default=None),
        PlainSerializer(HatsProperties.serialize_dict_as_space_delimited_list),
        BeforeValidator(HatsProperties.space_delimited_dict),
    ]
    """Extensions of this collection, each holding a set of additional columns, and described
    by an ``<extension>.properties`` file. Maps the alias of each extension to the path to that file,
    relative to the collection root or absolute."""

    @model_validator(mode="after")
    def check_default_margin_exists(self) -> Self:
        """Check that the default margin is in the list of all margins."""
        if self.default_margin is not None:
            if self.all_margins is None:
                raise ValueError("all_margins needs to be set if default_margin is set")
            if self.default_margin not in self.all_margins:
                raise ValueError(f"default_margin `{self.default_margin}` not found in all_margins")
        return self

    @model_validator(mode="after")
    def check_default_index_exists(self) -> Self:
        """Check that the default index is in the list of all indexes."""
        if self.default_index is not None:
            if self.all_indexes is None:
                raise ValueError("all_indexes needs to be set if default_index is set")
            if self.default_index not in self.all_indexes:
                raise ValueError(f"default_index `{self.default_index}` not found in all_indexes")
        return self

    @model_validator(mode="after")
    def check_extension_paths(self) -> Self:
        """Check that each extension is listed by the path to its properties file."""
        for alias, path in (self.all_extensions or {}).items():
            if not path.endswith(".properties"):
                raise ValueError(
                    f"all_extensions path `{path}` of extension `{alias}` should point to "
                    "an `<extension>.properties` file"
                )
        return self

    @classmethod
    def read_from_dir(cls, catalog_dir: str | Path | UPath) -> Self:
        """Read field values from a java-style properties file.

        Parameters
        ----------
        catalog_dir: str | Path | UPath
            base directory of catalog.

        Returns
        -------
        CollectionProperties
            new object from the contents of a ``collection.properties`` file in the directory.
        """
        return cls.read_from_file(file_io.get_upath(catalog_dir) / "collection.properties")

    def to_properties_file(self, catalog_dir: str | Path | UPath):
        """Write fields to a java-style properties file.

        Parameters
        ----------
        catalog_dir: str | Path | UPath
            base directory of catalog.
        """
        self.to_properties_file_path(
            file_io.get_upath(catalog_dir) / "collection.properties", initial_comments="HATS Collection"
        )
