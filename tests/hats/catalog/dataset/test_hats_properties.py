import pytest

from hats.catalog.dataset.hats_properties import HatsProperties


def test_properties_string_list_parsing():
    results = HatsProperties.space_delimited_list("id ra dec")
    assert results == ["id", "ra", "dec"]

    # Duplicates are allowed
    results = HatsProperties.space_delimited_list("id ra dec dec")
    assert results == ["id", "ra", "dec", "dec"]

    # Extra whitespace should be ignored
    results = HatsProperties.space_delimited_list("  id   ra   dec ")
    assert results == ["id", "ra", "dec"]

    # It's also ok to provide a list of strings.
    results = HatsProperties.space_delimited_list(["id", "ra", "dec"])
    assert results == ["id", "ra", "dec"]

    # Commas are also a fine delimiter
    results = HatsProperties.space_delimited_list("id,ra,dec")
    assert results == ["id", "ra", "dec"]

    # Tabs should work as well as spaces
    results = HatsProperties.space_delimited_list("id\tra\tdec ")
    assert results == ["id", "ra", "dec"]

    ## None or empty
    results = HatsProperties.space_delimited_list(None)
    assert results is None

    results = HatsProperties.space_delimited_list("")
    assert results is None


def test_properties_string_dict_parsing():
    results = HatsProperties.space_delimited_dict("id small_sky_order1_id_index", None)
    assert results == {"id": "small_sky_order1_id_index"}

    ## Comma-delimited
    results = HatsProperties.space_delimited_dict("id small_sky_order1_id_index, ra small_sky_ra_index", None)
    assert results == {"id": "small_sky_order1_id_index", "ra": "small_sky_ra_index"}

    ## Already a dict of strings
    results = HatsProperties.space_delimited_dict(
        {"id": "small_sky_order1_id_index", "ra": "small_sky_ra_index"}, None
    )
    assert results == {"id": "small_sky_order1_id_index", "ra": "small_sky_ra_index"}

    ## None or empty
    results = HatsProperties.space_delimited_dict(None, None)
    assert results is None

    results = HatsProperties.space_delimited_dict("", None)
    assert results is None


def test_properties_int_list_parsing():
    results = HatsProperties.space_delimited_int_list("0 2 5")
    assert results == [0, 2, 5]

    results = HatsProperties.space_delimited_int_list("0 5 2 5")
    assert results == [0, 2, 5]

    results = HatsProperties.space_delimited_int_list("0,5,2")
    assert results == [0, 2, 5]

    results = HatsProperties.space_delimited_int_list([0, 2, 5])
    assert results == [0, 2, 5]

    results = HatsProperties.space_delimited_int_list("0\t2\t5")
    assert results == [0, 2, 5]

    results = HatsProperties.space_delimited_int_list([0, 5, 2, 5])
    assert results == [0, 2, 5]

    results = HatsProperties.space_delimited_int_list(" 2 ")
    assert results == [2]

    results = HatsProperties.space_delimited_int_list(2)
    assert results == [2]

    results = HatsProperties.space_delimited_int_list("      ")
    assert results is None

    results = HatsProperties.space_delimited_int_list("")
    assert results is None

    results = HatsProperties.space_delimited_int_list(None)
    assert results is None

    with pytest.raises(ValueError, match="invalid literal"):
        HatsProperties.space_delimited_int_list("one two five")

    with pytest.raises(ValueError, match="Unsupported type"):
        HatsProperties.space_delimited_int_list(["0 2 5"])


def test_list_serialization():
    result = HatsProperties.serialize_list_as_space_delimited_list(["id ra dec dec"])
    assert result == "id ra dec dec"

    result = HatsProperties.serialize_list_as_space_delimited_list(["id", "ra", "dec"])
    assert result == "id ra dec"

    result = HatsProperties.serialize_list_as_space_delimited_list([0, 2, 5])
    assert result == "0 2 5"

    result = HatsProperties.serialize_list_as_space_delimited_list([0, 2, "ra"])
    assert result == "0 2 ra"

    result = HatsProperties.serialize_list_as_space_delimited_list(None)
    assert result is None

    result = HatsProperties.serialize_list_as_space_delimited_list([])
    assert result is None


def test_dict_serialization():
    result = HatsProperties.serialize_dict_as_space_delimited_list(
        {
            "ra_column": "ra",
            "dec_column": "dec",
        }
    )
    assert result == "ra_column ra dec_column dec"

    result = HatsProperties.serialize_dict_as_space_delimited_list(
        {
            "ra_column": "ra",
            "id": 4,
        }
    )
    assert result == "ra_column ra id 4"

    result = HatsProperties.serialize_dict_as_space_delimited_list(None)
    assert result == ""

    result = HatsProperties.serialize_dict_as_space_delimited_list({})
    assert result == ""
