import pytest

from robyn import Response
from robyn.robyn import Cookie

BREAKING = ["a; Domain=evil.example", "a\r\nX-Evil: 1", "a\nb", "a\x00b", "a\x7fb", "a\tb"]


def response():
    return Response(200, {}, "x")


@pytest.mark.parametrize("part", BREAKING)
@pytest.mark.parametrize("field", ["key", "value", "path", "domain"])
def test_what_would_end_an_attribute_is_refused(field, part):
    """A value with a semicolon gave the cookie attributes the application never set, its domain for example."""
    made = response()

    with pytest.raises(ValueError, match=field.replace("key", "name")) as error:
        made.set_cookie(**({"key": "session", "value": "1"} | {field: part}))

    assert part not in str(error.value)
    assert made.cookies.is_empty()


@pytest.mark.parametrize("name", ["", "a=b"])
def test_a_name_that_browsers_read_as_another_one_is_refused(name):
    with pytest.raises(ValueError, match="name"):
        response().set_cookie(name, "1")


def test_no_other_way_to_set_a_cookie_goes_around_the_check():
    cookies = response().cookies

    with pytest.raises(ValueError):
        cookies["a"] = Cookie("1; Secure")
    with pytest.raises(ValueError):
        cookies.set("a", Cookie("1", path="/; Secure"))
    with pytest.raises(ValueError):
        cookies.delete("a; Secure")

    assert cookies.is_empty()


@pytest.mark.parametrize("value", ["", "a b", 'a "quoted", one', '{"json": [1, 2]}', "a=b==", "жé😀", "back\\slash"])
def test_every_other_value_is_taken_as_it_is(value):
    made = response()
    made.set_cookie("session", value, path="/a b", domain="example.com")

    assert made.cookies["session"].value == value
