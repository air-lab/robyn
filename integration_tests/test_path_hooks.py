import http.client

import pytest

from integration_tests.helpers.own_server import own_server
from integration_tests.path_hooks_app import METHODS


@pytest.fixture(scope="module")
def port():
    with own_server("path_hooks_app.py") as port:
        yield port


def ask(port, method, path):
    """Return the hooks that ran before and after the handler, in their order."""
    connection = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
    connection.request(method.upper(), path)
    response = connection.getresponse()
    before = response.read().decode()
    connection.close()

    return before, ",".join(value for name, value in response.getheaders() if name == "after")


@pytest.mark.parametrize("path, hook", [("/admin/7", "id,name"), ("/billing/refund", "refund"), ("/v1/billing/refund", "refund")])
@pytest.mark.parametrize("method", METHODS)
def test_a_path_hook_runs_for_every_method_and_under_every_prefix(port, method, path, hook):
    """A guard on a path ran for GET only, and under a prefix not at all: every other request passed it."""
    before, after = ask(port, method, path)

    assert after == f"global,{hook}"
    assert before == ("" if method == "head" else f"global,{hook}")


@pytest.mark.parametrize(
    "path, hooks",
    [
        ("/admin/7", "global,id,name"),
        ("/admin/settings", "global,id,settings,name"),
        ("/files/closed", "global,files"),
        ("/files/open", "global,files,open"),
    ],
)
def test_overlapping_hooks_all_run_where_they_match_and_nowhere_else(port, path, hooks):
    """The hook of `/admin/settings` ran for every id when it came second, and took the guard of `/admin/:id` away from
    its own path when it came first."""
    assert ask(port, "get", path) == (hooks, hooks)


def test_a_hook_finds_the_parameter_under_the_name_in_its_own_path(port):
    assert ask(port, "get", "/both/7")[0] == "7"
