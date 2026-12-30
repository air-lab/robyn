"""An application whose hooks have paths that overlap, on every method and under prefixes."""

from robyn import Request, Response, Robyn, SubRouter

app = Robyn(__file__)
billing = SubRouter(prefix="/billing")
v1 = SubRouter(prefix="/v1")

METHODS = ("get", "post", "put", "patch", "delete", "options", "head", "trace")


def answer(request: Request):
    return ",".join(request.headers.get_all("ran"))


def note(router, path, name):
    @router.before_request(path)
    def before(request: Request):
        request.headers.append("ran", name)
        return request

    @router.after_request(path)
    def after(response: Response):
        response.headers.append("after", name)
        return response


# A catch-all first: it once ended the server at start.
note(app, "/files/*path", "files")
note(app, None, "global")
note(app, "/admin/:id", "id")
note(app, "/admin/settings", "settings")
note(app, "/admin/:name", "name")
note(app, "/files/open", "open")
note(billing, "/refund", "refund")

for method in METHODS:
    getattr(app, method)("/admin/:id")(answer)
    getattr(app, method)("/admin/settings")(answer)
    getattr(billing, method)("/refund")(answer)


@app.get("/files/*path")
def files(request: Request):
    return answer(request)


@app.get("/both/:id")
def both_names(request: Request):
    return "handler"


@app.before_request("/both/:name")
def sees_its_own_name(request: Request):
    return Response(200, {}, request.path_params["name"])


v1.include_router(billing)
app.include_router(billing)
app.include_router(v1)

if __name__ == "__main__":
    app.start()
