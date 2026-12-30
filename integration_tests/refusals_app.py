"""An application whose hooks tell what they saw of requests that never reach a handler."""

from robyn import Request, Response, Robyn

app = Robyn(__file__)
seen: list[list] = []


@app.before_request()
def before(request: Request):
    if request.url.path != "/seen":
        seen.append(["before", request.method, request.url.path])

    return request


@app.after_request()
def after(request: Request, response: Response):
    if request.url.path != "/seen":
        seen.append(["after", request.method, request.url.path, request.headers.get("x-name"), request.body, response.status_code])

    response.headers.set("x-after", "1")
    return response


@app.after_request()
def replaces_or_fails(request: Request, response: Response):
    if request.headers.get("x-hook") == "fails":
        raise RuntimeError("the hook is broken")

    if request.headers.get("x-hook") == "replaces":
        return Response(response.status_code, {"x-new": "1"}, "a new answer")

    return response


@app.after_request("/upload")
def of_the_path(response: Response):
    response.headers.set("x-path", "1")
    return response


@app.get("/seen")
def get_seen(request: Request):
    return seen


@app.post("/upload")
def upload(request: Request):
    return "taken"


if __name__ == "__main__":
    app.start()
