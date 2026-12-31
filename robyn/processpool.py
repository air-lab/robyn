import asyncio
import signal
import sys
import webbrowser

from robyn.argument_parser import AUTO
from robyn.events import Events
from robyn.logger import logger
from robyn.resources import choose_processes
from robyn.robyn import FunctionInfo, Headers, Server, SocketHeld
from robyn.router import GlobalMiddleware, Route, RouteMiddleware
from robyn.supervisor import Supervisor
from robyn.types import Directory


def _raise_keyboard_interrupt(_sig, _frame):
    raise KeyboardInterrupt


def _register_graceful_shutdown_handler() -> None:
    if sys.platform.startswith("win32"):
        return

    # An application that installed its own SIGTERM handler before start() owns its shutdown;
    # replacing it would skip the application's cleanup.
    if signal.getsignal(signal.SIGTERM) is not signal.SIG_DFL:
        return

    signal.signal(signal.SIGTERM, _raise_keyboard_interrupt)


def run_processes(
    url: str,
    port: int,
    directories: list[Directory],
    request_headers: Headers,
    routes: list[Route],
    global_middlewares: list[GlobalMiddleware],
    route_middlewares: list[RouteMiddleware],
    web_sockets: dict[str, dict],
    event_handlers: dict[Events, FunctionInfo],
    workers: int,
    processes: int | str,
    response_headers: Headers,
    excluded_response_headers_paths: list[str] | None,
    open_browser: bool,
    client_timeout: int = 30,
    keep_alive_timeout: int = 20,
    send_timeout: int = 120,
) -> None:
    """Serve until told to stop: in this process when it is the only one, else in processes a supervisor keeps running."""
    socket = SocketHeld(url, port, send_timeout)

    if processes == AUTO:
        choice = choose_processes()
        processes = choice.count
        logger.info("Processes: %s, for %s", choice.count, choice.reason)

    if open_browser:
        logger.info("Opening browser...")
        webbrowser.open_new_tab(f"http://{url}:{port}/")

    logger.info("Press Ctrl + C to stop \n")

    def serve() -> None:
        """Serve in the process that calls, on a socket all of them share."""
        spawn_process(
            directories,
            request_headers,
            routes,
            global_middlewares,
            route_middlewares,
            web_sockets,
            event_handlers,
            socket.try_clone(),
            workers,
            response_headers,
            excluded_response_headers_paths,
            client_timeout,
            keep_alive_timeout,
        )

    if sys.platform.startswith("win32") or processes == 1:
        serve()
    else:
        Supervisor(serve, int(processes)).run()


def initialize_event_loop():
    if sys.platform.startswith("win32") or sys.platform.startswith("linux-cross"):
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        return loop
    else:
        # uv loop doesn't support windows or arm machines at the moment
        # but uv loop is much faster than native asyncio
        import uvloop

        uvloop.install()
        loop = uvloop.new_event_loop()
        asyncio.set_event_loop(loop)
        return loop


def spawn_process(
    directories: list[Directory],
    request_headers: Headers,
    routes: list[Route],
    global_middlewares: list[GlobalMiddleware],
    route_middlewares: list[RouteMiddleware],
    web_sockets: dict[str, dict],
    event_handlers: dict[Events, FunctionInfo],
    socket: SocketHeld,
    workers: int,
    response_headers: Headers,
    excluded_response_headers_paths: list[str] | None,
    client_timeout: int = 30,
    keep_alive_timeout: int = 20,
):
    """
    This function is called by the main process handler to create a server runtime.
    This functions allows one runtime per process.

    :param directories List: the list of all the directories and related data
    :param headers tuple: All the global headers in a tuple
    :param routes tuple[Route]: The routes tuple, containing the description about every route.
    :param middlewares tuple[Route]: The middleware routes tuple, containing the description about every route.
    :param web_sockets list: This is a list of all the web socket routes
    :param event_handlers Dict: This is an event dict that contains the event handlers
    :param socket SocketHeld: This is the main tcp socket, which is being shared across multiple processes.
    :param process_name string: This is the name given to the process to identify the process
    :param workers int: This is the name given to the process to identify the process
    """

    loop = initialize_event_loop()
    _register_graceful_shutdown_handler()

    server = Server()

    # TODO: if we remove the dot access
    # the startup time will improve in the server
    for directory in directories:
        server.add_directory(*directory.as_list())

    server.apply_request_headers(request_headers)

    server.apply_response_headers(response_headers)

    server.set_response_headers_exclude_paths(excluded_response_headers_paths)

    for route in routes:
        server.add_route(route.route_type, route.route, route.function, route.is_const)

    for middleware_type, middleware_function in global_middlewares:
        server.add_global_middleware(middleware_type, middleware_function)

    for middleware_type, endpoint, function, route_type in route_middlewares:
        server.add_middleware_route(middleware_type, endpoint, function, route_type)

    if Events.STARTUP in event_handlers:
        server.add_startup_handler(event_handlers[Events.STARTUP])

    if Events.SHUTDOWN in event_handlers:
        server.add_shutdown_handler(event_handlers[Events.SHUTDOWN])

    for endpoint in web_sockets:
        web_socket = web_sockets[endpoint]
        server.add_web_socket_route(
            endpoint,
            web_socket["connect"],
            web_socket["close"],
            web_socket["message"],
        )

    try:
        server.start(socket, workers, client_timeout)
        loop = asyncio.get_event_loop()
        loop.run_forever()
    except KeyboardInterrupt:
        loop.close()
