from fastapi import FastAPI, Request, status
from fastapi.responses import JSONResponse


class NotFound(Exception):
    pass


class Forbidden(Exception):
    pass


class BadRequest(Exception):
    pass


class ServiceError(Exception):
    pass


def register_exception_handlers(app: FastAPI) -> None:
    @app.exception_handler(NotFound)
    async def _handle_not_found(_request: Request, exc: NotFound) -> JSONResponse:
        return JSONResponse(
            status_code=status.HTTP_404_NOT_FOUND,
            content={"detail": str(exc) or "Not found."},
        )

    @app.exception_handler(Forbidden)
    async def _handle_forbidden(_request: Request, exc: Forbidden) -> JSONResponse:
        return JSONResponse(
            status_code=status.HTTP_403_FORBIDDEN,
            content={"detail": str(exc) or "Access denied."},
        )

    @app.exception_handler(BadRequest)
    async def _handle_bad_request(_request: Request, exc: BadRequest) -> JSONResponse:
        # TODO: job-creation errors currently return 400 with str(exc); avoid
        # leaking internal details and map upstream/setup failures to 5xx later.
        return JSONResponse(
            status_code=status.HTTP_400_BAD_REQUEST,
            content={"detail": str(exc) or "Bad request."},
        )

    @app.exception_handler(ServiceError)
    async def _handle_service_error(
        _request: Request, exc: ServiceError
    ) -> JSONResponse:
        # TODO: map capacity exhaustion (out of ports) to 503 and avoid leaking
        # internal failure details once behavior changes are allowed.
        return JSONResponse(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            content={"detail": str(exc) or "Internal server error."},
        )
