"""Serve the built replacement admin frontend without affecting legacy paths."""

from pathlib import Path

from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse, HTMLResponse, RedirectResponse
from fastapi.staticfiles import StaticFiles


WORKSPACE_PATH = "/admin/workspace"


def mount_workspace(app: FastAPI, directory: Path, *, breaches_enabled: bool = False,
                    editorial_enabled: bool = False, podcasts_enabled: bool = False) -> None:
    index = directory / "index.html"
    assets = directory / "assets"
    if not index.is_file() or not assets.is_dir():
        raise RuntimeError("The built admin workspace is missing")

    enabled = [name for name, active in (("breaches", breaches_enabled), ("editorial", editorial_enabled), ("podcasts", podcasts_enabled)) if active]
    shell = None
    if enabled:
        metadata = "".join(f'<meta name="sv-admin-{name}" content="enabled">' for name in enabled)
        shell = index.read_text(encoding="utf-8").replace("<head>", f"<head>{metadata}", 1)

    app.mount(
        f"{WORKSPACE_PATH}/assets",
        StaticFiles(directory=assets),
        name="admin-workspace-assets",
    )

    @app.get(WORKSPACE_PATH, include_in_schema=False)
    def redirect_workspace():
        return RedirectResponse(f"{WORKSPACE_PATH}/")

    @app.get(f"{WORKSPACE_PATH}/{{route:path}}", include_in_schema=False)
    def workspace(route: str):
        if "." in route.rsplit("/", 1)[-1]:
            raise HTTPException(404)
        headers = {"Cache-Control": "no-store"}
        if shell is not None:
            return HTMLResponse(shell, headers=headers)
        return FileResponse(index, headers=headers)
