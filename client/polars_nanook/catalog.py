"""Resolve catalog names on this machine, the way the workspace's clusters do.

A query that names a workspace catalog, such as ``pl.scan_iceberg("orders.daily",
catalog="sales")``, carries only the name. :class:`CatalogResolver` resolves it
here with the same code a cluster's executor runs (``_aws_catalog.py`` is a copy of
the compute plane's ``aws_catalog.py``). Where a cluster asks its scheduler for the
catalog's location and credentials, this machine asks Polars Nanook with the
logged-in user, which vends the same credentials of the catalog's role.
"""

from __future__ import annotations

import importlib.util
import sys
import threading
import time
from pathlib import Path
from typing import TYPE_CHECKING, Any, Protocol, cast

from polars_nanook import constants
from polars_nanook.exceptions import WorkspaceResolveError
from polars_nanook.monitoring import _parse_name_or_id

if TYPE_CHECKING:
    from types import ModuleType
    from uuid import UUID

    from pyiceberg.catalog import Catalog

    from polars_nanook import _aws_catalog


class _Resolver(Protocol):
    """The functions of `_aws_catalog.py` this module calls."""

    def resolve(self, name: str) -> Catalog: ...


if TYPE_CHECKING:
    # `_aws_catalog.py` is loaded from its file at runtime, so type checkers can't
    # follow it there. This checks that it provides `_Resolver`.
    _: _Resolver = _aws_catalog

__all__ = ["CatalogResolver"]

# The names the compute plane's executor registers, so plans that pickle a connected
# catalog's class unpickle on a cluster and here alike.
_RESOLVER_MODULE = "pc_aws_catalog"
_CREDENTIALS_MODULE = "pc_catalog_credentials"

_CATALOG_PACKAGES = ("pyiceberg", "boto3", "botocore")

_lock = threading.Lock()
_workspace_id: UUID | None = None

# The location each catalog name first resolved to in this process. A query's sink
# resolves its catalog again to commit, so a catalog moved in between would get the
# files written to its old location. A cluster pins per query; a local session is
# cheap to restart.
_pinned: dict[str, dict[str, str]] = {}
_pinned_lock = threading.Lock()


# Nanook assumes the catalog's role afresh for every request, so each answer has new
# keys, and the shared resolver builds a new catalog and clients whenever the keys
# change. An answer is reused until it nears expiry, as a cluster's scheduler does.
_REUSE_MARGIN_S = 10 * 60
_EXPIRES_AT_MS = "s3.session-token-expires-at-ms"
_vended: dict[str, tuple[dict[str, str], dict[str, str], float]] = {}
_vended_lock = threading.Lock()


def _fetch(catalog_name: str) -> tuple[dict[str, str], dict[str, str]]:
    assert _workspace_id is not None
    with _vended_lock:
        vended = _vended.get(catalog_name)
    if vended is not None and time.time() < vended[2] - _REUSE_MARGIN_S:
        return dict(vended[0]), dict(vended[1])
    try:
        entry, properties = constants.API_CLIENT.get_catalog_credentials(
            _workspace_id, catalog_name
        )
    except Exception as e:
        # The shared resolver turns this into the executor's `ComputeError`.
        raise RuntimeError(str(e)) from e
    with _pinned_lock:
        pinned = _pinned.setdefault(catalog_name, dict(entry))
    if pinned != entry:
        msg = (
            f'catalog "{catalog_name}" was moved after this Python session first used'
            " it; restart the session to use its new location"
        )
        raise RuntimeError(msg)
    if (expires_at_ms := properties.get(_EXPIRES_AT_MS)) is not None:
        with _vended_lock:
            _vended[catalog_name] = (
                dict(entry),
                dict(properties),
                int(expires_at_ms) / 1000,
            )
    return entry, properties


def _resolver_module(workspace_id: UUID) -> ModuleType:
    """Load the shared resolver once per process, bound to one workspace."""
    global _workspace_id
    with _lock:
        if _workspace_id is not None:
            if _workspace_id != workspace_id:
                msg = (
                    f"catalog names already resolve against workspace {_workspace_id} "
                    "in this process"
                )
                raise ValueError(msg)
            return sys.modules[_RESOLVER_MODULE]
        if _CREDENTIALS_MODULE in sys.modules:
            msg = "catalog names already resolve through a cluster in this process"
            raise RuntimeError(msg)

        credentials = type(sys)(_CREDENTIALS_MODULE)
        credentials.__dict__["fetch"] = _fetch
        spec = importlib.util.spec_from_file_location(
            _RESOLVER_MODULE, Path(__file__).with_name("_aws_catalog.py")
        )
        assert spec is not None
        assert spec.loader is not None
        module = importlib.util.module_from_spec(spec)
        sys.modules[_CREDENTIALS_MODULE] = credentials
        sys.modules[_RESOLVER_MODULE] = module
        spec.loader.exec_module(module)
        _workspace_id = workspace_id
        return module


class CatalogResolver:
    """Resolve the workspace's catalog names on this machine, as its clusters do.

    Install it with :meth:`install`. Polars then passes every catalog name it meets
    in ``scan_iceberg`` and ``sink_iceberg`` to it. The
    catalog must be connected to the workspace, and its reads and writes use the
    credentials of the catalog's role, vended to the logged-in user for an hour and
    renewed as they run out. The role's session is named after the user, so the
    catalog's AWS account sees who used it.

    One process resolves against one workspace. A plan or table pickled with one of
    its catalogs loads only in a process that has created a ``CatalogResolver``.

    Needs PyIceberg with boto3: ``pip install 'polars-nanook[pyiceberg]'``.

    A catalog whose endpoint doesn't accept a connection within 5 seconds fails after
    four attempts.

    Parameters
    ----------
    workspace
        Name or id of the workspace whose catalogs are resolved. Defaults to the
        default workspace of the account.
    organization
        Name or id of the organization the workspace belongs to. Only needed to
        disambiguate when the account has access to several workspaces with the
        same name.

    Examples
    --------
    >>> import polars as pl
    >>> import polars_nanook as pn
    >>> pn.CatalogResolver("my-workspace").install()
    >>> pl.scan_iceberg("orders.daily", catalog="sales").collect()  # doctest: +SKIP
    """

    def __init__(
        self,
        workspace: str | UUID | None = None,
        organization: str | UUID | None = None,
    ) -> None:
        workspace_name, workspace_id = _parse_name_or_id(workspace)
        organization_name, organization_id = _parse_name_or_id(organization)
        resolved = constants.API_CLIENT.resolve_default_workspace_id(
            workspace_name=workspace_name,
            workspace_id=workspace_id,
            organization_name=organization_name,
            organization_id=organization_id,
        )
        if resolved is None:
            msg = (
                "No (default) workspace specified."
                "\n\nHint: Either directly specify the workspace, set one with"
                " `pn.Workspace('name').set_default()`, set the"
                " `NANOOK_DEFAULT_WORKSPACE_ID` environment variable, or set your"
                " default workspace in the dashboard."
            )
            raise WorkspaceResolveError(msg)
        self._workspace_id = resolved
        self._module = cast("_Resolver", _resolver_module(resolved))

    @property
    def workspace_id(self) -> UUID:
        """The id of the workspace whose catalogs are resolved."""
        return self._workspace_id

    def install(self) -> CatalogResolver:
        """Make Polars resolve catalog names in this process with this resolver."""
        from polars.io.iceberg._catalog_resolver import set_iceberg_catalog_resolver

        set_iceberg_catalog_resolver(self)
        return self

    def __call__(self, name: str) -> Catalog:
        """Return the PyIceberg catalog for the connected catalog named `name`."""
        try:
            return self._module.resolve(name)
        except ModuleNotFoundError as e:
            if (e.name or "").partition(".")[0] not in _CATALOG_PACKAGES:
                raise
            msg = (
                f"{e.msg}; connected catalogs need PyIceberg with boto3:"
                " pip install 'polars-nanook[pyiceberg]'"
            )
            raise ModuleNotFoundError(msg, name=e.name) from e

    def __repr__(self) -> str:
        return f"CatalogResolver(workspace={self._workspace_id})"

    def __reduce__(self) -> Any:
        return CatalogResolver, (self._workspace_id,)
