"""Resolve catalog names on this machine.

A query that names a workspace catalog, such as ``pl.scan_iceberg("orders.daily",
catalog="sales")``, carries only the name. :class:`CatalogResolver` resolves it
here: this machine asks Polars Nanook with the logged-in user for the catalog's
location and credentials, the credentials of the catalog's role that clusters get too.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from polars_nanook import _aws_catalog, constants
from polars_nanook.exceptions import WorkspaceResolveError
from polars_nanook.monitoring import _parse_name_or_id

if TYPE_CHECKING:
    from uuid import UUID

    from pyiceberg.catalog import Catalog

__all__ = ["CatalogResolver"]

_CATALOG_PACKAGES = ("pyiceberg", "boto3", "botocore")


class CatalogResolver:
    """Resolve the workspace's catalog names on this machine, as its clusters do.

    Install it with :meth:`install`. Polars then passes every catalog name it meets
    in ``scan_iceberg`` and ``sink_iceberg`` to it. The
    catalog must be connected to the workspace, and its reads and writes use the
    credentials of the catalog's role, vended to the logged-in user for an hour and
    renewed as they run out. The role's session is named after the user, so the
    catalog's AWS account sees who used it.

    One process resolves against one workspace. A plan or table pickled with one of
    its catalogs resolves the catalog by name where it is loaded.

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
        _aws_catalog.bind(resolved)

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
            return _aws_catalog.resolve(name)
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
