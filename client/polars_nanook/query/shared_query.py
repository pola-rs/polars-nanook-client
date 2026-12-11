from __future__ import annotations

import time
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING
from uuid import UUID

from polars.exceptions import InvalidOperationError

from polars_nanook import constants
from polars_nanook._tracing import traced
from polars_nanook.query.query_status import QueryStatus

if TYPE_CHECKING:
    import polars_nanook.polars_nanook as pcr
    from polars_nanook.workspace import Workspace

DEFAULT_EXPIRES_IN = timedelta(weeks=1)

# A query that finished on the cluster can still show as running in the control
# plane for a moment.
_SETTLE_TIMEOUT_S = 30.0
_SETTLE_POLL_S = 0.5


class SharedQuery:
    """A link that shows the profile of one query to anyone who has it.

    Whoever opens the link needs no account. They see the profile of that one
    query, but not the workspace, its other queries or the data.

    .. note::
     This object should not be instantiated directly by the user.
    """

    def __init__(self, model: pcr.QueryShareModel):
        self._model = model

    @property
    def id(self) -> UUID:
        """The ID of the link."""
        return self._model.id

    @property
    def query_id(self) -> UUID:
        """The ID of the shared query."""
        return self._model.query_id

    @property
    def workspace_id(self) -> UUID:
        """The ID of the workspace of the shared query."""
        return self._model.workspace_id

    @property
    def url(self) -> str:
        """The link to the profile."""
        return self._model.url

    @property
    def created_at(self) -> datetime:
        """When the link was created."""
        return self._model.created_at

    @property
    def expires_at(self) -> datetime | None:
        """When the link stops working, or `None` if it never expires."""
        return self._model.expires_at

    @traced
    def revoke(self) -> None:
        """Revoke the link. It stops working immediately.

        Examples
        --------
        >>> share = pn.share_query(query_id)
        >>> share.revoke()
        """
        constants.API_CLIENT.delete_shared_query(
            self.workspace_id, self.query_id, self.id
        )

    def __repr__(self) -> str:
        return (
            f"SharedQuery(url={self.url!r}, query_id={self.query_id!r}, "
            f"expires_at={self.expires_at!r})"
        )


def _workspace_id(workspace: str | UUID | Workspace | None) -> UUID:
    from polars_nanook.workspace import Workspace

    return Workspace._parse(workspace).id


def _parse_query_id(query_id: UUID | str) -> UUID:
    return query_id if isinstance(query_id, UUID) else UUID(query_id)


def _expires_at(expires_in: timedelta | None) -> datetime | None:
    if expires_in is None:
        return None
    return datetime.now(UTC) + expires_in


def _create_share(
    workspace_id: UUID, query_id: UUID, expires_in: timedelta | None
) -> SharedQuery:
    model = constants.API_CLIENT.create_shared_query(
        workspace_id, query_id, _expires_at(expires_in)
    )
    return SharedQuery(model)


def _wait_until_done(workspace_id: UUID, query_id: UUID) -> None:
    deadline = time.monotonic() + _SETTLE_TIMEOUT_S
    while True:
        query = constants.API_CLIENT.get_query(workspace_id, query_id)
        if QueryStatus._from_api_model(query.query.status_code).is_done():
            return
        if time.monotonic() > deadline:
            msg = f"query {query_id} has not finished, so it can't be shared yet"
            raise InvalidOperationError(msg)
        time.sleep(_SETTLE_POLL_S)


def _share_finished_query(
    workspace_id: UUID, query_id: UUID, expires_in: timedelta | None
) -> SharedQuery:
    """Share a query that finished on the cluster."""
    _wait_until_done(workspace_id, query_id)
    return _create_share(workspace_id, query_id, expires_in)


@traced
def share_query(
    query_id: UUID | str,
    *,
    workspace: str | UUID | Workspace | None = None,
    expires_in: timedelta | None = DEFAULT_EXPIRES_IN,
) -> SharedQuery:
    """Create a link that shows the profile of a query to anyone who has it.

    Whoever opens the link needs no account. They see the profile of that one
    query, but not the workspace, its other queries or the data. Only a query
    that has finished can be shared, also when it failed or was canceled.

    Parameters
    ----------
    query_id
        The ID of the query, as shown in the **Queries** tab of the portal.
    workspace
        The workspace of the query: its name, ID or `Workspace`. Defaults to
        your default workspace.
    expires_in
        How long the link keeps working, at least one hour. `None` makes a link
        that never expires.

    Examples
    --------
    >>> share = pn.share_query("0193b5a8-...", workspace="My workspace")
    >>> share.url
    'https://nanook.pola.rs/portal/share/query?token=...'
    """
    return _create_share(
        _workspace_id(workspace), _parse_query_id(query_id), expires_in
    )


@traced
def list_shared_queries(
    query_id: UUID | str,
    *,
    workspace: str | UUID | Workspace | None = None,
) -> list[SharedQuery]:
    """List the share links of a query, newest first.

    Expired links are included; revoked links are not.

    Parameters
    ----------
    query_id
        The ID of the query, as shown in the **Queries** tab of the portal.
    workspace
        The workspace of the query: its name, ID or `Workspace`. Defaults to
        your default workspace.

    Examples
    --------
    >>> for share in pn.list_shared_queries(query_id):
    ...     share.revoke()
    """
    models = constants.API_CLIENT.get_shared_queries(
        _workspace_id(workspace), _parse_query_id(query_id)
    )
    return [SharedQuery(m) for m in models]
