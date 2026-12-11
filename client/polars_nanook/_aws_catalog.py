"""PyIceberg catalogs for the Glue and S3 Tables catalogs a workspace connects.

An entry has ``kind`` (``"glue"`` or ``"s3_tables"``), ``region``, and the Glue
``catalog_id`` or the S3 Tables ``table_bucket_arn``.
"""

from __future__ import annotations

import functools
import threading
import time
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, cast

from polars_nanook import constants

if TYPE_CHECKING:
    from uuid import UUID

    from pyiceberg.catalog import Catalog

    # Type checkers see the PyIceberg catalog that `_VendingCatalog` is mixed in
    # front of, so they check its calls into PyIceberg.
    _CatalogBase = Catalog
else:
    _CatalogBase = object


def catalog_properties(entry: dict[str, str]) -> dict[str, str]:
    """The PyIceberg properties that locate the catalog `entry` describes."""
    kind = entry["kind"]
    region = entry["region"]
    # Both speak Iceberg REST, as they do through a cluster's scheduler.
    if kind == "glue":
        service, warehouse = "glue", entry.get("catalog_id")
    elif kind == "s3_tables":
        service, warehouse = "s3tables", entry["table_bucket_arn"]
    else:
        msg = f"unknown catalog kind {kind!r}"
        raise ValueError(msg)
    properties = {
        "uri": f"https://{service}.{region}.amazonaws.com/iceberg",
        "rest.sigv4-enabled": "true",
        "rest.signing-name": service,
        "rest.signing-region": region,
        "rest.sigv4.max-retries": str(_CONNECT_ATTEMPTS - 1),
    }
    if warehouse:
        properties["warehouse"] = warehouse
    return properties


def connected_catalog(name: str, entry: dict[str, str]) -> Catalog:
    """The catalog named `name` that `entry` describes, with vended credentials."""
    properties = {**catalog_properties(entry), "client.region": entry["region"]}
    return _connected_class()(name, **properties)


# A connected catalog's clients sign with the keys it connected with until those
# near expiry, so it is reused only while the scheduler vends the same key.
_catalogs: dict[str, tuple[dict[str, str], str, Catalog]] = {}
_catalogs_lock = threading.Lock()


def resolve(name: str) -> Catalog:
    """The connected catalog named `name`, as Polars Nanook has it now.

    Polars Nanook is asked each time, so a disconnected catalog is refused and a
    moved one is picked up. The catalog object and its clients are reused while the
    location and the vended key stay the same. The credentials that come with the
    answer are kept, so loading a table right after doesn't ask again.
    """
    # Never defer to polars' default, which reads pyiceberg config from the env.
    try:
        entry, properties = _request(name)
    except BaseException:
        with _catalogs_lock:
            _catalogs.pop(name, None)
        raise
    key_id = properties["s3.access-key-id"]
    with _catalogs_lock:
        kept = _catalogs.get(name)
        if kept is not None and kept[0] == entry and kept[1] == key_id:
            return kept[2]
        catalog = connected_catalog(name, entry)
        _catalogs[name] = (dict(entry), key_id, catalog)
        return catalog


class _VendingCatalog(_CatalogBase):
    """Mixed in front of a PyIceberg catalog class.

    The properties only locate the catalog, so `type(c)(c.name, **c.properties)`
    rebuilds it anywhere. The parent's constructor, which builds clients and, for REST
    catalogs, makes a request, runs on first use of what it sets.
    """

    def __init__(self, name: str, **properties: Any) -> None:
        from pyiceberg.catalog import Catalog

        Catalog.__init__(self, name, **properties)
        self._connect_lock = threading.RLock()
        self._connected = False

    # The PyIceberg-fallback scan pickles its table, and with it `table.catalog`.
    # Only the name travels: the process that loads it resolves the name with its
    # own resolver, which on a cluster is the scheduler's catalog proxy.
    def __reduce__(self) -> tuple[Any, ...]:
        from polars.io.iceberg._catalog_resolver import resolve_catalog

        return resolve_catalog, (self.name,)

    def __getattr__(self, name: str) -> Any:
        lock = self.__dict__.get("_connect_lock")
        if lock is None or name.startswith("__"):
            raise AttributeError(name)
        with lock:
            # Set first: a miss inside the parent's constructor must not recurse.
            if not self._connected:
                self._connected = True
                try:
                    self._connect()
                except BaseException:
                    self._connected = False
                    raise
        return object.__getattribute__(self, name)

    def _connect(self) -> None:
        name = self.name
        located = self.properties
        properties = {**located, "botocore_session": _botocore_session(name)}
        try:
            super().__init__(name, **properties)
        except BaseException:
            # The parent assigns the properties before it connects, and the session
            # in them can't be pickled.
            self.properties = located
            raise
        # Keeps the configuration a REST server merged in out of the pickled properties.
        self.properties = _without_credential_overrides(self.properties)
        self.properties.pop("botocore_session", None)

    # Only the REST parent calls this, and `requests` has no connect timeout of its own.
    def _create_session(self) -> Any:
        session = super()._create_session()  # type: ignore[misc]  # ty: ignore[missing-attribute]
        session.request = functools.partial(
            session.request, timeout=(_CONNECT_TIMEOUT_S, None)
        )
        return session

    def load_credentials(self, identifier: Any, location: str) -> dict[str, str]:  # noqa: ARG002
        return _request(self.name)[1]

    # Every FileIO the parent catalog builds goes through this.
    def _load_file_io(self, properties: Any = None, location: str | None = None) -> Any:
        vended = _request(self.name)[1]
        properties = _without_credential_overrides(properties or {})
        return super()._load_file_io({**properties, **vended}, location)


# Properties a table or catalog server could set to make Polars read with the node's
# own credentials or none, to send the vended credentials elsewhere, to have PyIceberg
# import a class of their choosing, or to shorten the expiry Polars renews at.
def _without_credential_overrides(properties: Any) -> dict[str, Any]:
    from pyiceberg.io import (
        AWS_ACCESS_KEY_ID,
        AWS_PROFILE_NAME,
        AWS_ROLE_ARN,
        AWS_ROLE_SESSION_NAME,
        AWS_SECRET_ACCESS_KEY,
        AWS_SESSION_TOKEN,
        PY_IO_IMPL,
        S3_ANONYMOUS,
        S3_ENDPOINT,
        S3_PROFILE_NAME,
        S3_PROXY_URI,
        S3_RETRY_STRATEGY_IMPL,
        S3_ROLE_ARN,
        S3_ROLE_SESSION_NAME,
        S3_SIGNER,
    )

    overrides = {
        S3_ANONYMOUS,
        S3_ENDPOINT,
        S3_PROXY_URI,
        S3_PROFILE_NAME,
        "s3.remote-signing-enabled",
        S3_ROLE_ARN,
        S3_ROLE_SESSION_NAME,
        AWS_ACCESS_KEY_ID,
        AWS_SECRET_ACCESS_KEY,
        AWS_SESSION_TOKEN,
        AWS_PROFILE_NAME,
        AWS_ROLE_ARN,
        AWS_ROLE_SESSION_NAME,
        PY_IO_IMPL,
        S3_RETRY_STRATEGY_IMPL,
    }
    return {
        k: v
        for k, v in properties.items()
        if k not in overrides
        and not k.startswith(S3_SIGNER)
        and not k.endswith(("expires-at", "expires-at-ms"))
    }


def _botocore_session(catalog_name: str) -> Any:
    """A botocore session whose only credentials are those vended for the catalog."""
    import botocore.session
    from botocore.credentials import (
        CredentialProvider,
        CredentialResolver,
        DeferredRefreshableCredentials,
    )
    from pyiceberg.io import S3_ACCESS_KEY_ID, S3_SECRET_ACCESS_KEY, S3_SESSION_TOKEN

    def refresh() -> dict[str, Any]:
        vended = _request(catalog_name)[1]
        expires_at_ms = vended.get(_EXPIRES_AT_MS)
        expiry_time = (
            datetime.fromtimestamp(int(expires_at_ms) / 1000, UTC)
            if expires_at_ms is not None
            else datetime.max.replace(tzinfo=UTC)
        )
        return {
            "access_key": vended[S3_ACCESS_KEY_ID],
            "secret_key": vended[S3_SECRET_ACCESS_KEY],
            "token": vended.get(S3_SESSION_TOKEN),
            "expiry_time": expiry_time.isoformat(),
        }

    class Vended(CredentialProvider):
        METHOD = "polars-nanook-catalog"

        def load(self) -> Any:
            return DeferredRefreshableCredentials(refresh, self.METHOD)

    session = botocore.session.Session()
    # Replaces the default chain, so a catalog never signs with the node's own role.
    session.register_component("credential_provider", CredentialResolver([Vended()]))
    return session


# A machine that can't reach the catalog gets no answer at all, and with PyIceberg's
# 10 retries and no connect timeout a planning task waited 11 minutes before failing.
# AWS answers a connect within milliseconds.
_CONNECT_TIMEOUT_S = 5
_CONNECT_ATTEMPTS = 4


_EXPIRES_AT_MS = "s3.session-token-expires-at-ms"


_bind_lock = threading.Lock()
_workspace_id: UUID | None = None


def bind(workspace_id: UUID) -> None:
    """Resolve catalog names in this process against one workspace."""
    global _workspace_id
    with _bind_lock:
        if _workspace_id is not None and _workspace_id != workspace_id:
            msg = (
                f"catalog names already resolve against workspace {_workspace_id} "
                "in this process"
            )
            raise ValueError(msg)
        _workspace_id = workspace_id


# The location each catalog name first resolved to in this process. A query's sink
# resolves its catalog again to commit, so a catalog moved in between would get the
# files written to its old location. A cluster pins per query; a local session is
# cheap to restart.
_pinned: dict[str, dict[str, str]] = {}
_pinned_lock = threading.Lock()

# Nanook assumes the catalog's role afresh for every request, so each answer has new
# keys, and a new catalog and clients are built whenever the keys change. An answer
# is reused until it nears expiry, as a cluster's scheduler does.
_REUSE_MARGIN_S = 10 * 60
_vended: dict[str, tuple[dict[str, str], dict[str, str], float]] = {}
_vended_lock = threading.Lock()


def _request(catalog_name: str) -> tuple[dict[str, str], dict[str, str]]:
    """The catalog's entry and its vended FileIO properties, from Polars Nanook."""
    from polars.exceptions import ComputeError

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
        msg = f'could not get credentials for catalog "{catalog_name}": {e}'
        raise ComputeError(msg) from e
    with _pinned_lock:
        pinned = _pinned.setdefault(catalog_name, dict(entry))
    if pinned != entry:
        msg = (
            f'catalog "{catalog_name}" was moved after this Python session first used'
            " it; restart the session to use its new location"
        )
        raise ComputeError(msg)
    if (expires_at_ms := properties.get(_EXPIRES_AT_MS)) is not None:
        with _vended_lock:
            _vended[catalog_name] = (
                dict(entry),
                dict(properties),
                int(expires_at_ms) / 1000,
            )
    return entry, properties


_CLASS_NAME = "ConnectedRestCatalog"


# Created on first use, as it subclasses PyIceberg's, which images without the
# `pyiceberg` extra lack. Published on the module, as Polars rebuilds a catalog from
# its class's module and name.
def _connected_class() -> type[Catalog]:
    if (cls := globals().get(_CLASS_NAME)) is None:
        from pyiceberg.catalog.rest import RestCatalog

        cls = globals().setdefault(
            _CLASS_NAME,
            type(_CLASS_NAME, (_VendingCatalog, RestCatalog), {"__module__": __name__}),
        )
    return cast("type[Catalog]", cls)


def __getattr__(name: str) -> Any:
    if name != _CLASS_NAME:
        msg = f"module {__name__!r} has no attribute {name!r}"
        raise AttributeError(msg)
    return _connected_class()
