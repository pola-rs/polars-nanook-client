"""PyIceberg catalogs for the Glue and S3 Tables catalogs a workspace connects.

An entry has ``kind`` (``"glue"`` or ``"s3_tables"``), ``region``, and the Glue
``catalog_id`` or the S3 Tables ``table_bucket_arn``.
"""

from __future__ import annotations

import functools
import importlib
import threading
import time
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, cast

if TYPE_CHECKING:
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
    if kind == "glue":
        properties = {"glue.region": region}
        if entry.get("catalog_id"):
            properties["glue.id"] = entry["catalog_id"]
        return properties
    if kind == "s3_tables":
        return {
            "uri": f"https://s3tables.{region}.amazonaws.com/iceberg",
            "warehouse": entry["table_bucket_arn"],
            "rest.sigv4-enabled": "true",
            "rest.signing-name": "s3tables",
            "rest.signing-region": region,
            "rest.sigv4.max-retries": str(_CONNECT_ATTEMPTS - 1),
        }
    msg = f"unknown catalog kind {kind!r}"
    raise ValueError(msg)


def connected_catalog(name: str, entry: dict[str, str]) -> Catalog:
    """The catalog named `name` that `entry` describes, with vended credentials."""
    properties = {**catalog_properties(entry), "client.region": entry["region"]}
    return _connected_class(_CLASS_BY_KIND[entry["kind"]])(name, **properties)


# A connected catalog's clients sign with the keys it connected with until those
# near expiry, so it is reused only while the scheduler vends the same key.
_catalogs: dict[str, tuple[dict[str, str], str, Catalog]] = {}
_catalogs_lock = threading.Lock()


def resolve(name: str) -> Catalog:
    """The connected catalog named `name`, as the scheduler has it now.

    The scheduler is asked each time, so a disconnected catalog is refused and a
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


def install() -> None:
    from polars.io.iceberg._catalog_resolver import set_iceberg_catalog_resolver

    set_iceberg_catalog_resolver(resolve)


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
    def __reduce__(self) -> tuple[Any, ...]:
        return _rebuild, (type(self), self.name, dict(self.properties))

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
        return _fetch(self.name)

    # Every FileIO the parent catalogs build goes through this, including the one
    # Glue's `load_table` reads the metadata file with.
    def _load_file_io(self, properties: Any = None, location: str | None = None) -> Any:
        vended = _fetch(self.name)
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


def _rebuild(cls: type, name: str, properties: dict[str, str]) -> Any:
    return cls(name, **properties)


def _botocore_session(catalog_name: str) -> Any:
    """A botocore session whose only credentials are those vended for the catalog."""
    import botocore.session
    from botocore.config import Config
    from botocore.credentials import (
        CredentialProvider,
        CredentialResolver,
        DeferredRefreshableCredentials,
    )
    from pyiceberg.io import S3_ACCESS_KEY_ID, S3_SECRET_ACCESS_KEY, S3_SESSION_TOKEN

    def refresh() -> dict[str, Any]:
        vended = _fetch(catalog_name)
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
    session.set_default_client_config(Config(connect_timeout=_CONNECT_TIMEOUT_S))
    session.register("needs-retry.glue", _give_up_when_unreachable)
    return session


# A node that can't reach the catalog, such as a serverless cluster in another region,
# gets no answer at all, and with botocore's 60 s connect timeout and PyIceberg's 10
# retries a planning task waited 11 minutes before failing. AWS answers a connect
# within milliseconds. Glue gets fewer attempts only for failed connects, as its
# retries are also what rides out throttling. An S3 Tables catalog has one count for
# every kind of retry.
_CONNECT_TIMEOUT_S = 5
_CONNECT_ATTEMPTS = 4


# botocore retries when any handler answers with a delay, so a handler can only stop
# the retries by raising.
def _give_up_when_unreachable(**event: Any) -> None:
    from botocore.exceptions import ConnectTimeoutError, EndpointConnectionError

    failure = event.get("caught_exception")
    unreachable = (ConnectTimeoutError, EndpointConnectionError)
    if event["attempts"] >= _CONNECT_ATTEMPTS and isinstance(failure, unreachable):
        raise failure


_EXPIRES_AT_MS = "s3.session-token-expires-at-ms"

# Reused while they outlast the scheduler's refresh margin, so a FileIO never gets
# shorter-lived keys than a fetch would, and botocore's refreshes within 15 minutes of
# expiry stay local. Credentials without an expiry are fetched every time.
_REUSE_MARGIN_S = 10 * 60
_fetched: dict[str, tuple[dict[str, str], float]] = {}
_fetched_lock = threading.Lock()


def _fetch(catalog_name: str) -> dict[str, str]:
    with _fetched_lock:
        cached = _fetched.get(catalog_name)
    if cached is not None and time.time() < cached[1] - _REUSE_MARGIN_S:
        return dict(cached[0])
    return _request(catalog_name)[1]


def _request(catalog_name: str) -> tuple[dict[str, str], dict[str, str]]:
    from pc_catalog_credentials import fetch  # type: ignore[import-not-found]
    from polars.exceptions import ComputeError

    try:
        entry, properties = fetch(catalog_name)
    except RuntimeError as e:
        msg = f'could not get credentials for catalog "{catalog_name}": {e}'
        raise ComputeError(msg) from e
    if (expires_at_ms := properties.get(_EXPIRES_AT_MS)) is not None:
        with _fetched_lock:
            _fetched[catalog_name] = (dict(properties), int(expires_at_ms) / 1000)
    return entry, properties


_CONNECTED_CLASSES = {
    "ConnectedGlueCatalog": ("pyiceberg.catalog.glue", "GlueCatalog"),
    "ConnectedS3TablesCatalog": ("pyiceberg.catalog.rest", "RestCatalog"),
}
_CLASS_BY_KIND = {
    "glue": "ConnectedGlueCatalog",
    "s3_tables": "ConnectedS3TablesCatalog",
}


def _connected_class(name: str) -> type[Catalog]:
    if (cls := globals().get(name)) is None:
        module, parent = _CONNECTED_CLASSES[name]
        # Threads racing on first use must all get the published class: pickle
        # refuses an instance whose class isn't the one the module attribute names.
        cls = globals().setdefault(
            name,
            type(
                name,
                (_VendingCatalog, getattr(importlib.import_module(module), parent)),
                {"__module__": __name__},
            ),
        )
    return cast("type[Catalog]", cls)


def __getattr__(name: str) -> Any:
    # The classes subclass PyIceberg's, which images without the `pyiceberg` extra
    # lack, so they are created on first use.
    if name not in _CONNECTED_CLASSES:
        msg = f"module {__name__!r} has no attribute {name!r}"
        raise AttributeError(msg)
    return _connected_class(name)
