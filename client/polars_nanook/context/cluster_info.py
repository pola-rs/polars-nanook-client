from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    import polars_nanook.polars_nanook as pcr


@dataclass
class ComputeVersions:
    """Versions of the compute plane components."""

    inner: pcr.ComputeVersionsPy

    @property
    def compute_plane_version(self) -> str:
        """Version of the compute plane."""
        return self.inner.compute_plane_version

    @property
    def polars_python_version(self) -> str:
        """Version of the Polars Python package on the cluster."""
        return self.inner.polars_python_version

    @property
    def polars_rust_revision(self) -> str:
        """Git revision of the Polars Rust crates on the cluster."""
        return self.inner.polars_rust_revision


@dataclass
class ClusterInfo:
    """Static information about a compute cluster."""

    inner: pcr.ClusterInfoPy

    @property
    def anonymous_result_location(self) -> str | None:
        """Directory where results of queries without an explicit sink are written.

        This is the cluster's `scheduler.anonymous_result_location` setting as a
        URL ending in `/`, e.g. `s3://bucket/query_outputs/`. Each query writes
        its result to `<anonymous_result_location><query_id>/`. `None` if the
        cluster has no such location configured.
        """
        return self.inner.anonymous_result_location

    @property
    def versions(self) -> ComputeVersions:
        """Versions of the compute plane components."""
        return ComputeVersions(self.inner.versions)

    @property
    def allow_local_sinks(self) -> bool:
        """Whether queries may write to the cluster's local filesystem."""
        return self.inner.allow_local_sinks

    @property
    def allow_local_scans(self) -> bool:
        """Whether queries may read from the cluster's local filesystem."""
        return self.inner.allow_local_scans

    @property
    def max_workers_per_query(self) -> int | None:
        """Most workers a single query can use, `None` if unlimited.

        Queries that ask for more workers are capped to this limit.
        """
        return self.inner.max_workers_per_query

    @property
    def default_workers_per_query(self) -> int | None:
        """Workers a query uses when it doesn't set a number of workers.

        `None` if such a query uses all available workers.
        """
        return self.inner.default_workers_per_query
