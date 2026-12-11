from __future__ import annotations

import asyncio
import json
import time
import typing
from abc import ABC, abstractmethod
from typing import TYPE_CHECKING, Any, Literal, overload

from polars._utils.various import _in_notebook, display_dot_graph

# needed for eval
from polars.exceptions import (  # noqa: F401
    ColumnNotFoundError,
    ComputeError,
    DuplicateError,
    InvalidOperationError,
    NoDataError,
    SchemaError,
    SchemaFieldNotFoundError,
    ShapeError,
    SQLSyntaxError,
    StringCacheMismatchError,
    StructFieldNotFoundError,
)

from polars_nanook import constants
from polars_nanook._tracing import traced
from polars_nanook.polars_nanook import PlanFormatPy
from polars_nanook.query.query_detail import QueryDetail
from polars_nanook.query.query_info import QueryInfo
from polars_nanook.query.query_result import new_query_result
from polars_nanook.query.query_status import QueryStatus
from polars_nanook.query.shared_query import DEFAULT_EXPIRES_IN, _share_finished_query

if TYPE_CHECKING:
    import threading
    from datetime import timedelta
    from pathlib import Path
    from uuid import UUID

    import polars_nanook.polars_nanook as pcr
    from polars_nanook._typing import (
        PlanType,
    )
    from polars_nanook.context import ClientContext, ComputeContext
    from polars_nanook.query.dst import Dst
    from polars_nanook.query.query_result import QueryResult
    from polars_nanook.query.shared_query import SharedQuery


class ArrowStreamExportable(typing.Protocol):
    def __arrow_c_stream__(self, requested_schema: object | None = None) -> object: ...


def get_timeout() -> int:
    import os

    # Defaults to 1 year.
    return int(os.environ.get("POLARS_TIMEOUT_MS", 31536000000))


def check_timeout(t0: float, duration: int) -> None:
    elapsed = int((time.time() - t0) * 1000)
    if duration - elapsed < 0:
        msg = f"POLARS_TIMEOUT_MS has elapsed: time in ms: {duration}"
        raise TimeoutError(msg)


# Not to be mistaken with `polars.InProgressQuery` which is local
class InProgressQueryRemote(ABC):
    """Abstract base class for an in progress remote query."""

    _query_id: UUID

    @abstractmethod
    def get_status(self) -> QueryStatus:
        """Get the current status of the query."""

    @abstractmethod
    async def await_result_async(self, *, raise_on_failure: bool = True) -> QueryResult:
        """Await the result of the query asynchronously and return the result.

        Parameters
        ----------
        raise_on_failure
            Raise an error if the query failed.
        """

    @abstractmethod
    def await_result(
        self, *, raise_on_failure: bool = True, silent: bool | None = None
    ) -> QueryResult:
        """Block the current thread until the query is processed and get a result.

        Parameters
        ----------
        raise_on_failure
            Raise an error if the query failed.
        silent
            Don't print to stdout during blocking execution.
        """

    @abstractmethod
    def cancel(self) -> None:
        """Cancel the execution of the query."""

    @abstractmethod
    def _share_workspace_id(self) -> UUID:
        """The workspace the query is shared from."""

    @traced
    def share(
        self, *, expires_in: timedelta | None = DEFAULT_EXPIRES_IN
    ) -> SharedQuery:
        """Create a link that shows the profile of this query to anyone who has it.

        Whoever opens the link needs no account. They see the profile of this
        query, but not the workspace, its other queries or the data. The query
        must have finished, also when it failed or was canceled.

        Parameters
        ----------
        expires_in
            How long the link keeps working, at least one hour. `None` makes a
            link that never expires.

        Examples
        --------
        >>> query = lf.remote(ctx).sink_parquet("s3://bucket/out/")
        >>> query.await_result()
        >>> query.share().url
        'https://nanook.pola.rs/portal/share/query?token=...'
        """
        if not self.get_status().is_done():
            msg = "the query has not finished yet; call `await_result()` before sharing it"
            raise InvalidOperationError(msg)
        return _share_finished_query(
            self._share_workspace_id(), self._query_id, expires_in
        )

    @traced
    def _poll_status_until_done(self) -> QueryStatus:
        """Poll the status of the query until it is either completed or failed."""
        i = 0
        ms = get_timeout()
        t0 = time.time()
        while not (status := self.get_status()).is_done():
            i += 1
            time.sleep(min(1, 0.05 * 1.5 ** min(30, i)))
            check_timeout(t0, ms)

        return status


class ProxyQuery(InProgressQueryRemote):
    """A Polars Nanook proxy mode query.

    .. note::
     This object is returned when spawning a new query on a compute cluster running
     in proxy mode. It should not be instantiated directly by the user.

    Examples
    --------
    >>> ctx = pn.ComputeContext(connection_mode="proxy")
    >>> query = lf.remote(ctx).sink_parquet(...)
    >>> type(query)
    <class 'polars_nanook.query.query.ProxyQuery'>
    """

    def __init__(self, query_id: UUID, workspace_id: UUID, dst: Dst | str | Path):
        self._query_id = query_id
        self._workspace_id = workspace_id
        self._dst = dst

    def get_status(self) -> QueryStatus:
        query = constants.API_CLIENT.get_query(self._workspace_id, self._query_id)
        query_status = QueryStatus._from_api_model(query.query.status_code)
        return query_status

    def _get_result(
        self, status: QueryStatus, *, raise_on_failure: bool = True
    ) -> QueryResult:
        result_raw = constants.API_CLIENT.get_query_result(self._query_id)
        result = new_query_result(
            QueryInfo(id=self._query_id, inner=result_raw), status, self._dst
        )
        result._workspace_id = self._workspace_id

        if raise_on_failure and status == QueryStatus.FAILED:
            result.raise_err()

        return result

    async def await_result_async(
        self, *, raise_on_failure: bool = True, silent: bool | None = None
    ) -> QueryResult:
        with SpinnerRepr(query_id=self._query_id, client=None, silent=silent):
            status = self._poll_status_until_done()
        return self._get_result(status, raise_on_failure=raise_on_failure)

    def await_result(
        self, *, raise_on_failure: bool = True, silent: bool | None = None
    ) -> QueryResult:
        with SpinnerRepr(query_id=self._query_id, client=None, silent=silent):
            status = self._poll_status_until_done()

        return self._get_result(status, raise_on_failure=raise_on_failure)

    def cancel(self) -> None:
        constants.API_CLIENT.cancel_proxy_query(
            workspace_id=self._workspace_id, query_id=self._query_id
        )

    def _share_workspace_id(self) -> UUID:
        return self._workspace_id

    def __repr__(self) -> str:
        status = self.get_status()
        return f"ProxyQuery(id={self._query_id}, status={status})"

    def _repr_html_(self) -> str:
        """Format output data in HTML for display in Jupyter Notebooks."""
        status = self.get_status()
        status_color = (
            "#4CAF50"
            if status.is_done() and status == QueryStatus.SUCCESS
            else "#FFC107"
            if not status.is_done()
            else "#f44336"
        )

        return f"""
        <div style="padding: 12px; border: 1px solid #ddd; border-radius: 4px; background: white; max-width: 600px;">
            <h3 style="margin: 0 0 12px 0; color: #333; font-family: sans-serif; font-size: 16px; font-weight: 600;">Direct InProgressQuery</h3>
            <table style="border-collapse: collapse; font-family: monospace; font-size: 12px; width: 100%;">
                <tr>
                    <td style="padding: 4px 12px 4px 0; color: #666;">Query ID:</td>
                    <td style="padding: 4px 0; font-weight: 500;"><code style="background: #f5f5f5; padding: 2px 6px; border-radius: 3px; font-size: 11px;">{self._query_id}</code></td>
                </tr>
                <tr>
                    <td style="padding: 4px 12px 4px 0; color: #666;">Status:</td>
                    <td style="padding: 4px 0;"><span style="color: {status_color}; font-weight: 600;">{status}</span></td>
                </tr>
            </table>
            <div style="margin-top: 12px; padding-top: 12px; border-top: 1px solid #eee; font-family: sans-serif; font-size: 11px; color: #666;">
                💡 Use <code style="background: #f5f5f5; padding: 2px 4px; border-radius: 3px;">await_result()</code> to get the query result
            </div>
        </div>
        """


class DirectQuery(InProgressQueryRemote):
    """A Polars Nanook direct connect query.

    .. note::
     This object is returned when spawning a new query on a compute cluster running
     in direct connect mode. It should not be instantiated directly by the user.

    Examples
    --------
    >>> ctx = pn.ComputeContext(connection_mode="direct")
    >>> query = lf.remote(ctx).sink_parquet(...)
    >>> type(query)
    <class 'polars_nanook.query.query.DirectQuery'>
    """

    def __init__(
        self,
        query_id: UUID,
        client: pcr.SchedulerClient,
        cluster: ComputeContext | ClientContext,
        dst: Dst | str | Path,
    ):
        self._query_id = query_id
        self._client = client
        self._cluster = cluster
        self._dst = dst
        self._tag: bytes | None = None

        assert cluster._compute_id is not None

    def get_status(self) -> QueryStatus:
        status_code = self._client.get_direct_query_status(self._query_id)
        return QueryStatus._from_api_model(status_code)

    def _await_result_via_wait(self, *, raise_on_failure: bool) -> QueryResult:
        query_info_py = self._client.get_direct_query_result(
            self._query_id, timeout_ms=get_timeout()
        )
        query_info = QueryInfo(self._query_id, query_info_py)

        assert query_info_py.status is not None

        status = QueryStatus._from_api_model(query_info_py.status)
        result = new_query_result(query_info, status, self._dst, query=self)

        if raise_on_failure and status == QueryStatus.FAILED:
            result.raise_err()

        return result

    async def await_result_async(self, *, raise_on_failure: bool = True) -> QueryResult:
        return await asyncio.to_thread(
            self._await_result_via_wait, raise_on_failure=raise_on_failure
        )

    def _get_stream(self) -> ArrowStreamExportable:
        res = self._client.scan_flight(query_id=self._query_id)
        if not res:
            # scan_flight will return None if the query is not in a state
            # to be scanned, so we can do the query error handling in python.
            # So, handle the error here.
            self._raise_if_failed()
            msg = "Unknown query status"
            raise AssertionError(msg)
        else:
            return res

    def _raise_if_failed(self) -> None:
        """Raise the error of a failed or canceled query.

        A broken result stream only reports that it broke, not why. This raises the
        query's own error instead. It does nothing for a running or succeeded query.
        """
        if self.get_status() not in (
            QueryStatus.FAILED,
            QueryStatus.CANCELED,
            QueryStatus.CANCELING,
        ):
            return
        result = self._await_result_via_wait(raise_on_failure=True)
        if result.status == QueryStatus.CANCELED:
            msg = "Query was canceled"
            raise RuntimeError(msg)

    def await_result(
        self, *, raise_on_failure: bool = True, silent: bool | None = None
    ) -> QueryResult:
        with SpinnerRepr(query_id=self._query_id, client=self._client, silent=silent):
            return self._await_result_via_wait(raise_on_failure=raise_on_failure)

    def cancel(self) -> None:
        self._client.cancel_direct_query(self._query_id)

    def delete_result(self) -> None:
        self._client.delete_direct_query_result(self._query_id)

    def _share_workspace_id(self) -> UUID:
        from polars_nanook.context import ComputeContext

        if isinstance(self._cluster, ComputeContext):
            return self._cluster.workspace.id
        msg = (
            "a query sent with a `ClusterContext` has no known workspace; share it"
            " with `pn.share_query(query_id, workspace=...)`"
        )
        raise InvalidOperationError(msg)

    @overload
    def graph(
        self,
        plan_type: PlanType = ...,
        *,
        show: bool = ...,
        output_path: str | Path | None = ...,
        raw_output: Literal[False] = False,
        figsize: tuple[float, float] = ...,
    ) -> None: ...

    @overload
    def graph(
        self,
        plan_type: PlanType = ...,
        *,
        show: bool = ...,
        output_path: str | Path | None = ...,
        raw_output: Literal[True],
        figsize: tuple[float, float] = ...,
    ) -> str: ...

    @overload
    def graph(
        self,
        plan_type: PlanType = ...,
        *,
        show: bool = ...,
        output_path: str | Path | None = ...,
        raw_output: bool,
        figsize: tuple[float, float] = ...,
    ) -> str | None: ...

    def graph(
        self,
        plan_type: PlanType = "physical",
        *,
        show: bool = True,
        output_path: str | Path | None = None,
        raw_output: bool = False,
        figsize: tuple[float, float] = (16.0, 12.0),
    ) -> str | None:
        """Return the query plan as dot diagram.

        Parameters
        ----------
        plan_type: {'physical', 'ir'}
            Plan visualization to return.

            * physical: The executed physical plan/stages.
            * ir: The optimized query plan before execution.
        show
            Show the figure.
        output_path
            Write the figure to disk.
        raw_output
            Return dot syntax. This cannot be combined with `show` and/or `output_path`.
        figsize
            Passed to matplotlib if `show == True`.
        """
        if plan_type == "ir":
            plans = self._client.get_direct_query_plan(query_id=self._query_id, ir=True)
            if plans.format != PlanFormatPy.Dot or plans.ir_plan is None:
                msg = "no dot diagram created for this query.\n\nConsider setting 'plan_type' to 'dot'"
                raise NoDataError(msg)
            dot = plans.ir_plan
        elif plan_type == "physical":
            plans = self._client.get_direct_query_plan(
                query_id=self._query_id,
                phys=PlanFormatPy.Dot,
            )
            if plans.phys_plan is None:
                msg = "no physical plan was created for this query"
                raise NoDataError(msg)
            dot = plans.phys_plan
        else:
            msg = f"plan_type should be one of: {{'physical', 'ir'}}, got {plan_type}"
            raise ValueError(msg)

        # matplotlib <= 3.9 produces a warning, which makes it impossible to show graph
        # when debugging a test, because tests fail on warnings.
        #
        # See https://github.com/matplotlib/matplotlib/issues/30249/
        #
        # The workaround is to suppress the warning.
        #
        # This is needed for matplotlib 3.9, which is the highest available version for
        # Python 3.9. It is fixed in matplotlib 3.10. Once we require Python 3.10,
        # we can also require matplotlib 3.10, and remove this workaround.
        import warnings

        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            return display_dot_graph(
                dot=dot,
                show=show,
                output_path=output_path,
                raw_output=raw_output,
                figsize=figsize,
            )

    def plan(
        self,
        plan_type: PlanType = "physical",
    ) -> str:
        """Return the executed plan in string format.

        Parameters
        ----------
        plan_type: {'physical', 'ir'}
            Plan visualization to return.

            * physical: The executed physical plan/stages. Empty for queries
              that have none, such as GPU queries; ask for 'ir' instead.
            * ir: The optimized query plan before execution.

        """
        if plan_type == "physical":
            plans = self._client.get_direct_query_plan(
                query_id=self._query_id,
                phys=PlanFormatPy.Explain,
            )
            return plans.phys_plan or ""
        elif plan_type == "ir":
            plans = self._client.get_direct_query_plan(query_id=self._query_id, ir=True)
            if plans.format != PlanFormatPy.Explain:
                return ""
            return plans.ir_plan or ""
        else:
            msg = "expected either one of {'physical', 'ir'}"
            raise ValueError(msg)

    def _stage_graph(self) -> dict[str, Any]:
        """Return the stage graph of the physical plan, parsed from JSON."""
        plans = self._client.get_direct_query_plan(
            query_id=self._query_id,
            phys=PlanFormatPy.Json,
        )
        if plans.phys_plan is None:
            msg = "no physical plan was created for this query"
            raise NoDataError(msg)
        stage_graph: dict[str, Any] = json.loads(plans.phys_plan)
        return stage_graph

    def __repr__(self) -> str:
        status = self.get_status()
        return f"DirectQuery(id={self._query_id}, status={status})"

    def _repr_html_(self) -> str:
        """Format output data in HTML for display in Jupyter Notebooks."""
        status = self.get_status()
        status_color = (
            "#4CAF50"
            if status.is_done() and status == QueryStatus.SUCCESS
            else "#FFC107"
            if not status.is_done()
            else "#f44336"
        )

        return f"""
        <div style="padding: 12px; border: 1px solid #ddd; border-radius: 4px; background: white; max-width: 600px;">
            <h3 style="margin: 0 0 12px 0; color: #333; font-family: sans-serif; font-size: 16px; font-weight: 600;">Direct InProgressQuery</h3>
            <table style="border-collapse: collapse; font-family: monospace; font-size: 12px; width: 100%;">
                <tr>
                    <td style="padding: 4px 12px 4px 0; color: #666;">Query ID:</td>
                    <td style="padding: 4px 0; font-weight: 500;"><code style="background: #f5f5f5; padding: 2px 6px; border-radius: 3px; font-size: 11px;">{self._query_id}</code></td>
                </tr>
                <tr>
                    <td style="padding: 4px 12px 4px 0; color: #666;">Status:</td>
                    <td style="padding: 4px 0;"><span style="color: {status_color}; font-weight: 600;">{status}</span></td>
                </tr>
            </table>
            <div style="margin-top: 12px; padding-top: 12px; border-top: 1px solid #eee; font-family: sans-serif; font-size: 11px; color: #666;">
                Use <code style="background: #f5f5f5; padding: 2px 4px; border-radius: 3px;">await_result()</code> to get the query result<br>
            </div>
        </div>
        """


class SpinnerRepr:
    def __init__(
        self,
        query_id: UUID,
        client: pcr.SchedulerClient | None,
        *,
        silent: bool | None,
    ) -> None:
        self.label = f"computing query: {query_id}"
        self._done = False
        self._thread: None | threading.Thread = None
        self._notebook = _in_notebook()
        self._query_id = query_id
        self._client = client
        self._silent = silent

    def start(self) -> SpinnerRepr:
        self._done = False

        # TODO: Enable this later for top level calls in notebooks
        return self

    def stop(self) -> None:
        self._done = True

        if self._thread is not None:
            self._thread.join()
            if self._notebook:
                from IPython.display import clear_output

                clear_output(wait=True)
            else:
                print("\r", end=f"query: {self._query_id} done")

    def pretty_html(self) -> None:
        from IPython.display import HTML, clear_output, display

        assert self._client is not None
        try:
            while not self._done:
                detail = QueryDetail._from_inner(
                    self._client.get_query_details(self._query_id)
                )
                clear_output(wait=True)
                display(HTML(detail._repr_html_()))
                time.sleep(0.5)
        except RuntimeError:
            # cannot access observatory
            self.spin()

    def pretty(self) -> None:
        assert self._client is not None
        frames = ["⠋", "⠙", "⠹", "⠸", "⠼", "⠴", "⠦", "⠧", "⠇", "⠏"]
        n = len(frames)
        i = 0
        label = ""
        try:
            while not self._done:
                print(f"\r{frames[i % n]} {label:<75}", end="", flush=True)

                if i % 5 == 0:
                    detail = QueryDetail._from_inner(
                        self._client.get_query_details(self._query_id)
                    )
                    metrics = [
                        f"{len(detail.finished_stages)}/{detail.total_num_stages} stages"
                    ]
                    if detail.total_rows_read is not None:
                        metrics.append(f"{detail.total_rows_read} rows read")
                    if detail.total_bytes_shuffled is not None:
                        metrics.append(f"{detail.total_bytes_shuffled} bytes shuffled")
                    label = " | ".join(metrics)

                i += 1

                time.sleep(0.1)
        except RuntimeError:
            # cannot access observatory
            self.spin()

    def spin(self) -> None:
        frames = ["⠋", "⠙", "⠹", "⠸", "⠼", "⠴", "⠦", "⠧", "⠇", "⠏"]
        n = len(frames)
        i = 0
        while not self._done:
            print(f"\r{frames[i % n]} {self.label}", end="", flush=True)
            i += 1
            time.sleep(0.1)

    def __enter__(self) -> SpinnerRepr:
        return self.start()

    def __exit__(self, *args: object) -> None:
        self.stop()
