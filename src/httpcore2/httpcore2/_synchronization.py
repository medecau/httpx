from __future__ import annotations

import threading
import types
from typing import Literal, Self

from ._exceptions import PoolTimeout, map_exceptions
from ._types import ExceptionMapping

# Our async synchronization primitives use either 'anyio' or 'trio' depending
# on if they're running under asyncio or trio.

try:
    import trio
except (ImportError, NotImplementedError):  # pragma: no cover
    trio = None  # type: ignore

try:
    import anyio
except ImportError:  # pragma: no cover
    anyio = None  # type: ignore

try:
    import sniffio
except ImportError:  # pragma: no cover
    sniffio = None  # type: ignore


def current_async_library() -> str:
    # Determine if we're running under trio or asyncio.
    # See https://sniffio.readthedocs.io/en/latest/
    if sniffio is None:  # pragma: no cover
        environment = "asyncio"
    else:
        environment = sniffio.current_async_library()

    if environment not in ("asyncio", "trio"):  # pragma: no cover
        raise RuntimeError("Running under an unsupported async environment.")

    if environment == "asyncio" and anyio is None:  # pragma: no cover
        raise RuntimeError("Running with asyncio requires installation of 'httpcore[asyncio]'.")

    if environment == "trio" and trio is None:  # pragma: no cover
        raise RuntimeError("Running with trio requires installation of 'httpcore[trio]'.")

    return environment


class AsyncLock:
    """
    This is a standard lock.

    In the sync case `Lock` provides thread locking.
    In the async case `AsyncLock` provides async locking.
    """

    def __init__(self) -> None:
        self._backend = ""

    def setup(self) -> None:
        """
        Detect if we're running under 'asyncio' or 'trio' and create
        a lock with the correct implementation.
        """
        self._backend = current_async_library()
        if self._backend == "trio":
            self._trio_lock = trio.Lock()
        elif self._backend == "asyncio":
            self._anyio_lock = anyio.Lock(fast_acquire=True)

    async def __aenter__(self) -> Self:
        if not self._backend:
            self.setup()

        # A cancellation may have arrived together with the lock. Raise it here, and not at the next `await`, which may
        # be a write that loses data already taken out of a buffer.
        if self._backend == "trio":
            await self._trio_lock.acquire()
            try:
                await trio.lowlevel.checkpoint_if_cancelled()
            except BaseException:
                self._trio_lock.release()
                raise
        elif self._backend == "asyncio":
            await self._anyio_lock.acquire()
            try:
                await anyio.lowlevel.checkpoint_if_cancelled()
            except BaseException:
                self._anyio_lock.release()
                raise

        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None = None,
        exc_value: BaseException | None = None,
        traceback: types.TracebackType | None = None,
    ) -> None:
        self.release()

    def acquire(self, *, blocking: Literal[False]) -> bool:
        """
        Take the lock if it is free, like `threading.Lock.acquire(blocking=False)`. `release()` has to follow.
        """
        if not self._backend:  # pragma: no cover
            self.setup()

        if self._backend == "trio":
            try:
                self._trio_lock.acquire_nowait()
            except trio.WouldBlock:
                return False
        elif self._backend == "asyncio":
            try:
                self._anyio_lock.acquire_nowait()
            except anyio.WouldBlock:
                return False
        return True

    def release(self) -> None:
        if self._backend == "trio":
            self._trio_lock.release()
        elif self._backend == "asyncio":
            self._anyio_lock.release()


class AsyncThreadLock:
    """
    This is a threading-only lock for no-I/O contexts.

    In the sync case `ThreadLock` provides thread locking.
    In the async case `AsyncThreadLock` is a no-op.
    """

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None = None,
        exc_value: BaseException | None = None,
        traceback: types.TracebackType | None = None,
    ) -> None:
        pass


class AsyncEvent:
    def __init__(self) -> None:
        self._backend = ""

    def setup(self) -> None:
        """
        Detect if we're running under 'asyncio' or 'trio' and create
        a lock with the correct implementation.
        """
        self._backend = current_async_library()
        if self._backend == "trio":
            self._trio_event = trio.Event()
        elif self._backend == "asyncio":
            self._anyio_event = anyio.Event()

    def set(self) -> None:
        if not self._backend:
            self.setup()

        if self._backend == "trio":
            self._trio_event.set()
        elif self._backend == "asyncio":
            self._anyio_event.set()

    async def wait(self, timeout: float | None = None) -> None:
        if not self._backend:
            self.setup()

        if self._backend == "trio":
            trio_exc_map: ExceptionMapping = {trio.TooSlowError: PoolTimeout}
            timeout_or_inf = float("inf") if timeout is None else timeout
            with map_exceptions(trio_exc_map):
                with trio.fail_after(timeout_or_inf):
                    await self._trio_event.wait()
        elif self._backend == "asyncio":
            anyio_exc_map: ExceptionMapping = {TimeoutError: PoolTimeout}
            with map_exceptions(anyio_exc_map):
                with anyio.fail_after(timeout):
                    await self._anyio_event.wait()


class AsyncSemaphore:
    def __init__(self, bound: int) -> None:
        self._bound = bound
        self._backend = ""

    def setup(self) -> None:
        """
        Detect if we're running under 'asyncio' or 'trio' and create
        a semaphore with the correct implementation.
        """
        self._backend = current_async_library()
        if self._backend == "trio":
            self._trio_semaphore = trio.Semaphore(initial_value=self._bound, max_value=self._bound)
        elif self._backend == "asyncio":
            self._anyio_semaphore = anyio.Semaphore(initial_value=self._bound, max_value=self._bound, fast_acquire=True)

    async def acquire(self, timeout: float | None = None) -> None:
        if not self._backend:
            self.setup()

        if self._backend == "trio":
            trio_exc_map: ExceptionMapping = {trio.TooSlowError: PoolTimeout}
            timeout_or_inf = float("inf") if timeout is None else timeout
            with map_exceptions(trio_exc_map):
                with trio.fail_after(timeout_or_inf):
                    await self._trio_semaphore.acquire()
        elif self._backend == "asyncio":
            anyio_exc_map: ExceptionMapping = {TimeoutError: PoolTimeout}
            with map_exceptions(anyio_exc_map):
                with anyio.fail_after(timeout):
                    await self._anyio_semaphore.acquire()

    def acquire_if_available(self) -> bool:
        """
        Acquire a permit if one is immediately available, without blocking.
        Returns True if a permit was acquired.

        Like `release()`, this requires `setup()` to have run, which any
        prior `acquire()` call ensures.
        """
        if self._backend == "trio":
            try:
                self._trio_semaphore.acquire_nowait()
            except trio.WouldBlock:
                return False
            return True
        elif self._backend == "asyncio":
            try:
                self._anyio_semaphore.acquire_nowait()
            except anyio.WouldBlock:
                return False
            return True
        return False  # pragma: no cover

    def release(self) -> None:
        if self._backend == "trio":
            self._trio_semaphore.release()
        elif self._backend == "asyncio":
            self._anyio_semaphore.release()


class AsyncShieldCancellation:
    # For certain portions of our codebase where we're dealing with
    # closing connections during exception handling we want to shield
    # the operation from being cancelled.
    #
    # with AsyncShieldCancellation():
    #     ... # clean-up operations, shielded from cancellation.

    def __init__(self) -> None:
        """
        Detect if we're running under 'asyncio' or 'trio' and create
        a shielded scope with the correct implementation.
        """
        self._backend = current_async_library()

        if self._backend == "trio":
            self._trio_shield = trio.CancelScope(shield=True)
        elif self._backend == "asyncio":
            self._anyio_shield = anyio.CancelScope(shield=True)

    def __enter__(self) -> Self:
        if self._backend == "trio":
            self._trio_shield.__enter__()
        elif self._backend == "asyncio":
            self._anyio_shield.__enter__()
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None = None,
        exc_value: BaseException | None = None,
        traceback: types.TracebackType | None = None,
    ) -> None:
        if self._backend == "trio":
            self._trio_shield.__exit__(exc_type, exc_value, traceback)
        elif self._backend == "asyncio":
            self._anyio_shield.__exit__(exc_type, exc_value, traceback)


# Our thread-based synchronization primitives...


# The sync versions of `AsyncLock` and `AsyncThreadLock`. A wrapper class would slow down each `with` block, and an
# exception from a signal handler, as for Ctrl+C, could leave the lock locked. (On Python 3.14 it can do so anyway.)
Lock = threading.Lock
ThreadLock = threading.RLock


# The garbage collector closes responses that were dropped. It runs in any thread, in the middle of whatever it does.
# `set()` and `release()` must therefore not wait for something that their own thread may hold, as those of `threading`
# would do now and then.


class Event:
    """
    Can be set several times, but only one thread may wait for it, and only once.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._lock.acquire()

    def set(self) -> None:
        try:
            self._lock.release()
        except RuntimeError:
            pass  # It was set before.

    def wait(self, timeout: float | None = None) -> None:
        if timeout is None or timeout == float("inf"):
            timeout = -1
        if not self._lock.acquire(timeout=timeout):
            raise PoolTimeout()


class Semaphore:
    def __init__(self, bound: int) -> None:
        self._lock = ThreadLock()
        self._permits = bound
        self._waiting: list[Event] = []

    def acquire(self, timeout: float | None = None) -> None:
        turn = Event()
        with self._lock:
            # Join the queue first: the garbage collector may release a permit at any point.
            self._waiting.append(turn)
            self._hand_out_permits()
        try:
            turn.wait(timeout)
        except BaseException as exc:
            with self._lock:
                try:
                    self._waiting.remove(turn)
                except ValueError:
                    pass  # The permit arrived at the last moment.
                else:
                    raise
            if not isinstance(exc, PoolTimeout):
                self.release()
                raise

    def acquire_if_available(self) -> bool:
        with self._lock:
            if not self._permits:
                return False
            self._permits -= 1
            return True

    def release(self) -> None:
        with self._lock:
            self._permits += 1
            self._hand_out_permits()

    def _hand_out_permits(self) -> None:
        while self._permits and self._waiting:
            # No garbage collection can start before `pop()`, because nothing is called or created until then.
            self._permits -= 1
            self._waiting.pop(0).set()


class ShieldCancellation:
    # Thread-synchronous codebases don't support cancellation semantics.
    # We have this class because we need to mirror the async and sync
    # cases within our package, but it's just a no-op.
    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None = None,
        exc_value: BaseException | None = None,
        traceback: types.TracebackType | None = None,
    ) -> None:
        pass
