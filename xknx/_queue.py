__all__ = (
    '_Queue',
    'QueueFull',
    'QueueEmpty',
    'QueueShutDown',
)

import anyio
from types import GenericAlias


class QueueEmpty(Exception):
    """Raised when Queue.get_nowait() is called on an empty Queue."""
    pass


class QueueFull(Exception):
    """Raised when the Queue.put_nowait() method is called on a full Queue."""
    pass


class QueueShutDown(Exception):
    """Raised when putting on to or getting from a shut-down Queue."""
    pass


class Queue:
    """A queue, useful for coordinating producer and consumer coroutines.

    If maxsize is less than or equal to zero, the queue size is infinite. If it
    is an integer greater than 0, then "await put()" will block when the
    queue reaches maxsize, until an item is removed by get().

    Unlike the standard library Queue, you can reliably know this Queue's size
    with qsize(), since your single-threaded asyncio application won't be
    interrupted between calling qsize() and doing an operation on the Queue.
    """

    def __init__(self, maxsize=0):
        if maxsize == 0:
            maxsize = 999999
        self._w, self._r = anyio.create_memory_object_queue(maxsize)

        self._unfinished_tasks = 0
        self._finished = anyio.Event()
        self._finished.set()

    # End of the overridable methods.

    def __repr__(self):
        return f'<{type(self).__name__} {id(self):#x}>'

    def __str__(self):
        return f'<{type(self).__name__}>'

    __class_getitem__ = classmethod(GenericAlias)

    def qsize(self):
        """Number of items in the queue."""
        return self._r.statistics().current_buffer_used

    @property
    def maxsize(self):
        """Number of items allowed in the queue."""
        return self._r.statistics().max_buffer_size

    def empty(self):
        """Return True if the queue is empty, False otherwise."""
        return self._r.statistics().current_buffer_used == 0

    def full(self):
        """Return True if there are maxsize items in the queue.

        Note: if the Queue was initialized with maxsize=0 (the default),
        then full() is never True.
        """
        s = self._r.statistics()
        return s.current_buffer_used == s.max_buffer_size

    async def put(self, item):
        """Put an item into the queue.

        Put an item into the queue. If the queue is full, wait until a free
        slot is available before adding item.

        Raises QueueShutDown if the queue has been shut down.
        """
        if not self._unfinished_tasks:
            self._finished = anyio.Event()

        try:
            try:
                await self._w.send(item)
            except (anyio.EndOfStream, anyio.BrokenResourceError, anyio.ClosedResourceError):
                raise QueueShutDown from None
        except BaseException:
            if self._unfinished_tasks == 0:
                self._finished.set()
            raise
        else:
            self._unfinished_tasks += 1

    def put_nowait(self, item):
        """Put an item into the queue without blocking.

        If no free slot is immediately available, raise QueueFull.

        Raises QueueShutDown if the queue has been shut down.
        """
        try:
            try:
                await self._w.send_nowait(item)
            except (anyio.EndOfStream, anyio.BrokenResourceError, anyio.ClosedResourceError):
                raise QueueShutDown from None
            except anyio.WouldBlock:
                raise QueueFull from None
        except BaseException:
            if self._unfinished_tasks == 0:
                self._finished.set()
            raise
        else:
            self._unfinished_tasks += 1


    async def get(self):
        """Remove and return an item from the queue.

        If queue is empty, wait until an item is available.

        Raises QueueShutDown if the queue has been shut down and is empty, or
        if the queue has been shut down immediately.
        """
        try:
            return await self._r.receive(item)
        except (anyio.EndOfStream, anyio.BrokenResourceError, anyio.ClosedResourceError):
            raise QueueShutDown from None

    def get_nowait(self):
        """Remove and return an item from the queue.

        Return an item if one is immediately available, else raise QueueEmpty.

        Raises QueueShutDown if the queue has been shut down and is empty, or
        if the queue has been shut down immediately.
        """
        try:
            return await self._r.receive_nowait(item)
        except (anyio.EndOfStream, anyio.BrokenResourceError, anyio.ClosedResourceError):
            raise QueueShutDown from None
        except anyio.WouldBlock:
            raise QueueEmpty from None

    def task_done(self):
        """Indicate that a formerly enqueued task is complete.

        Used by queue consumers. For each get() used to fetch a task,
        a subsequent call to task_done() tells the queue that the processing
        on the task is complete.

        If a join() is currently blocking, it will resume when all items have
        been processed (meaning that a task_done() call was received for every
        item that had been put() into the queue).

        Raises ValueError if called more times than there were items placed in
        the queue.
        """
        if self._unfinished_tasks <= 0:
            raise ValueError('task_done() called too many times')
        self._unfinished_tasks -= 1
        if self._unfinished_tasks == 0:
            self._finished.set()

    async def join(self):
        """Block until all items in the queue have been gotten and processed.

        The count of unfinished tasks goes up whenever an item is added to the
        queue. The count goes down whenever a consumer calls task_done() to
        indicate that the item was retrieved and all work on it is complete.
        When the count of unfinished tasks drops to zero, join() unblocks.
        """
        await self._finished.wait()

    def shutdown(self, immediate=False):
        """Shut-down the queue, making queue gets and puts raise QueueShutDown.

        By default, gets will only raise once the queue is empty. Set
        'immediate' to True to make gets raise immediately instead.

        All blocked callers of put() and get() will be unblocked.

        If 'immediate', the queue is drained and unfinished tasks
        is reduced by the number of drained tasks.  If unfinished tasks
        is reduced to zero, callers of Queue.join are unblocked.
        """
        self._w.close()
        if immediate:
            self._r.close()
            if self._unfinished_tasks > 0:
                self._unfinished_tasks = 0
                self._finished.set()
