---
layout: default
title: Introduction
nav_order: 1
---

# [](#header-1)Introduction

# [](#header-2)Simple Example:

XKNX is using [asyncio](https://www.python.org/dev/peps/pep-3156/) for single-threaded concurrent code using coroutines.

This allows concurrency in a thread safe manner.

```python
import anyio
from xknx import XKNX

async def main():
    async with XKNX() as xknx:
        # USING THE XKNX OBJECT, e.g. for
        # controlling lights, dimmers, shutters

anyio.run(main)
```

# [](#header-2)Explanation En Dé­tail:

```python
async def main():
```

`main()` function. The `async` qualifier marks the function asy an asyncio function. See [asyncio](https://www.python.org/dev/peps/pep-3156/) documentation for details.


```python
    async with XKNX() as xknx:
        ...
```

Initialization of XKNX object. Constructor may take several arguments like a reference to the asyncio-loop or various callbacks for device updates or telegram received. See [XKNX object documentation](/xknx) for details.

Within the async context the `XKNX` object is connected to a KNX/IP device using either a tunnel or Multicast UDP.

When exiting the context the connection is torn down automatically.

