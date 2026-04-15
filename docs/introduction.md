---
layout: default
title: Introduction
nav_order: 1
---

# [](#header-1)Introduction

# [](#header-2)Simple Example:

XKNX is using [anyio](https://anyio.readthedocs.io/) for single-threaded concurrent code using coroutines.

This allows concurrency in a thread safe manner.

```python
import anyio
from xknx import XKNX

async def main():
    async with XKNX() as xknx:
        # USING THE XKNX OBJECT, e.g. for
        # controlling lights, dimmers, shutters
        ...

anyio.run(main)
```

# [](#header-2)Explanation En Dé­tail:

```python
async def main():
```

`main()` function. The `async` qualifier marks the function asy an async function. See [anyio](https://anyio.readthedocs.io/) documentation for details.


```python
    xknx = XKNX()
```

Initialization of XKNX object. Constructor may take several arguments like various callbacks for device updates or telegram received. See [XKNX object documentation](/xknx) for details.

```python
    async with xknx:
        ...
```

Asynchronous start of the XKNX object. Will connect to a KNX/IP device and either build a tunnel or connect through Multicast UDP.

The connection will stopped when execution leaves the async context.

This step will disconnect from Tunnels - which is important bc most of the devices have a limited amount of channels.




