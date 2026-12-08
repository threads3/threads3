# threads3 Python SDK

Async protocol client for threads3. In local mode it starts `threads3 sdk` and speaks newline-delimited JSON-RPC over stdio; in remote mode it connects to an `x/serve` WebSocket endpoint.

```python
from threads3 import Client, tool

@tool
def lookup(order_id: str) -> str:
    return "in transit"

async with Client(model="anthropic:claude-sonnet-4-5") as client:
    thread = await client.threads.create(tools=[lookup])
    async for event in thread.stream("Where is order 42?"):
        if event.type == "text_delta":
            print(event.text, end="")
        elif event.type == "approval":
            await event.approve()
```
