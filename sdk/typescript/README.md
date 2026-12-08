# threads3 TypeScript SDK

Async JSON-RPC protocol client for threads3. Local mode starts `threads3 sdk`; remote mode connects to the `x/serve` WebSocket endpoint.

```ts
import { Client, defineTool } from "threads3";
import { z } from "zod";

const lookup = defineTool({
  name: "lookup",
  schema: z.object({ order_id: z.string() }),
  execute: async ({ order_id }) => "in transit",
});

await using client = await Client.connect({ model: "anthropic:claude-sonnet-4-5" });
const thread = await client.threads.create({ tools: [lookup] });
for await (const event of thread.stream("Where is order 42?")) {
  if (event.type === "text_delta") process.stdout.write(event.text);
}
```
