# Route handoff

With Node.js 22+ and the Rust Wasm target installed, run
`node examples/offline-projections/serve.mjs` from the checkout root. The
launcher builds a temporary loopback member and deploys a [guest](src/lib.rs)
with two drivers and a dispatcher. Keep it private. Anyone able to reach it
can retrieve all three test credentials. Ctrl+C removes the temporary data.

Run this example in Node with the printed origin. Alice downloads two
parcels. A dispatcher moves P01 to Karim and Alice resumes from her cursor.
She receives a removal without Karim's address or name.

```js
const origin = process.argv[2]
const { Alice, dispatcher } = await fetch(origin + "/accounts").then(r => r.json())
const call = async (path, body) => (await fetch(origin + "/v1/" + path, {
  method: "POST",
  headers: { "content-type": "application/json" },
  body: JSON.stringify({ db: "demo", module: "routes", ...body }),
})).json()
const route = { name: "route", args: { driver: "Alice" }, credentials: Alice,
  version: 1, projection_version: 1 }
const baseline = await call("projection", route)
await call("mutate", { name: "put", credentials: dispatcher,
  args: { parcel: "P01", driver: "Karim", label: "Rose Lane", public_note: false } })
if (baseline.complete) console.log(await call("projection", { ...route, cursor: baseline.cursor }))
```

See the [protocol guide](../../PROJECTIONS.md) for staging partial pages,
reconnecting after a failure, and responding to a reset or denial.
