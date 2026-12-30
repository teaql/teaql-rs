# Case 008 · Four sales breakdowns per store with `statsFrom`

A regional manager needs to reconcile the order queue with paid sales. The
[report](rust-app-console/src/main.rs) loads one page of stores with four
independent sets of groups. Every row in a group has an order count (`orders`)
and a sum of `total_minor` (`amount`, in CNY fen).

| Result on each store | Orders in October 2026 | Group key |
| --- | --- | --- |
| `byStatus` | All | Order status ID |
| `byChannel` | Paid | Sales channel ID |
| `byMember` | Paid | Member account ID |
| `byDay` | Paid | Business date |

## Run the report

From the repository root, use a Rust toolchain with edition 2024 support.
Cargo builds against the local runtime through [workspace patches](Cargo.toml).
The checked-in domain crate and an in-memory SQLite database let the example
run without a code generation service or database server.

```sh
cargo run --locked --manifest-path examples/retail-stats-from/rust-app-console/Cargo.toml
bash examples/retail-stats-from/verify.sh
```

The second command runs the report twice offline with fresh databases and
checks that the model, lockfile and generated sources stay unchanged. Run
the first command once to populate the Cargo cache on a new machine.

## How the query works

In `october`, `orders()` builds a fresh typed request for CNY orders from
October 1 inclusive through November 1 exclusive. `paid()` adds the paid
status filter. Each call to `stats_from_sales_orders_as` supplies a different
alias and dimension. The store request ends with one `execute_for_list`.

For this fixture the runtime executes five SQL statements. The first selects
the stores. Each of the other four computes `COUNT` and `SUM` grouped by the
store key and one dimension across the selected stores. The parent limit
bounds the page. The runtime discards child paging for these grouped
statistics so it can attach all matching groups. The application reads the
lists by alias from `store.into_values()` and checks the rows directly. It also
checks that every grouped SQL statement filters on both date bounds and currency.

The [fixture](rust-app-console/src/fixture.rs) exercises three cases.

* E1 has one draft (10,000 fen) and one paid order (20,000 fen). Its paid
  breakdowns exclude both the draft and a November 1 payment.
* E2 has two paid orders totaling 120,000 fen. Online sales contribute
  30,000 and counter sales contribute 90,000 on separate dates.
* E3 has a paid order for 888 US cents on October 2. The CNY filter excludes
  it from every breakdown, so E3 still returns four empty lists.

## Discover the generated methods

The [Case 008 model](model.xml) defines the reverse relation from a store to
its orders. With a generator containing the current Rust Assist changes,
run these commands from this directory to inspect the relation and a group key.

```sh
cargo teaql --input model.xml rust-assist-query/retail_store.sales_order_list
cargo teaql --input model.xml rust-assist-query/sales_order.order_status
```

The domain library in `rust-lib-core` came from a local source build of the
generator. Keep it read-only. The report and fixture live in
`rust-app-console/src`.
