# ens-registrations

`NameRegistered` and `NameRenewed` events of the ENS `.eth` BaseRegistrar
(`0x57f1887a8BF19b14fC0dF6Fd9B2acc9Af147eA85`, mainnet), from block 26580000 (about a day of
history when this was written).

Why the BaseRegistrar and not a registrar controller: ENS has replaced its controller before, and
the controllers' own `NameRegistered` event (the one carrying the readable name) has more than one
signature. The BaseRegistrar emits one stable event for every registration whichever controller
made it. The cost of that choice is that the event carries the label hash (`id`), the owner and the
expiry, not the plain-text name.

## Run it

You need an Ethereum mainnet RPC URL that serves old logs. `nuthatch.toml` holds no endpoint; it
comes from the environment.

```sh
export NUTHATCH_RPC="$YOUR_MAINNET_RPC_URL"
cd examples/ens-registrations
nuthatch dev --dir . --seal-direct --concurrency 4
```

From another shell:

```sh
nuthatch sql --dir . "SELECT count(*) AS registrations, min(block_number) AS first_block, max(block_number) AS last_block FROM base_registrar__name_registered"
nuthatch sql --dir . "SELECT * FROM registrations_per_day ORDER BY day DESC LIMIT 5"
```

## Expected first run

Measured on 8 December 2026, Alchemy mainnet RPC, debug build. The backfill of blocks
26580000..=26586385 sealed 427 events (registrations and renewals) in 1 s, then followed the tip:

```text
 registrations | first_block | last_block
---------------+-------------+------------
 21            | 26580813    | 26586117
(1 row)

 day                  | registrations
----------------------+---------------
 2026-12-08T00:00:00Z | 14
 2026-12-07T00:00:00Z | 7
(2 rows)
```

Registration volume varies a lot from day to day; a wider window or a later run gives different
counts. The earliest day is partial because the window starts mid-day.
