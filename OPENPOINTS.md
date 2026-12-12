# Open points

## Verified live (2026-12-12)

With the Azure CLI identity, on a workspace with an active capacity: workspace lookup, creation of Eventhouse and Eventstream, table command, wait until running (about one minute), a second deploy that keeps the items, one event sent and found in the table after about ten seconds, removal of both items.

Also verified the same day: the custom endpoint connection string used as the key-based route of an IoT Hub (in AzureIoTShipyard, scenario S15), so no identity has to be granted by hand.

## Not verified

- Service principal or managed identity: only a user identity was tried.
- Events sent before the Eventstream is `Running`: not tried, wait first.
- Throughput, batches and large events.
- A deploy interrupted halfway and repeated.
- A workspace large enough to need a second page of items (paging is tested offline only, in RestCore).

## Limits

- Deploy does not change an existing item. After a schema change the table is merged, but the Eventstream keeps the old column list: remove it first.
- One event per request.
