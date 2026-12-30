# Use it for your own events

The service watches a stream of events: something happens, with a time, to someone or something. It
learns what is normal, flags what is not, says why, and learns from your answers. What the events are
about is described in one small file. No code has to change.

| Use case | One event | It is about | Tested on |
| --- | --- | --- | --- |
| `payments` (default) | A payment | An account | Simulated and real payments with fraud labels |
| `logins` | A login attempt | A user | Invented logins only |
| `machines` | A sensor reading | A machine | See `air_compressor` |
| `air_compressor` | A sensor reading | A compressor on a metro train | Seven months of real readings with four real air leaks |
| `wikipedia` | An edit of an article | An editor | Real edits, live or from the last days |

Results are in [`evaluation_public_data.md`](evaluation_public_data.md).

## Choose one

```bash
USE_CASE=logins PYTHONPATH=. python scripts/run_all.py --config configs/demo.yaml
```

Open http://localhost:8000. With Docker: `USE_CASE=logins docker compose up --build`. The events of this
demo are invented from the examples in the file. You can also write `use_case: logins` in your config.

## Watch something real, live

```bash
PYTHONPATH=. python scripts/run_all.py --config configs/live_wikipedia.yaml
```

This follows English Wikipedia while people edit it, about 40 edits a minute, usually one or two seconds
after they happened. It needs internet access and no account. Open http://localhost:8000.

1. It starts six hours in the past and catches up in about three minutes, so that there is something to learn from.
2. When an editor undoes an edit, the stream says so, and the service notes the edit as a problem. Nobody has
   to click anything. After catching up there are usually a few hundred of them.
3. Press **Train on reports**, wait until both models have scored 500 edits (a quarter of an hour), and press
   **Use version 2**. From then on it flags edits that are likely to be undone.
4. Every alert has a link to the edit, so you can judge for yourself.

- **Undone is not the same as bad.** Editors also disagree, and good edits get undone.
- Editors are shown as a short code and not by name. The link does lead to the public page with their name.
- If you read a lot or run it for long, Wikimedia asks for a contact: set `streaming.wikipedia.user_agent`.
- Anyone can undo an edit, so anyone can influence what the model learns. A person still approves each model.

## Describe your own

1. Copy the closest file in `configs/use_cases`, for example to `configs/use_cases/orders.yaml`.
2. Change the words and fields:

   ```yaml
   events:
     words:
       event: order              # the dashboard says "Orders look normal"
       events: orders
       entity: customer          # events are followed per customer
       entities: customers
       problem: fake order       # what you want to find
       problems: fake orders
       confirm: Fake order       # the two buttons on an alert
       deny: Real order
     numbers:
       price: {label: price, plural: prices, unit: EUR, min: 0}
       items: {label: number of items, plural: numbers of items, min: 0, decimals: 0}
     categories:
       country: {label: country, plural: countries, count_different: true}
       payment_method: {label: payment method, plural: payment methods, values: [card, invoice]}
     ids:
       address_id: {label: address, plural: addresses}
   ```
3. Start with `USE_CASE=orders`. Mistakes in the file are listed at startup.
4. Send events. Every event needs `event_id`, `ts` (Unix seconds) and `entity_id`, plus your fields:

   ```bash
   curl -X POST http://127.0.0.1:8000/score -H "content-type: application/json" -d '{
     "event_id": "o-1", "ts": 1790000000, "entity_id": "customer 17", "price": 250.0, "items": 3,
     "country": "DE", "payment_method": "invoice", "address_id": "a-99"}'
   ```

   Or read them from Kafka. `/docs` shows the exact fields.

### Which kind of field?

| Kind | For | What the service does with it |
| --- | --- | --- |
| `numbers` | Amounts, temperatures, durations | Uses the value, and per entity its total, average and variation |
| `categories` | A few known values: country, mode, type | Notices when the mix changes. The learned model uses them directly |
| `ids` | Names with very many values: shop, IP address | Counts how many different ones an entity uses |

### Details that matter

- **`follow`** chooses what is followed for a number: `sum`, `mean`, `std` (variation) and `change` (distance
  from the entity's own average). Use `[mean, std, change]` for sensors: a total of temperatures means
  nothing, and no two machines run alike.
- **`window_seconds`** in the same file under `feature_engineering` is how far back the service looks per
  entity. Choose it so that a normal entity has several events in it.
- **Quote `"on"`, `"off"`, `"yes"`, `"no"` and the country `"NO"`** in YAML. Without quotes they become true and false.
- Numbers are kept with six decimals. Use a smaller unit if yours are tiny.
- For synthetic demo events, each number needs an `example`, each category `values` or `examples`, and
  each id an `example_count`.
- Changing the fields starts the service from a clean state. Reported problems are kept, but older events
  that lack a new field are not learned from.

## When it fits, and when it does not

It fits when there are many events, each belongs to an entity with a history, and problems show in a
single event or in how an entity behaves for a while.

- **You need reports.** Without them it only finds what is unusual, which is often not what matters. In every
  labelled test, learning from reports was far better.
- **Give it good inputs.** On real fraud, the learned model found 86% with good inputs and 8% with poor ones.
- **Drift checks need a crowd.** They compare all recent events with earlier ones. A single machine wanders with
  load and weather, and would raise them most of the time. `air_compressor.yaml` turns them off for this reason.
- **Not for images, sound or free text**, and not for forecasts such as "this part fails in ten days".

In the API, `fraud` stands for whatever you look for, in every use case: `kind=fraud`, `known_frauds`. When
you report, you can write `is_problem` instead of `is_fraud`.
