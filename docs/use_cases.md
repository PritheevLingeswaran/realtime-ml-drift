# Use it for your own events

The service watches a stream of events: something happens, with a time, to someone or something. It
learns what is normal, flags what is not, says why, and learns from your answers. What the events are
about is described in one small file. No code has to change.

| Use case | One event | It is about | Problems are learned from |
| --- | --- | --- | --- |
| `weather` | A weather reading | A station, about 5,000 all over the world | Official warnings in the USA |
| `wikipedia` | An edit of an article | An editor of English Wikipedia | Edits that others undo |
| `wikipedia_page` | An edit of an article | The same for the public website, with fewer inputs | Edits that others undo |
| `payments` (default) | A payment | An account | Reports by people. Used for tests and benchmarks |

Results are in [`evaluation_public_data.md`](evaluation_public_data.md).

## Watch the weather of the world

```bash
PYTHONPATH=. python scripts/run_all.py --config configs/live_weather.yaml
```

It needs internet access and no account. Open http://localhost:8000.

1. It first reads the last 24 hours, about 220,000 readings, which takes two to three minutes. Then it fetches new readings
   every minute. Stations send in bursts: about 300 per minute before the full hour, and about 20 shortly before that.
2. In the USA, a reading counts as a problem while an official warning or advisory is in effect at the station: wind, snow, ice,
   fog, heat, cold, thunderstorms, tornadoes, hurricanes. Floods and warnings for ships are left out, because a station cannot
   measure them. Alerts show whether there was one.
3. Unlock "It learns from your answers", press **Train on reports**. When the new model has scored 1,000 new readings
   silently, after 5 to 40 minutes, press **Use version 2**.

- **For your safety, follow official warnings and not this program.** It is a demonstration.
- Stations outside of the USA are watched, but not learned from (`learn: false` in the event). Nobody tells the service
  about warnings there, and a storm without a warning would teach the model that storms are harmless.
- If the warnings cannot be fetched for half an hour, nothing is learned until they are back.
- **"Weather readings have changed"** is about the weather of the world as a whole, compared with the same hour of the first
  day. It needs one day before it starts. It notices faults, such as temperatures in Fahrenheit, but not a usual change of
  weather. After some weeks the season will set it off. Then accept the current weather as normal in the dashboard.
- `scripts/update_weather_stations.py` updates the list of stations and their warning areas.

## Watch the edits of Wikipedia

```bash
PYTHONPATH=. python scripts/run_all.py --config configs/live_wikipedia.yaml
```

This follows English Wikipedia while people edit it, about 60 edits a minute, usually about 20 seconds
after they happened. It needs internet access and no account. Open http://localhost:8000.

1. It starts six hours in the past and catches up in about five minutes, so that there is something to learn from.
2. When an editor undoes an edit, the stream says so, and the service notes the edit as a problem. Nobody has
   to click anything. After catching up there are usually a few hundred of them.
3. Press **Train on reports**, wait until both models have scored 500 edits (about ten minutes), and press
   **Use version 2**. From then on it flags edits that are likely to be undone.
4. Every alert has a link to the edit, so you can judge for yourself.

![Flagged Wikipedia edits with the reasons](images/wikipedia.png)

- **It uses a lot of data: almost 2 GB at the first start, about 300 MB at a restart, and about 300 MB per hour.** The streams contain all
  languages, and the service has to pick out the English ones. With less history it starts faster but learns less:
  `streaming.wikipedia.history_hours`.
- **It does not check facts.** It sees how many words, sentences and sources were added or removed, and the warning signs of
  Wikipedia's own filters, which read the text: possible vandalism, sources removed, a claim about a living person
  without a source, and others. A flagged edit needs a look. It is not proven to be false.
- **More history helps.** In a trial, 51% of the flagged edits were undone after learning from a day, and 41% after
  learning from six hours. If it keeps running, train again the next day.
- **Undone is not the same as bad.** Editors also disagree, and good edits get undone.
- Editors are shown as a short code and not by name. The link does lead to the public page with their name.
- If you read a lot or run it for long, Wikimedia asks for a contact: set `streaming.wikipedia.user_agent`.
- Anyone can undo an edit, so anyone can influence what the model learns. A person still approves each model.

## Describe your own

1. Copy the closest file in `configs/use_cases`, for example to `configs/use_cases/orders.yaml`. The tests have
   two more examples, for logins and for machines with sensors: `tests/use_cases`.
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
- **`highlight: true`** on a category shows its value in red next to an alert, unless it is the first of `values`. Good for
  warning signs.
- **`use_hour: false`** keeps the hour of the day from the learned model. Use it if there is only a day or two to learn from.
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
- **Drift checks need a crowd.** They compare all recent events with earlier ones. If a single entity makes a large share of
  them, it raises these checks all the time. `wikipedia.yaml` turns them off for this reason.
- **Not for images, sound or free text**, and not for forecasts such as "this part fails in ten days".

In the API, `fraud` stands for whatever you look for, in every use case: `kind=fraud`, `known_frauds`. When
you report, you can write `is_problem` instead of `is_fraud`.
