# Application envelopes in the examples

Plecto carries messages made of parts. It does not define what the parts mean. This page describes the meaning
that the two examples give them. These envelopes belong to the examples, not to wire protocol 0.1, and they have
no version number. A second implementation must follow this page, not the Plecto wire contract, to interoperate
with an example.

All parts are UTF-8 text. Every envelope has a fixed number of parts. A receiver that gets another count refuses
the message instead of guessing.

## Command and reply (`examples/controller`)

Channel `control`, sent by the controller to a worker and back.

| Direction | Parts | Meaning |
|-----------|-------|---------|
| controller to worker | `[id]` | A command. `id` is a decimal integer the controller chose. |
| worker to controller | `[id]` | The reply to the command with that `id`. |

Replies may arrive in any order. The controller matches a reply to its command by `id` and by the sending peer.
Plecto does not retry, correlate or deduplicate. A command with no reply stays unanswered.

## Subscribe and publish (`examples/subscribe`)

Workers talk to the hub on the channel `control`. The hub publishes on the channel `events`.

| Direction | Channel | Parts | Meaning |
|-----------|---------|-------|---------|
| worker to hub | `control` | `["sub", topic]` | Add this connection to `topic`. |
| worker to hub | `control` | `["unsub", topic]` | Remove this connection from `topic`. |
| hub to worker | `control` | `["ok", topic]` | The request for `topic` was applied. |
| hub to worker | `control` | `["err", reason]` | The request was malformed and ignored. |
| hub to worker | `events` | `[topic, body]` | An event for a topic the worker joined. |

- Subscribing twice or unsubscribing from a topic the worker never joined is not an error.
- If the hub cannot send an acknowledgment within its wait, it closes the connection, so a worker never stays
  subscribed without knowing it.
- Membership belongs to the connection. When the connection ends, so does its membership, and a new connection
  starts with no topics.
- A worker may send the next request only after it has read the answer to the last one.
- Unsubscribing takes effect for events published after the acknowledgment. An event whose publish began earlier
  may still arrive after it.
- The hub sends each event once to each live subscriber. A subscriber that has not released its previous event
  refuses the next one, and the hub retries only that subscriber.
- Delivery is at most once. Plecto reports local acceptance only, so a subscriber that is lost mid-send may miss
  an event.
