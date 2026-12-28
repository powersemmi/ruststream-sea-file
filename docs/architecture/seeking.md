---
title: Seeking
sidebar_position: 5
description: "A handler moves its own file subscription through the seek handle: the driver task opens a reader at the target, and what was queued from the old position is dropped."
---

import {Diagram} from '@site/src/components/Diagrams';

export const words = {
  "title": "A seek from a handler: the command, the reader it opens, and the deliveries it discards",
  "text": "The diagram as text",
  "handler": ["Handler", "seeker.seek(position)"],
  "command": ["Command to the driver task", "outside any select!"],
  "map": ["FilePosition to the client's target", "a sequence inclusive, an instant in ns"],
  "clientSeek": ["A new reader opens", "at the target"],
  "moved": ["Moved:", "a new generation"],
  "refused": ["Refused: the", "subscription stays", "where it was"],
  "dropped": ["Queued deliveries", "of the old generation", "are dropped"],
  "next": ["The next delivery", "from the new position"],
  "backlog": ["A full channel does not hold a seek back: the driver", "serves seeks while it waits for room"],
  "sends": "sends",
  "ok": "moved",
  "error": "refused"
};

# Seeking

A handler moves its own file subscription through the [seek handle](../components/positions/seek.md):
the driver task opens a reader at the target, and what was queued from the old position is dropped.

<Diagram name="seeking" words={words} />

The live subscriptions of a file share one reader inside the client, and the client can only move
that reader for all of them. So a seek moves no reader in use. It opens one for the subscription
that asked, at the target, and that reader takes the old one's place. The other subscriptions of
the file read on. From then on the sought subscription reads the file by itself.

The subscription's driver task owns the reader, and a seek reaches it as a command. Opening a
reader cannot be interrupted halfway, so the driver runs it to completion, outside any race with
the next read, and answers the handler when it is done.

A [`FilePosition`](../components/positions/index.md) becomes the client's target. The beginning and
the tip map directly. A sequence number is inclusive, so seeking to a position read off a delivery
delivers that message again. An instant in milliseconds becomes nanoseconds, and a value out of
range is refused before the client sees it.

A seek that got to its target opens a new generation, and the driver publishes it before it answers.
The subscription drops every delivery stamped with an older one, so once `seek` returns, nothing
read at the old position reaches the handler.

A refused seek, such as a sequence past the next one the file writes, leaves the subscription
where it was, live or replay, with what it had read still queued. The reader that failed to get
there is discarded. A replay that reached the end of the file can still seek, and it delivers again
from the new position.

Seeks are served while the channel is full. The handler that stopped draining the channel may be
the one waiting on a seek, so a backlog larger than the channel never blocks it. After shutdown,
every seek is refused.

The [in-process transport](in-process.md) moves a subscription the same way, with the same
refusals, inside the subscription's own poll.
