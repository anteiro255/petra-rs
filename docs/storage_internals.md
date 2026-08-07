# Messages in topics

There're directories with topic names in `$(PETRA_STORAGE_PATH)/data/`. Each one has files: `<number>.log`, `<number>.index`, `<number>.timestamps` means the offset of the first message in this segment. Segment is the set of these 3 files with the same number

All the data deletions happen via deleting segments, that is, old messages are deleted just via `rm <n>.log <n>.index <n>.timestamps`

A new segment is created instead of continueing writing to the current in 2 cases:

- The first message in the segment is expired
- The size of the segment is equal or greater than `max_size / 2` of the topic

Deletion of the oldest segment happens in 2 cases:

- The last message in the segment is expired
- The size of all the partiotion is equal or greater than `max_size` of the topic

## `<number>.log`

- this file contains messages themselves
- it consists of a sequence of messages, just consistent messages, without separators. They are separated via `<number>.index`

## `<number>.index`

This file is used for search

This file connects the message offset in the topic and the offset from the beginning of `<number>.log` at which the message starts

This consist of fixed-size entries. The i-th entry stores the byte offset of the i-th message within the corresponding .log file.

That is, if `000000000.index` consists of: `0 34 89 233`, then:

- The first message of the topic locates from the 0th byte to 33rd inclusive in `000000000.log`
- The second message of the topic locates from the 34th byte to 88rd inclusive in `000000000.log`
- ...

If `000000004.index` consists of: `0 79 306 490`, then:

- The fourth message of the topic and the first in `000000004.index` locates from the 0th byte to 78th inclusive in `000000004.log`
- The fifth message of the topic and the second in `000000004.index` locates from the 79th byte to 305sth inclusive in `000000004.log`
- ...m

## `<number>.timestamps`

This file is used for expiration system

The file consists just of 2 numbers:

- creation time of the _**first**_ message in the segment
- creation time of the _**last**_ message in the segment

The numbers are UNIX timestamps represented as `u64`

# Topics metadata

Files with topics metadate are stored in `$(PETRA_STORAGE_PATH)/topics_meta/`. The files inside have names being appropriate topics names, that is, files named just `<topic_name>` and they store binary metadata about the topics
