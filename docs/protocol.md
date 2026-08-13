# Binary Protocol

The server speaks with a client a request/response protocol over a persistent TCP connection

## Byte Order

All multi-byte integer fields use big-endian byte order.

## Letter semantics

All the requests and responses are sent via letters. A letter consists of:

| Type                     |          Size | Field     | Description                               |
| :----------------------- | ------------: | :-------- | :---------------------------------------- |
| `u32`                    |           `1` | body_size | size of all requests/responses            |
| `[Request]`/`[Response]` | `<body_size>` | body      | sequence of consistent requests/responses |

All the request letters are fulfilled atomically and sent as a bunch
That is, if we send a letter of 3 requests to a server, the server will send a letter consisting of 3 responses after executing all the 3 requests

## Request

A request consists of:

| Type   |          Size | Field        |
| :----- | ------------: | :----------- |
| `u32`  |           `4` | body_size    |
| `u8`   |           `1` | request_type |
| `[u8]` | `<body_size>` | body         |

### Request types

`request_type` is encoded as a number(`u8`)

| Request        | As a raw byte |
| :------------- | ------------: |
| `Get`          |             0 |
| `Put`          |             1 |
| `CreateTopic`  |             2 |
| `GetTopicMeta` |             3 |
| `DeleteTopic`  |             4 |
| `Ping`         |             5 |

#### `Get`

Get a message from a topic at an offset

| Type     |                Size | Field           |
| :------- | ------------------: | :-------------- |
| `u32`    |                   4 | topic_name_size |
| `String` | `<topic_name_size>` | topic_name      |
| `u32`    |                 `4` | offset          |

#### `Put`

Put a message to a topic

| Type     |                Size | Field           |
| :------- | ------------------: | :-------------- |
| `u32`    |                   4 | topic_name_size |
| `String` | `<topic_name_size>` | topic_name      |
| `u32`    |                 `4` | message_size    |
| `[u8]`   |       `<body_size>` | message         |

#### `CreateTopic`

| Type     |                Size | Field                  | Description                                                                                          |
| :------- | ------------------: | :--------------------- | :--------------------------------------------------------------------------------------------------- |
| `u32`    |                   4 | topic_name_size        |                                                                                                      |
| `String` | `<topic_name_size>` | topic_name             |                                                                                                      |
| `u32`    |                 `4` | segment_max_size       | In bytes. Max size of a segment of the topic, if this size is exceeded a new segment will be created |
| `u32`    |                 `4` | max_size               | In bytes. Max size of the topic, if this size is exceeded, the last segment will be deleted          |
| `u32`    |                 `4` | retention_message_time | In seconds                                                                                           |

#### `GetTopicMeta`

| Type     |                Size | Field           |
| :------- | ------------------: | :-------------- |
| `u32`    |                   4 | topic_name_size |
| `String` | `<topic_name_size>` | topic_name      |

#### `DeleteTopic`

| Type     |                Size | Field           |
| :------- | ------------------: | :-------------- |
| `u32`    |                   4 | topic_name_size |
| `String` | `<topic_name_size>` | topic_name      |

#### `Ping`

Ping a server. Request and response have no body

## Response

A response consists of:

| Type   |          Size | Field         |
| :----- | ------------: | :------------ |
| `u32`  |           `4` | body_size     |
| `u8`   |           `1` | response_type |
| `[u8]` | `<body_size>` | body          |

### Response types

`response_type` is encoded as a number(`u8`)

| Response to the Request of | As a raw byte | Does have a body |
| :------------------------- | ------------: | :--------------: |
| `Get`                      |             0 |       yes        |
| `Put`                      |             1 |        no        |
| `CreateTopic`              |             2 |        no        |
| `GetTopicMeta`             |             3 |       yes        |
| `DeleteTopic`              |             4 |        no        |
| `Ping`                     |             5 |        no        |

#### The Response body to the `Get` Request

| Type   |             Size | Field        |
| :----- | ---------------: | :----------- |
| `u32`  |              `4` | message_size |
| `[u8]` | `<message_size>` | message      |

#### The Response body to the `GetTopicMeta` Request

| Type     |                Size | Field                  | Description                                                                                          |
| :------- | ------------------: | :--------------------- | :--------------------------------------------------------------------------------------------------- |
| `u32`    |                   4 | topic_name_size        |                                                                                                      |
| `String` | `<topic_name_size>` | topic_name             |                                                                                                      |
| `u32`    |                 `4` | segment_max_size       | In bytes. Max size of a segment of the topic, if this size is exceeded a new segment will be created |
| `u32`    |                 `4` | max_size               | In bytes. Max size of the topic, if this size is exceeded, the last segment will be deleted          |
| `u32`    |                 `4` | retention_message_time | In seconds                                                                                           |
