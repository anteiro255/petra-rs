# Binary Protocol

The server speaks with a client a request/response protocol over a persistent TCP connection

## Byte Order

All multi-byte integer fields use big-endian byte order.

## Letter semantics

All the requests and responses are sent via letters. A letter consists of:

| Type                     |          Size |   Field   | Description                               |
| :----------------------- | ------------: | :-------: | ----------------------------------------- |
| `u32`                    |           `1` | body_size | size of all requests/responses            |
| `[Request]`/`[Response]` | `<body_size>` |   body    | sequence of consistent requests/responses |

All the request letters are fulfilled atomically and sent as a bunch
That is, if we send a letter of 3 requests to a server, the server will send a letter consisting of 3 responses after executing all the 3 requests

## Request

A request consists of:

| Type          |          Size |    Field     |
| :------------ | ------------: | :----------: |
| `u32`         |           `4` |  body_size   |
| `RequestType` |           `1` | request_type |
| `RequestBody` | `<body_size>` |     body     |

### Request types

`RequestType` values are encoded as one byte:

| Request | Value |
| :------ | ----: |
| `Get`   |     0 |
| `Put`   |     1 |

#### `Get`

Get a message from a topic at an offset

| Type     |                Size |      Field      |
| :------- | ------------------: | :-------------: |
| `u32`    |                   4 | topic_name_size |
| `String` | `<topic_name_size>` |   topic_name    |
| `u32`    |                 `4` |     offset      |

#### `Put`

Put a message to a topic

| Type     |                Size |      Field      |
| :------- | ------------------: | :-------------: |
| `u32`    |                   4 | topic_name_size |
| `String` | `<topic_name_size>` |   topic_name    |
| `u32`    |                 `4` |  message_size   |
| `[u8]`   |       `<body_size>` |     message     |

#### `Ping`

Ping a server. Request and response have no body

## Response

A response consists of:

| Type           |          Size |     Field     |
| :------------- | ------------: | :-----------: |
| `u32`          |           `4` |   body_size   |
| `ResponseType` |           `1` | response_type |
| `ResponseBody` | `<body_size>` |     body      |

### Response types

`ResponseType` values are encoded as one byte:

| Response | Value |
| :------- | ----: |
| `Get`    |     0 |
| `Put`    |     1 |

#### response to the `Get` request:

| Type   |             Size |    Field     |
| :----- | ---------------: | :----------: |
| `u32`  |              `4` | message_size |
| `[u8]` | `<message_size>` |   message    |

#### response to the `Put` request:

| Type   | Size | Field | Description                  |
| :----- | ---: | :---: | :--------------------------- |
| `bool` |  `1` |  ok   | was the operation successful |
