A run database instance is a _**broker**_. _**Producer**_ is a client that sends to the broker `Put` requests. _**Consumer**_ is a client that sends `Get` requests to the server

_**message**_: an instance of tranmitted data
_**topic**_: a queue of messages on a database

Each topic can has:

- _**expiration_time**_: time in which a message in this topic will be deleted
- _**max_size**_: maximum size of all messages in the topic. If this size is exceeded, the last messages will be deleted
