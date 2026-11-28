# Deployagram Go BookOverflow Demo (gotest, gock, sarama)

A Go HTTP service that asks ClassicBooks for a random book, publishes the suggestion to Kafka as an Avro message, and
answers with the book. It uses **sarama** (IBM/sarama) for Kafka, and the **gock** HTTP test double for the ClassicBooks
stub. The tests use the standard `testing` package and testify. Each test runs against a real Kafka broker and Confluent
Schema Registry in Docker.

## What it does

`GET /BookOverflow/suggestion?email=...` returns `200 OK` with a book, after publishing the suggestion. Without an
`email` it returns `400 Bad Request`. A request with any method other than GET gets `405`. If ClassicBooks fails it
returns `500`.

The book comes from `GET {CLASSIC_BOOKS_URL}/ClassicBooks/random`. The message goes to
`ORG_ctm_01m1j08sx96792d2tysabvyadp__COLON__SuppliedSuggestionsTopic`, where `__COLON__` stands in for `:`.

## Build

```bash
GOWORK=off go build ./...
```

## Run the tests

The tests need Docker, the images `confluentinc/cp-kafka:7.6.1` and `confluentinc/cp-schema-registry:7.6.1`, and the
Deployagram Collector image. The licence files `.env` and `.deployagram` are kept out of git. Copy them from the Node
BookOverflow demo, which is the same application and user. Licences expire, so check the date first.

```bash
set -a; source .env; set +a
go test ./test -v
```

## Git history

1. `Add failing tests for BookOverflow (sarama, gock)`: the tests, before any application code.
2. `Add the BookOverflow application (sarama, gock); the tests pass`: the application, with no Deployagram code.
3. `Instrument the BookOverflow tests with Deployagram`: the gock stub is recorded by the `gock` adapter, the sarama
   producer is wrapped by `kafka-sarama`, and each test's end is marked.

## Known limits

* The `deployagram-go` packages are pinned to their published versions, so this repository can be checked out alone.

## License Files

You will need to obtain a license to be able to use Deployagram. This can be done through the deployagram.com site.
