# feast-kafka-connect-sink

This Kafka Connect sink sends feature events to [Feast](https://feast.dev).
It batches Kafka records by push source and keeps the original event timestamps.
You can write to the online store, the offline store, or both.

The sink accepts JSON, Kafka Connect `Struct` values, and Confluent-framed Avro,
JSON Schema, and Protobuf. See the [wiki](https://github.com/arthenica/feast-kafka-connect-sink/wiki) for all settings and operations.

## 1. Install the plugin

For an existing cluster, use JDK 21 and Kafka Connect 4.x.
Each worker needs access to the Feast Feature Server.

Register a Feast push source and its feature view. Build the plugin ZIP from the connector repository.

```bash
./gradlew connectPluginZip
```

[Install the ZIP](https://github.com/arthenica/feast-kafka-connect-sink/wiki/Installation).

1. On each worker, extract `build/distributions/feast-kafka-connect-sink-<version>.zip` into a directory on `plugin.path`.
2. Restart the workers.

## 2. Register a JSON sink

This example reads from `taxi-trips` and writes to the online store.
Adjust the Connect REST address, topic, push source, and entity field.
Set `feast.url` to the Feast base URL that the worker can reach. The sink adds `/push`.

```bash
curl -fsS -X POST http://localhost:8083/connectors \
  -H 'Content-Type: application/json' --data-binary @- <<'JSON'
{
  "name": "feast-taxi-sink",
  "config": {
    "connector.class": "com.arthenica.kafka.feastconnect.sink.connector.FeastSinkConnector",
    "topics": "taxi-trips",
    "key.converter": "org.apache.kafka.connect.storage.StringConverter",
    "value.converter": "org.apache.kafka.connect.json.JsonConverter",
    "value.converter.schemas.enable": "false",
    "feast.url": "http://feast:6566",
    "feast.push.source.name": "taxi_trips_push_source",
    "entity.key.fields": "trip_id"
  }
}
JSON
```

Make sure the connector and its task both report `RUNNING`.

```bash
curl -fsS http://localhost:8083/connectors/feast-taxi-sink/status
```

## 3. Send a test event

Send one JSON object per Kafka record. Include the entity key and an ISO 8601 timestamp
with a UTC offset. The feature names and types must match your Feast view.

```json
{
  "trip_id": "trip_001",
  "event_timestamp": "2026-01-01T00:13:42Z",
  "pickup_location_id": 161,
  "dropoff_location_id": 162,
  "passenger_count": 1,
  "trip_distance": 2.25,
  "fare_amount": 12.5,
  "tip_amount": 1.5
}
```

After the batch reaches Feast, look up `trip_001`. Confirm that `fare_amount` is `12.5`.

The sink delivers valid events at least once. Retries can duplicate offline rows.
To keep rejected records, configure a [dead-letter queue](https://github.com/arthenica/feast-kafka-connect-sink/wiki/Dead-letter-queue).

## 4. Tests

```bash
./gradlew test
./gradlew integrationTest
```

See the [testing guide](https://github.com/arthenica/feast-kafka-connect-sink/wiki/Testing) for Docker requirements and end-to-end tests in the [examples repository](https://github.com/arthenica/feast-kafka-connect-sink-examples).

## 5. Demo

See the [Docker demo](https://github.com/arthenica/feast-kafka-connect-sink/wiki/Local-demo). It starts Kafka, Connect, and Feast locally and replays sample taxi trips.

## 6. Documentation

Refer to our wiki for more detailed documentation.

- [Configuration and topic routing](https://github.com/arthenica/feast-kafka-connect-sink/wiki/Configuration)
- [Event format and Feast payloads](https://github.com/arthenica/feast-kafka-connect-sink/wiki/Event-format)
- [Schema Registry and converters](https://github.com/arthenica/feast-kafka-connect-sink/wiki/Schema-Registry)
- [Delivery and retries](https://github.com/arthenica/feast-kafka-connect-sink/wiki/Delivery-and-retries)
- [Monitoring](https://github.com/arthenica/feast-kafka-connect-sink/wiki/Monitoring) and [troubleshooting](https://github.com/arthenica/feast-kafka-connect-sink/wiki/Troubleshooting)

## 7. License

[Apache License 2.0](https://github.com/arthenica/feast-kafka-connect-sink/blob/main/LICENSE)
