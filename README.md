# Cassandra to Elasticsearch CDC Pipeline

This project copies data changes from **Cassandra** to **Elasticsearch** automatically, using Change Data Capture (CDC). When a row is added, updated or deleted in Cassandra, the change travels through the pipeline and becomes searchable in Elasticsearch.

The application never writes to both databases itself. It writes to Cassandra, and the pipeline does the rest.

## Architecture

```mermaid
flowchart LR
    M[master-service<br/>Spring Boot] -->|write| C[(Cassandra)]
    C -->|commit log| D[Debezium]
    D -->|change events| K[[Kafka]]
    K --> L[Logstash]
    L -->|index| E[(Elasticsearch)]
    E -->|search| S[slave-service<br/>Spring Boot]
    E --> B[Kibana]
```

| Component | Job | Version | Port |
|---|---|---|---|
| master-service | Writes data to Cassandra | Spring Boot | 8080 |
| Cassandra (`cassandra-db`) | Source database | 5.0 | 9042 |
| Debezium Cassandra connector | Reads Cassandra's CDC log and publishes changes | Cassandra 5 build | none |
| Kafka (`kafka-db`) | Holds the change events | 4.1.2 | 9092 |
| Logstash | Reshapes events and writes them to Elasticsearch | 9.5.6 | none |
| Elasticsearch (`elasticsearch9`) | Search database | 9.5.6 | 9200 |
| Kibana (`kibana9`) | Web UI to view the data | 9.5.6 | 5601 |
| slave-service | Searches Elasticsearch | Spring Boot | 8081 |

## Project structure

```text
.
├── master-service/       writes to Cassandra
├── slave-service/        reads from Elasticsearch
├── debezium/             connector configuration (.properties)
├── logstash/             pipeline configuration (logstash.conf)
├── docker-compose.yaml   infrastructure containers
└── pom.xml               parent Maven build
```

## How to run

### Prerequisites

- Docker Desktop (running)
- JDK 17 or later
- Maven
- About 8 GB of free RAM

### 1. Start the containers

```bash
docker compose up -d
docker compose ps
```

The first run downloads several large images. Wait until all containers show as running.

### 2. Enable CDC in Cassandra

CDC must be on at **both** levels.

Node level, in `cassandra.yaml`:

```yaml
cdc_enabled: true
```

Restart Cassandra after changing it. Then open the shell:

```bash
docker exec -it cassandra-db cqlsh
```

Table level:

```sql
CREATE KEYSPACE IF NOT EXISTS cql_pratice
  WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};

CREATE TABLE IF NOT EXISTS cql_pratice.events (
  id text PRIMARY KEY,
  name text,
  location text
) WITH cdc = true;
```

For an existing table:

```sql
ALTER TABLE cql_pratice.events WITH cdc = true;
```

### 3. Start Debezium

The Debezium Cassandra connector is **not** a Kafka Connect plugin, so you do not register it with a JSON file. It is a Java program that runs next to Cassandra, because it reads the commit log files on that machine.

Example `debezium/connector.properties`:

```properties
connector.name=cassandra-connector
topic.prefix=cdc

cassandra.hosts=cassandra-db
cassandra.port=9042
cassandra.config=/etc/cassandra/cassandra.yaml
cassandra.driver.config.file=/debezium/driver.conf

commit.log.relocation.dir=/var/lib/cassandra/cdc_relocation
commit.log.real.time.processing.enabled=true
offset.backing.store.dir=/var/lib/cassandra/debezium_offsets
snapshot.mode=initial
http.port=8000

# Use the Kafka address that other containers can reach (see docker-compose.yaml)
kafka.producer.bootstrap.servers=kafka-db:29092
key.converter=org.apache.kafka.connect.json.JsonConverter
value.converter=org.apache.kafka.connect.json.JsonConverter
key.converter.schemas.enable=false
value.converter.schemas.enable=false
```

`debezium/driver.conf`:

```hocon
datastax-java-driver {
  basic.contact-points = ["cassandra-db:9042"]
  basic.load-balancing-policy.local-datacenter = "datacenter1"
}
```

Run the connector JAR inside the Cassandra container:

```bash
java -jar debezium-connector-cassandra-5-<version>-jar-with-dependencies.jar connector.properties
```

Java 17 also needs some `--add-opens` options. Copy them from the [Debezium Cassandra documentation](https://debezium.io/documentation/reference/stable/connectors/cassandra.html).

Events go to a topic named `<topic.prefix>.<keyspace>.<table>`, here `cdc.cql_pratice.events`.

### 4. Configure Logstash

`logstash/logstash.conf`:

```ruby
input {
  kafka {
    bootstrap_servers => "kafka-db:29092"
    topics => ["cdc.cql_pratice.events"]
    codec => "json"
    auto_offset_reset => "earliest"
  }
}

filter {
  # Debezium wraps each column as {value, deletion_ts, set}
  ruby {
    code => '
      (event.get("after") || {}).each do |column, cell|
        next unless cell.is_a?(Hash)
        event.set(column, cell["value"]) if cell["set"] || column == "id"
      end
      event.set("[@metadata][action]", event.get("op") == "d" ? "delete" : "update")
    '
  }
  mutate { remove_field => ["after", "source", "op", "ts_ms", "@version", "event"] }
}

output {
  elasticsearch {
    hosts => ["http://elasticsearch9:9200"]
    index => "events"
    document_id => "%{id}"
    action => "%{[@metadata][action]}"
    doc_as_upsert => true
  }
}
```

Restart it after any change: `docker compose restart logstash`.

### 5. Run the Spring Boot apps

`master-service/src/main/resources/application.properties`:

```properties
server.port=8080
spring.cassandra.contact-points=localhost:9042
spring.cassandra.local-datacenter=datacenter1
spring.cassandra.keyspace-name=cql_pratice
spring.cassandra.schema-action=create_if_not_exists
```

`slave-service/src/main/resources/application.properties`:

```properties
server.port=8081
spring.elasticsearch.uris=http://localhost:9200
```

In two terminals:

```bash
mvn -f master-service/pom.xml spring-boot:run
mvn -f slave-service/pom.xml spring-boot:run
```

## Test the pipeline

1. Insert a row in `cqlsh`:

```sql
INSERT INTO cql_pratice.events (id, name, location) VALUES ('1', 'Music Night', 'Bengaluru');
```

2. Check that the event reached Kafka:

```bash
docker exec -it kafka-db /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic cdc.cql_pratice.events --from-beginning
```

3. Check that it reached Elasticsearch:

```bash
curl "http://localhost:9200/events/_search?pretty"
```

You can also open Kibana at http://localhost:5601 and use **Dev Tools**.

## Troubleshooting

| Problem | What to check |
|---|---|
| Image download fails with `tls: bad record MAC` | Network issue. Retry, or switch networks |
| No Kafka topic | Is the table set to `cdc = true`? Is Debezium running? Check its log |
| Events are delayed | Run `docker exec cassandra-db nodetool flush` |
| Topic has data but Elasticsearch is empty | `docker compose logs logstash` |
| A container cannot reach Kafka | Use the container listener address, not `localhost` |
| Cassandra rejects writes | The CDC directory may be full. Make sure Debezium is consuming it |
