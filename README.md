# kafka-key-decoder

Decodes the Avro-encoded Kafka record key that Striim captures from a Kafka record back into the primary-key value it represents, as a `java.lang.Long`.

## Why

When a Striim application writes to Kafka with `MessageKey: 'PrimaryKey'` against a genuine `WAEvent` (an OLTP/DataWarehouse source such as OJet/CDC or a `DatabaseReader` IL run), Striim sets the Kafka record's own key to an Avro-serialized encoding of the row's primary key - not a plain string or number.

A downstream app that reads that topic back via `KafkaReader` + `AvroParser` only sees an `AvroEvent`, not a `WAEvent`, so it can't key its own writes with `MessageKey: 'PrimaryKey'` and has no direct way to read the primary key back out of the row's own data either. The Kafka record's key is still available to such an app as metadata (e.g. `x.metadata.get("KafkaRecordKey")`), but only as an escaped string of raw bytes - this library decodes that string back into the original key value, so the downstream app can key its own writes consistently with the upstream producer.

## API

```java
package com.striim.avro;

public class KafkaKeyDecoder {
    // decode with an explicit decimal scale, matching the Avro schema's logical `decimal` scale
    // (e.g. 0 for an integer-valued key such as CUSTOMER_ID)
    public static Long decodeKafkaRecordKey(String escapedKeyString, int scale);

    // convenience overload: assumes scale = 0
    public static Long decodeKafkaRecordKey(String escapedKeyString);
}
```

Both throw `IllegalArgumentException` if `escapedKeyString` is `null`, shorter than 11 characters, or the length it encodes doesn't fit the remaining bytes (a corrupted or unexpected key).

## How it works

1. `escapedKeyString` carries one raw byte (`0x00`-`0xFF`) per character. It is converted back to a byte array via `ISO-8859-1`, which maps each character to exactly one byte - reversing however the raw Kafka record key bytes were turned into a string upstream (for example, by a CQ's `TO_STRING(...)` over the raw key metadata).
2. Starting at byte index 9, the bytes hold an Avro zig-zag-encoded varint giving the byte length of the decimal's unscaled value.
3. Those `byteLength` bytes are read as a big-endian two's-complement `BigInteger` - the unscaled value - which is combined with `scale` into a `BigDecimal` and returned as a `Long`.

## Usage with Striim

Build the jar (see Build, below) and make it available on the classpath Striim loads custom UDF jars from, then call the function from a CQ by its fully-qualified name. For example, a Copy app that reads a Kafka topic via `KafkaReader` + `AvroParser` and needs to recover `CUSTOMER_ID` to key its own write:

```sql
CREATE CQ KeyExtracterCQ
INSERT INTO MessageWithKeyStr
SELECT
com.striim.avro.KafkaKeyDecoder.decodeKafkaRecordKey(TO_STRING(x.metadata.get("KafkaRecordKey"))) as Customer_id, *
FROM Customers_CDCILCopy_Source_Stream x;
```

This only decodes to a meaningful value when the upstream app that originally wrote the source topic did so with `MessageKey: 'PrimaryKey'` against a genuine `WAEvent` - that is what causes Striim to encode the row's primary key as the Kafka record's own key in the first place.

The decoded column can then be used to key the app's own target write, for example:

```
MessageKey: 'Custom',
CustomMessageKey: 'CustomMessageKey=Customer_id',
```

keeping the downstream topic keyed consistently with the upstream one, which matters for Kafka log compaction (only the latest record per key survives) and for per-row event ordering (Kafka only guarantees order within a partition, and partitioning is derived from the key).

If the primary key's Avro logical type uses a non-zero `decimal` scale, call the two-argument overload with that scale instead of relying on the default of `0`.

## Build

Requires Java 17 and Maven.

```bash
mvn clean package
```

This produces `target/kafka-key-decoder-1.0.0.jar`. Copy that jar to wherever the Striim deployment loads custom UDF jars from, so `com.striim.avro.KafkaKeyDecoder` is resolvable from a CQ.

## Project layout

- `src/main/java/com/striim/avro/KafkaKeyDecoder.java` - the UDF.
- `pom.xml` - Maven build (Java 17 source/target, packages a jar).
