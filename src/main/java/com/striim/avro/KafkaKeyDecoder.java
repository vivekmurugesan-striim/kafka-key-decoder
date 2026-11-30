package com.striim.avro;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;

public class KafkaKeyDecoder {


    /**
     * Decodes an escaped JSON KafkaRecordKey string produced by AWS DMS Avro serialization.
     *
     * @param escapedKeyString The string from JSON (e.g., "\u0000\u0000\u0000\u0007\u0000\u0000\u0000\u0003\u0000\u0002\u0011")
     * @param scale            The decimal scale from the Avro schema (0 for CUSTOMER_ID)
     * @return The decoded CUSTOMER_ID as a BigDecimal
     */
    public static Long decodeKafkaRecordKey(String escapedKeyString,
                                            int scale) {
        if (escapedKeyString == null || escapedKeyString.length() < 11) {
            throw new IllegalArgumentException("Invalid KafkaRecordKey: payload too short");
        }

        // Convert using ISO-8859-1 so each \\u00XX character maps 1:1 to a
        // single raw byte (0x00 - 0xFF)
        byte[] rawBytes = escapedKeyString.getBytes(StandardCharsets.ISO_8859_1);

        // Byte index 9 holds the Avro zig-zag varint for the byte-array length
        int index = 9;
        int zigZagLength = 0;
        int shift = 0;
        int b;
        do {
            b = rawBytes[index++] & 0xFF;
            zigZagLength |= (b & 0x7F) << shift;
            shift += 7;
        } while ((b & 0x80) != 0);

        // Decode zig-zag integer: (n >>> 1) ^ -(n & 1)
        int byteLength = (zigZagLength >>> 1) ^ -(zigZagLength & 1);

        if (index + byteLength > rawBytes.length) {
            throw new IllegalArgumentException("Corrupted Avro key length: expected " + byteLength + " bytes");
        }

        // Extract the big-endian two's-complement bytes for the Avro decimal
        byte[] decimalBytes = Arrays.copyOfRange(rawBytes, index, index + byteLength);
        BigInteger unscaledValue = new BigInteger(decimalBytes);

        return (new BigDecimal(unscaledValue, scale)).longValue();
    }

    public static Long decodeKafkaRecordKey(String escapedKeyString){
        return  decodeKafkaRecordKey(escapedKeyString, 0);
    }

}
