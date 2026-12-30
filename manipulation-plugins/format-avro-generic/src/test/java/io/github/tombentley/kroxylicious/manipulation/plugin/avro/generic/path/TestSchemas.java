/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.tombentley.kroxylicious.manipulation.plugin.avro.generic.path;

import org.apache.avro.Schema;

/**
 * Schemas shared by the binding tests: a payment-shaped record exercising every Avro type the walk carries,
 * an ordering fixture, a self-recursive record, a map-of-records holder, and the edge schemas the
 * enumeration mode needs (empty record, nullable roots, bare scalar).
 */
final class TestSchemas {

    static final Schema PAYMENT = parse("""
            {
              "type": "record", "name": "Payment",
              "fields": [
                {"name": "card", "type": {
                  "type": "record", "name": "Card",
                  "fields": [
                    {"name": "number", "type": "string"},
                    {"name": "cvv", "type": "string"}
                  ]}},
                {"name": "tokens", "type": {"type": "array", "items": "string"}},
                {"name": "attrs", "type": {"type": "map", "values": "string"}},
                {"name": "cardType", "type": {"type": "enum", "name": "CardType", "symbols": ["VISA", "MC"]}},
                {"name": "pan", "type": {"type": "fixed", "name": "Pan", "size": 8}},
                {"name": "amount", "type": {"type": "bytes", "logicalType": "decimal", "precision": 8, "scale": 2}},
                {"name": "optional", "type": ["null", "string"], "default": null},
                {"name": "cards", "type": {"type": "array", "items": ["null", "Card"]}}
              ]
            }
            """);
    static final Schema CARD = PAYMENT.getField("card").schema();
    static final Schema CARD_TYPE = PAYMENT.getField("cardType").schema();
    static final Schema PAN = PAYMENT.getField("pan").schema();
    static final Schema OPTIONAL = PAYMENT.getField("optional").schema();
    static final Schema CARDS_ELEMENT = PAYMENT.getField("cards").schema().getElementType();

    static final Schema ORDER = parse("""
            {
              "type": "record", "name": "Order",
              "fields": [
                {"name": "b", "type": "int"},
                {"name": "a", "type": {
                  "type": "record", "name": "Inner",
                  "fields": [
                    {"name": "z", "type": "int"},
                    {"name": "y", "type": "int"}
                  ]}},
                {"name": "c", "type": {"type": "array", "items": "int"}}
              ]
            }
            """);

    static final Schema RECURSIVE_NODE = parse("""
            {
              "type": "record", "name": "Node",
              "fields": [
                {"name": "value", "type": "string"},
                {"name": "next", "type": ["null", "Node"]}
              ]
            }
            """);

    static final Schema HOLDER_WITH_CARD_MAP = parse("""
            {
              "type": "record", "name": "Holder",
              "fields": [
                {"name": "m", "type": {
                  "type": "map",
                  "values": {
                    "type": "record", "name": "MCard",
                    "fields": [{"name": "cvv", "type": "string"}]
                  }}}
              ]
            }
            """);

    static final Schema MCARD = HOLDER_WITH_CARD_MAP.getField("m").schema().getValueType();

    static final Schema EMPTY_RECORD = parse("{\"type\": \"record\", \"name\": \"Empty\", \"fields\": []}");
    static final Schema NULLABLE_STRING = parse("[\"null\", \"string\"]");
    static final Schema NULLABLE_RECORD_X = parse("""
            ["null", {"type": "record", "name": "X", "fields": [{"name": "x", "type": "int"}]}]
            """);
    static final Schema STRING = parse("\"string\"");

    private TestSchemas() {
    }

    private static Schema parse(String json) {
        return new Schema.Parser().parse(json);
    }
}
