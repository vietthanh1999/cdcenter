# 0003 · Target at-least-once delivery

Kafka delivery and PostgreSQL feedback can fail independently. The relay must wait for all deliveries through a transaction before advancing its checkpoint. A crash in between can repeat an event, so consumers must tolerate duplicates using the original event ID.
