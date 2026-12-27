import { Kafka, logLevel } from 'kafkajs';

export function createKafka({ brokers, clientId }) {
  // WARN and ERROR go to stderr, so stdout carries only our own lines and `lag.mjs --json`.
  return new Kafka({ brokers, clientId, logLevel: logLevel.WARN });
}
