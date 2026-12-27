# Architecture

One Kind cluster, one Kafka broker, one consumer Deployment. The producer writes `orders`. Each consumer waits on `slow-api` before it commits. Two autoscalers can target the same Deployment, one at a time: a CPU HPA, or KEDA reading consumer lag and driving an HPA.

The two signal paths are drawn apart on purpose. CPU stays low while the consumer waits, so the HPA never scales. Lag grows with the backlog, so KEDA does.

```mermaid
flowchart LR
  producer["Producer Job<br/>8 msg/s"]
  kafka["Kafka<br/>topic orders<br/>3 partitions"]
  consumer["orders-consumer<br/>group orders-consumers"]
  api["slow-api<br/>LATENCY_MS=250"]

  producer --> kafka
  kafka --> consumer
  consumer -->|"HTTP /work"| api

  subgraph cpuPath["CPU path — Act 1"]
    cpu["metrics-server<br/>pod CPU"]
    hpaCpu["HPA orders-consumer-cpu<br/>target 70% of 100m"]
    cpu --> hpaCpu
  end

  subgraph lagPath["Lag path — Act 2"]
    lag["consumer lag<br/>end offset − committed"]
    keda["KEDA ScaledObject<br/>lagThreshold 50"]
    hpaKeda["HPA keda-hpa-orders-consumer"]
    lag --> keda --> hpaKeda
  end

  consumer -.-> cpu
  kafka -.-> lag
  hpaCpu -->|"replicas 1..3"| consumer
  hpaKeda -->|"replicas 1..3"| consumer
```

KEDA does not replace the HPA. It publishes a lag metric; the HPA still changes the replica count.

Useful parallelism stops at three pods: the topic has three partitions, and KEDA will not create idle consumers unless `allowIdleConsumers` is set.
