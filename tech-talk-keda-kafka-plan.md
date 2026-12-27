# Tech Talk Plan: Event-Driven Autoscaling with KEDA, Kafka, and Kubernetes

**Duration:** 60 minutes\
**Audience:** Software engineers familiar with APIs, containers, and
basic Kubernetes\
**Format:** Short conceptual introduction, live/demo walkthrough, and
discussion\
**Goal:** Explain why event-driven autoscaling is useful, show how KEDA
turns Kafka consumer lag into a scaling signal, and demonstrate how that
signal results in more Kubernetes consumer pods.

------------------------------------------------------------------------

## 1. Talk objectives

By the end, the audience should be able to explain:

1.  What Kubernetes HPA does and where CPU/memory-based scaling can fall
    short for event consumers.
2.  What KEDA adds to Kubernetes and how it works with HPA.
3.  What Kafka consumer lag means and how KEDA uses it.
4.  Why Kafka partitions limit useful consumer parallelism.
5.  Why increasing pod replicas does not automatically guarantee higher
    throughput.
6.  What must be considered before applying this pattern in an
    on-premises cluster.

**Main message**

> Event-driven autoscaling is not simply about increasing the number of
> application replicas. We must also consider the event backlog, Kafka
> partitions, consumer processing capacity, and offset management.
> Otherwise, scaling infrastructure might not translate into increased
> throughput.

Keep this message visible throughout the talk. The POC should prove the
core scaling path, not attempt to demonstrate every production concern.

------------------------------------------------------------------------

## 2. One-hour agenda

  -----------------------------------------------------------------------
  Time                    Section                 Purpose
  ----------------------- ----------------------- -----------------------
  0--5 min                Context and problem     Introduce a workload
                                                  that receives events in
                                                  bursts

  5--13 min               Kubernetes autoscaling  Explain HPA, metrics,
                                                  and limitations for
                                                  event-driven workloads

  13--21 min              KEDA                    Explain architecture,
                                                  ScaledObject, triggers,
                                                  and HPA integration

  21--38 min              POC demonstration       Generate Kafka backlog
                                                  and observe
                                                  KEDA/HPA/pod scaling

  38--47 min              Kafka scaling           Explain partitions,
                          constraints             consumer groups,
                                                  concurrency, and lag

  47--54 min              Configuration and       Explain authentication,
                          operational             offset commits,
                          considerations          batching, and flow
                                                  control

  54--60 min              Use cases, limitations, Connect the pattern to
                          and questions           on-premises systems
  -----------------------------------------------------------------------

If the live demo takes longer than expected, prioritize the working
scaling flow over the optional scenarios.

------------------------------------------------------------------------

## 3. Presentation content

### Section 1 --- Context and problem (0--5 min)

Start with a simple example:

A company runs a document-processing service. Applications publish jobs
to Kafka. A consumer service processes those jobs.

During normal periods, only a small number of jobs arrive. At certain
times, a large backlog accumulates.

Ask:

-   Should the company run the maximum number of consumers all day?
-   Is CPU utilization always a reliable indication of pending work?
-   What happens if consumers cannot process events as quickly as
    producers publish them?

Introduce the problem: a workload can be overloaded while CPU
utilization remains relatively low, for example when processing is
I/O-bound or waiting on external services.

### Section 2 --- Kubernetes autoscaling and HPA (5--13 min)

Explain only what is needed for the demo:

-   A Deployment manages application pods.
-   HPA adjusts the desired replica count.
-   HPA commonly uses CPU or memory utilization, but can also use custom
    or external metrics.
-   HPA periodically evaluates metrics and changes the desired replicas.

Explain the limitation carefully: HPA itself is not limited to CPU and
memory. The limitation is that CPU/memory metrics may not represent the
amount of queued event work. HPA can use custom/external metrics, but
integrating event-source metrics requires additional components and
configuration.

Suggested visual:

``` text
CPU / memory metrics
        |
        v
       HPA
        |
        v
Deployment replica count
```

Key transition:

"For a Kafka consumer, the backlog may be a more meaningful signal than
CPU. How can Kubernetes use that signal?"

### Section 3 --- KEDA concepts (13--21 min)

Explain:

-   KEDA stands for Kubernetes-based Event Driven Autoscaling.
-   KEDA connects event sources to Kubernetes scaling.
-   A **ScaledObject** describes which workload to scale and which
    trigger to monitor.
-   A **trigger** identifies the event source and its scaling metric.
-   KEDA activates workloads and provides event metrics to Kubernetes
    HPA.
-   HPA performs the replica scaling; KEDA does not replace the
    Kubernetes Deployment or HPA.

Suggested visual:

``` text
Kafka consumer group
        |
        | consumer lag
        v
      KEDA
        |
        | external metric
        v
       HPA
        |
        | desired replicas
        v
Kubernetes Deployment
        |
        v
Consumer pods
```

Explain two important ideas:

-   **Activation:** KEDA can activate a workload from zero when the
    event source has work, if the scaler and configuration support it.
-   **Scaling:** once active, HPA adjusts replicas according to the
    metric and target.

Do not spend time explaining every KEDA component or every supported
scaler.

### Section 4 --- POC demonstration (21--38 min)

The POC should demonstrate one thing clearly:

**Kafka backlog grows → KEDA observes lag → HPA changes desired replicas
→ Kubernetes starts more consumer pods → backlog is processed.**

Keep the implementation deliberately small:

-   One local Kind cluster.
-   One Kafka broker in KRaft mode.
-   One Kafka topic: `orders`.
-   Three partitions.
-   One consumer group: `orders-consumers`.
-   One small producer.
-   One small consumer application.
-   One KEDA installation.
-   One ScaledObject targeting the consumer Deployment.
-   One load-generation script or producer mode.

Use a lightweight Node.js/TypeScript consumer if that is the most
convenient language for the presenter. Avoid adding a database, UI,
service mesh, Prometheus/Grafana, or unrelated microservices.

#### Demo sequence

1.  Show the cluster and the consumer Deployment.
2.  Show that the consumer starts with one replica.
3.  Show the Kafka topic and its three partitions.
4.  Start producing messages at a rate higher than the consumer can
    process.
5.  Show consumer-group lag increasing.
6.  Show KEDA's ScaledObject and the generated HPA.
7.  Show the HPA metric and desired replica count changing.
8.  Show additional consumer pods starting.
9.  Show the three partitions assigned across up to three consumers.
10. Stop or reduce message production.
11. Wait for the backlog to decrease and show replicas scaling down.

Use a processing delay in the consumer (for example, a short artificial
delay per message) so that the backlog is visible and repeatable.

#### What to show in the terminal

Prepare these commands in advance:

``` bash
kubectl get pods -w
kubectl get deployment
kubectl get scaledobject
kubectl get hpa -w
kubectl describe scaledobject orders-consumer
kubectl get events --sort-by=.lastTimestamp
```

Use the Kafka distribution's consumer-group command to inspect lag. The
exact command depends on the Kafka image/distribution selected.

Capture screenshots or a short recording as a fallback in case the live
demo fails.

### Section 5 --- Kafka scaling constraints (38--47 min)

This section explains why replica count and throughput are not the same
thing.

#### Partitions and consumer groups

-   A Kafka topic is divided into partitions.
-   Within one consumer group, a partition is assigned to at most one
    consumer at a time.
-   Multiple consumers in the same group can process different
    partitions concurrently.
-   With three partitions, no more than three consumers in that group
    can actively own a partition at the same time.
-   If KEDA creates six pods for a three-partition topic, some pods will
    be idle for that topic.
-   Different consumer groups can independently consume the same topic.

Use a simple example:

  -----------------------------------------------------------------------
         Topic partitions       Consumer replicas          Maximum active
                                                       consumers for that
                                                              topic/group
  ----------------------- ----------------------- -----------------------
                        1                       3                       1

                        3                       1                       1

                        3                       3                       3

                        3                       5                       3
  -----------------------------------------------------------------------

Explain that partition count should be designed with expected
parallelism, ordering requirements, throughput, and operational overhead
in mind. Increasing partitions later can have implications for key-based
ordering and partition distribution.

#### Can one consumer read multiple topics?

Yes. A Kafka consumer can subscribe to multiple topics. Partition
assignments are then made across the partitions of all subscribed topics
within that consumer group.

However, for the POC, keep one topic. Multiple topics introduce
additional design questions: whether workloads should scale together,
whether they need separate consumer groups, and whether one lag metric
adequately represents all work.

### Section 6 --- Configuration and operational considerations (47--54 min)

Cover only the concepts that affect the interpretation of the demo.

#### ScaledObject fields

Explain the purpose of:

-   `scaleTargetRef`: the Deployment or workload to scale.
-   `minReplicaCount`: minimum number of replicas.
-   `maxReplicaCount`: maximum number of replicas.
-   `pollingInterval`: how often KEDA checks the trigger when managing
    activation.
-   `cooldownPeriod`: how long KEDA waits before scaling a workload back
    to zero.
-   `triggers`: the event source and scaler metadata.

For the Kafka trigger, explain:

-   `bootstrapServers`: Kafka broker address reachable from the KEDA
    operator.
-   `topic`: topic whose lag is monitored.
-   `consumerGroup`: consumer group whose committed progress is
    monitored.
-   `lagThreshold`: target lag used by the scaler when determining
    capacity.
-   `activationLagThreshold`: threshold for activating a workload from
    zero, where applicable.
-   Authentication configuration: how KEDA obtains credentials to access
    Kafka.

Do not put real credentials directly in a manifest. Use a Kubernetes
Secret and the KEDA authentication mechanism supported by the selected
scaler/version. Explain TLS and SASL only if they are relevant to the
environment.

#### How the replica calculation works

Explain the high-level HPA behavior:

``` text
desired replicas =
  ceil(current replicas * current metric / target metric)
```

This is the general HPA proportional scaling formula. KEDA supplies an
external metric based on the event source; the actual result is also
affected by minimum/maximum replicas, activation behavior, polling,
metric type, and HPA behavior settings.

Use a simple conceptual example:

-   Current replicas: 1
-   Observed lag: 300
-   Target lag per replica: 100
-   Desired replicas: approximately 3

Be explicit that this is an illustrative example. Verify the actual
metric value and HPA target shown by the selected KEDA version during
the POC; do not claim that every KEDA scaler/version exposes metrics in
exactly the same way.

#### Prefetch: clarify the terminology

Do **not** describe RabbitMQ prefetch as a Kafka configuration.

-   RabbitMQ prefetch limits the number of unacknowledged deliveries a
    consumer can have.
-   Kafka does not have the same prefetch setting.
-   Relevant Kafka controls include `max.poll.records`, fetch limits,
    application buffering, processing concurrency, and offset commit
    strategy.
-   `max.poll.records` limits records returned by a poll call; it does
    not directly cap all records fetched and buffered internally by the
    Kafka client.

Explain the architectural concern: fetching or buffering too much work
can increase memory use and create a gap between broker lag and the work
already held by the application. Offset commits affect the lag KEDA
observes. Committing before successful processing can make lag look low
while work remains unfinished and can risk message loss after a failure.

Keep this as a short operational note, not a separate deep dive.

### Section 7 --- Use cases, limitations, and questions (54--60 min)

Potential use cases:

-   Kafka event consumers.
-   RabbitMQ workers.
-   Background job processing.
-   Document or image processing.
-   IoT event processing.
-   Scheduled or bursty data pipelines.

On-premises considerations:

-   KEDA can run without a cloud provider.
-   It can scale pods, not physical servers.
-   The cluster needs enough CPU and memory to schedule additional pods.
-   If the cluster has no capacity, pods can remain Pending.
-   Adding worker-node capacity requires a separate infrastructure or
    node-provisioning solution.
-   Scale-to-zero may not be appropriate for latency-sensitive workloads
    that require an always-ready consumer.

Close with the main message: scaling must consider event backlog,
available partitions, consumer capacity, and infrastructure
capacity---not just the number of pods.

------------------------------------------------------------------------

## 4. POC scope and architecture

### Keep the first version intentionally small

``` text
                    Local machine
                         |
                    Kind cluster
                         |
       +-----------------+------------------+
       |                 |                  |
     Kafka              KEDA            Consumer Deployment
  1 broker           Kafka scaler        1 to 3 pods
  KRaft mode              |                  |
       |                  |                  |
       +---- orders topic +------------------+
                3 partitions
                     |
               Producer script
              (runs locally or
               in the cluster)
```

For the simplest networking and reproducibility, run the producer in the
cluster as a Kubernetes Job or temporary Pod. This avoids relying on
host-to-container broker networking during the demo.

### Suggested repository structure

``` text
keda-kafka-lab/
├── README.md
├── docs/
│   ├── tech-talk-plan.md
│   ├── architecture.md
│   └── demo-runbook.md
├── app/
│   ├── producer/
│   └── consumer/
├── k8s/
│   ├── namespace.yaml
│   ├── kafka/
│   ├── consumer-deployment.yaml
│   ├── producer-job.yaml
│   └── keda/
│       ├── scaled-object.yaml
│       └── trigger-auth.yaml
└── scripts/
    ├── create-cluster.sh
    ├── install-keda.sh
    ├── create-topic.sh
    ├── generate-load.sh
    ├── show-lag.sh
    └── cleanup.sh
```

The exact Kafka manifests and KEDA authentication resources depend on
the Kafka distribution and KEDA version selected. Pin versions rather
than using `latest` in the final reproducible lab.

------------------------------------------------------------------------

## 5. Implementation plan

Build in small checkpoints. Do not ask Cursor to generate the entire
system in one prompt.

### Phase 0 --- Decide the environment

-   [ ] Confirm the machine's RAM and available disk.
-   [ ] Confirm Docker and kubectl work.
-   [ ] Use Kind with one Kubernetes node.
-   [ ] Select a lightweight Kafka distribution supporting Kafka
    consumer groups and KEDA's Kafka scaler.
-   [ ] Pin compatible Kubernetes, Kafka, and KEDA versions.
-   [ ] Decide whether the producer runs inside the cluster (recommended
    for simpler networking).

**Resource note:** A 4 GB machine is tight for Docker, Kubernetes,
Kafka, KEDA, and development tools together. Start with only the minimum
components, use conservative memory limits, and check actual usage. If
the machine becomes unstable, run Kafka outside the cluster or use a
separate machine for the broker. Do not add dashboards or monitoring
stacks until the core demo works.

### Phase 1 --- Kubernetes foundation

-   [ ] Create a Kind cluster.
-   [ ] Verify the node is Ready.
-   [ ] Create a dedicated namespace.
-   [ ] Deploy a simple test application.
-   [ ] Confirm logs, services, and Deployment scaling work.

**Exit criterion:** You can deploy an application and manually change
its replica count with `kubectl scale`.

### Phase 2 --- Kafka foundation

-   [ ] Deploy one Kafka broker in KRaft mode.
-   [ ] Verify broker connectivity from inside the cluster.
-   [ ] Create the `orders` topic with three partitions.
-   [ ] Create a producer that publishes numbered messages.
-   [ ] Create a consumer group named `orders-consumers`.
-   [ ] Verify messages can be produced and consumed.
-   [ ] Verify consumer-group lag can be inspected.

**Exit criterion:** You can produce messages, consume them, and observe
lag.

### Phase 3 --- Consumer application

-   [ ] Build a minimal consumer application.
-   [ ] Subscribe it to `orders`.
-   [ ] Use the `orders-consumers` group.
-   [ ] Add a configurable artificial processing delay.
-   [ ] Log message ID, partition, offset, and processing result.
-   [ ] Handle graceful shutdown.
-   [ ] Configure offset commits deliberately and document the choice.
-   [ ] Containerize the application and deploy it with one replica.

**Exit criterion:** The consumer reliably processes messages in
Kubernetes and lag increases when production exceeds processing
capacity.

### Phase 4 --- KEDA integration

-   [ ] Install KEDA using its documented Helm installation method.
-   [ ] Verify KEDA operator and metrics components are healthy.
-   [ ] Create a ScaledObject targeting the consumer Deployment.
-   [ ] Configure the Kafka trigger with the correct broker, topic, and
    consumer group.
-   [ ] Start with `minReplicaCount: 1` and `maxReplicaCount: 3`.
-   [ ] Configure a conservative lag threshold for the demo.
-   [ ] Inspect the ScaledObject, HPA, and KEDA logs.
-   [ ] Verify KEDA can access Kafka.

**Exit criterion:** KEDA creates/manages an HPA and the consumer
Deployment scales based on Kafka lag.

### Phase 5 --- Repeatable demonstration

-   [ ] Start with one consumer replica.
-   [ ] Record the initial lag.
-   [ ] Run the producer at a rate higher than consumer throughput.
-   [ ] Observe lag increase.
-   [ ] Observe KEDA's metric and HPA desired replicas.
-   [ ] Observe additional pods start.
-   [ ] Verify partition assignments.
-   [ ] Stop the producer and allow the backlog to drain.
-   [ ] Observe scale-down behavior.
-   [ ] Repeat the test at least three times.

**Exit criterion:** The demo can reliably show the full path from
backlog to more replicas and back down.

### Phase 6 --- Prepare presentation evidence

-   [ ] Draw one architecture diagram.
-   [ ] Capture the ScaledObject YAML.
-   [ ] Capture `kubectl get hpa` during scaling.
-   [ ] Capture `kubectl get pods` before, during, and after load.
-   [ ] Capture consumer-group lag before and after the test.
-   [ ] Prepare a short demo runbook.
-   [ ] Record a fallback demo in case the live environment fails.

**Exit criterion:** The talk can still be delivered if the live demo
fails.

------------------------------------------------------------------------

## 6. POC success criteria

The POC is successful if it proves all of these:

1.  Kafka receives messages on a topic with three partitions.
2.  A consumer group processes those messages.
3.  Consumer lag increases when message production exceeds processing
    capacity.
4.  KEDA reads the Kafka consumer group's lag.
5.  KEDA exposes a metric that HPA uses.
6.  HPA changes the desired replica count.
7.  Kubernetes starts additional consumer pods.
8.  Up to three consumers can actively own the three partitions in the
    same group.
9.  When the backlog drains, the workload scales down according to the
    configured behavior.

Do not use "the number of pods increased" as the only success criterion.
Also verify that the additional pods receive partition assignments and
that processing throughput actually improves.

------------------------------------------------------------------------

## 7. What is deliberately out of scope?

To keep the POC simple, do not implement these in the first iteration:

-   Multiple Kafka brokers or production-grade Kafka high availability.
-   Kafka UI.
-   Prometheus and Grafana dashboards.
-   Multiple topics.
-   Multiple consumer groups.
-   RabbitMQ.
-   Database persistence.
-   Schema Registry.
-   Service mesh.
-   Cluster Autoscaler or automatic physical-server provisioning.
-   Production-grade TLS/SASL authentication unless the talk
    specifically requires it.

Mention some of these as production considerations, but don't let them
delay the core demonstration.

------------------------------------------------------------------------

## 8. Questions to be ready for

**Does KEDA replace HPA?**\
No. KEDA integrates event sources and metrics with Kubernetes
autoscaling. HPA still performs the replica scaling.

**Can KEDA run on-premises?**\
Yes. It can monitor event sources reachable from the cluster. It does
not require a cloud provider.

**Can KEDA scale beyond the number of Kafka partitions?**\
It can request more replicas depending on configuration, but a consumer
group cannot have more active consumers than assigned partitions for
that topic. Extra consumers may be idle.

**Can a consumer subscribe to multiple topics?**\
Yes. A consumer can subscribe to multiple topics. For a simple demo, use
one topic so the scaling behavior is easy to understand.

**Is Kafka prefetch the same as RabbitMQ prefetch?**\
No. Kafka has fetch and polling controls, such as `max.poll.records`,
while RabbitMQ has an explicit prefetch limit for unacknowledged
deliveries.

**Can high lag always be solved by adding consumers?**\
No. Check partition count, consumer processing capacity, downstream
dependencies, database limits, and whether consumers are actually
keeping up.

**Does KEDA add physical servers when more pods are needed?**\
No. KEDA scales workloads. The Kubernetes cluster must already have
sufficient capacity, or a separate infrastructure-provisioning mechanism
must add nodes.

**Why not just use CPU-based HPA?**\
CPU-based HPA is useful when CPU utilization represents workload demand.
For event consumers, queue depth or consumer lag can be a more direct
signal of pending work.

------------------------------------------------------------------------

## 9. Cursor-assisted development workflow

Use Cursor as an implementation assistant, but build and validate one
phase at a time.

Recommended rules for Cursor:

1.  Read the project plan and current repository before making changes.
2.  Implement only the current phase.
3.  Explain important configuration decisions.
4.  Pin versions and check compatibility with official documentation.
5.  Do not introduce extra infrastructure unless requested.
6.  Add commands to the README or runbook.
7.  After each phase, provide validation commands and expected output.
8.  Do not claim a phase works until its commands have actually been run
    and verified.

### Initial Cursor prompt

``` text
I want to build a small, reproducible local POC demonstrating
event-driven autoscaling with Kubernetes, Kafka, and KEDA.

Read docs/tech-talk-plan.md first.

Constraints:
- Use Kind with one Kubernetes node.
- Target a machine with only 4 GB RAM.
- Keep the architecture minimal.
- Use one Kafka broker in KRaft mode.
- Use one topic named orders with three partitions.
- Use one consumer group named orders-consumers.
- Use a small producer and consumer application.
- Use KEDA's Kafka scaler to monitor consumer lag.
- Scale the consumer Deployment from 1 to a maximum of 3 replicas.
- Demonstrate the relationship between Kafka lag, KEDA,
  HPA desired replicas, Kubernetes pods, and partition assignments.

Do not implement the entire project at once.

First:
1. Inspect the environment and repository.
2. Propose compatible, pinned versions of Kind/Kubernetes,
   Kafka, and KEDA.
3. Explain the expected resource requirements and any
   4 GB RAM risks.
4. Propose the minimal folder structure and implementation phases.

Wait for approval before implementing Phase 1.

Do not add Grafana, Prometheus, Kafka UI, databases,
multiple brokers, or unrelated infrastructure.
```

------------------------------------------------------------------------

## 10. Recommended learning and reference material

-   [KEDA documentation](https://keda.sh/docs/latest/)
-   [KEDA Kafka
    scaler](https://keda.sh/docs/latest/scalers/apache-kafka/)
-   [Kubernetes
    HPA](https://kubernetes.io/docs/concepts/workloads/autoscaling/horizontal-pod-autoscale/)
-   [Kind quick start](https://kind.sigs.k8s.io/docs/user/quick-start/)
-   [Kafka consumer
    configuration](https://kafka.apache.org/documentation/#consumerconfigs)

**Final advice:** Build the POC before polishing the slides. Once you
have observed Kafka lag increasing, KEDA calculating a scaling metric,
HPA changing the desired replicas, and Kafka distributing partitions
across consumers, the presentation will be much easier to explain
confidently.
