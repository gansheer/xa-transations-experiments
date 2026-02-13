  ## What are XA Transactions?

  XA transactions are a standard for distributed transactions that allow multiple resources (like databases, message queues, or other transactional systems) to participate in a single atomic
  transaction across different systems.

  ### Key Concepts

  Two-Phase Commit (2PC)
  XA uses a two-phase commit protocol:
  1. Prepare Phase: A transaction manager asks all participants if they're ready to commit
  2. Commit Phase: If all vote "yes", the manager tells everyone to commit; if any vote "no", everyone rolls back

  Components
  - Transaction Manager (TM): Coordinates the transaction across resources
  - Resource Managers (RM): Individual systems (databases, queues) that participate
  - Application: Initiates and defines transaction boundaries

  ### Common Use Cases

  - Distributed databases: Ensuring atomicity across multiple database instances
  - Microservices: Coordinating state changes across services
  - Message queues + databases: Ensuring a message is sent only if database update succeeds
  - Legacy systems integration: Coordinating transactions across different platforms

  ### Trade-offs

  Pros:
  - Strong consistency guarantees
  - ACID properties across systems
  - Standard protocol (X/Open XA specification)

  Cons:
  - Performance overhead (blocking, multiple round trips)
  - Reduced availability (any participant failure blocks the transaction)
  - Complexity in implementation and debugging
  - Can cause locks to be held longer

  ### Modern Alternatives

  Many modern systems prefer:
  - Saga pattern: Choreographed compensating transactions
  - Event sourcing: Eventual consistency through events
  - Outbox pattern: Reliable event publishing