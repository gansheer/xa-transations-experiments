## Apache Camel XA Transaction Example

Here's a typical use case: Transactional Message Processing with Database Updates

### Scenario

  You want to read messages from a JMS queue, process them, and store results in a database. If anything fails, both the JMS message and database changes should rollback.

### Configuration (Spring Boot)

```java
  @Configuration
  public class XATransactionConfig {

      // XA-capable JMS connection factory (e.g., ActiveMQ)
      @Bean
      public JmsConnectionFactory jmsConnectionFactory() {
          ActiveMQXAConnectionFactory factory = new ActiveMQXAConnectionFactory();
          factory.setBrokerURL("tcp://localhost:61616");
          return factory;
      }

      // XA-capable DataSource (e.g., PostgreSQL)
      @Bean
      public DataSource xaDataSource() {
          PGXADataSource ds = new PGXADataSource();
          ds.setServerName("localhost");
          ds.setDatabaseName("mydb");
          ds.setUser("user");
          ds.setPassword("pass");
          return ds;
      }

      // JTA Transaction Manager (Atomikos or Narayana)
      @Bean
      public PlatformTransactionManager transactionManager() {
          UserTransactionManager utm = new UserTransactionManager();
          UserTransactionImp uti = new UserTransactionImp();

          JtaTransactionManager jtaTM = new JtaTransactionManager();
          jtaTM.setTransactionManager(utm);
          jtaTM.setUserTransaction(uti);
          return jtaTM;
      }

      // Camel JTA Policy
      @Bean
      public SpringTransactionPolicy PROPAGATION_REQUIRED(
              PlatformTransactionManager transactionManager) {
          SpringTransactionPolicy policy = new SpringTransactionPolicy();
          policy.setTransactionManager(transactionManager);
          policy.setPropagationBehaviorName("PROPAGATION_REQUIRED");
          return policy;
      }
  }
```

### Camel Route

```java
  @Component
  public class XATransactionRoute extends RouteBuilder {

      @Autowired
      private SpringTransactionPolicy PROPAGATION_REQUIRED;

      @Override
      public void configure() {
          // Error handler for the transaction
          errorHandler(transactionErrorHandler()
              .maximumRedeliveries(3)
              .redeliveryDelay(1000));

          from("jms:queue:orders")
              // Mark transaction boundary
              .transacted("PROPAGATION_REQUIRED")
              .log("Processing order: ${body}")

              // Transform message
              .unmarshal().json(JsonLibrary.Jackson, Order.class)

              // Store in database (participates in XA)
              .to("sql:INSERT INTO orders (id, customer, amount) " +
                  "VALUES (:#${body.id}, :#${body.customer}, :#${body.amount})")

              // Send confirmation (participates in XA)
              .transform().simple("Order ${body.id} processed")
              .to("jms:queue:confirmations")

              .log("Order committed successfully");

          // If any step fails, both JMS and DB rollback
      }
  }
```

### Maven Dependencies

```xml
  <dependencies>
      <!-- Camel -->
      <dependency>
          <groupId>org.apache.camel.springboot</groupId>
          <artifactId>camel-spring-boot-starter</artifactId>
      </dependency>
      <dependency>
          <groupId>org.apache.camel</groupId>
          <artifactId>camel-jms</artifactId>
      </dependency>
      <dependency>
          <groupId>org.apache.camel</groupId>
          <artifactId>camel-sql</artifactId>
      </dependency>

      <!-- XA Transaction Manager (Atomikos) -->
      <dependency>
          <groupId>org.springframework.boot</groupId>
          <artifactId>spring-boot-starter-jta-atomikos</artifactId>
      </dependency>

      <!-- XA-capable JMS (ActiveMQ) -->
      <dependency>
          <groupId>org.apache.activemq</groupId>
          <artifactId>activemq-pool</artifactId>
      </dependency>

      <!-- JDBC driver -->
      <dependency>
          <groupId>org.postgresql</groupId>
          <artifactId>postgresql</artifactId>
      </dependency>
  </dependencies>
```

### Key Points

  1. .transacted() - Marks the route as transactional
  2. XA Resources - Both JMS connection factory and DataSource must support XA
  3. Transaction Manager - Coordinates the 2PC across resources (Atomikos, Narayana, etc.)
  4. Automatic Rollback - If any step throws exception, all XA resources rollback
  5. Error Handling - Use transactionErrorHandler() for retry logic

### Common Camel XA Patterns

  Pattern 1: JMS to Database
  jms:input → process → sql:insert → jms:output

  Pattern 2: Multiple Databases
  file:input → sql-db1:insert → sql-db2:update

  Pattern 3: Idempotent Consumer with XA
  jms:queue → idempotentConsumer → process → sql:insert
