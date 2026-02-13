## Apache Camel Quarkus XA Transactions

Camel Quarkus has some important differences from Camel Spring Boot when it comes to XA transactions. Here's a comprehensive guide:

### Key Differences in Quarkus

  1. JTA is built-in - Quarkus has Narayana JTA transaction manager by default
  2. CDI instead of Spring - Uses Jakarta CDI for dependency injection
  3. Native compilation support - Can compile to native with GraalVM
  4. Lightweight - Faster startup and lower memory footprint

### Example: JMS + Database XA Transaction

  1. Dependencies (pom.xml)

```xml
  <properties>
      <quarkus.platform.version>3.6.0</quarkus.platform.version>
      <camel-quarkus.version>3.6.0</camel-quarkus.version>
  </properties>

  <dependencyManagement>
      <dependencies>
          <dependency>
              <groupId>io.quarkus.platform</groupId>
              <artifactId>quarkus-bom</artifactId>
              <version>${quarkus.platform.version}</version>
              <type>pom</type>
              <scope>import</scope>
          </dependency>
          <dependency>
              <groupId>org.apache.camel.quarkus</groupId>
              <artifactId>camel-quarkus-bom</artifactId>
              <version>${camel-quarkus.version}</version>
              <type>pom</type>
              <scope>import</scope>
          </dependency>
      </dependencies>
  </dependencyManagement>

  <dependencies>
      <!-- Camel Quarkus extensions -->
      <dependency>
          <groupId>org.apache.camel.quarkus</groupId>
          <artifactId>camel-quarkus-platform-http</artifactId>
      </dependency>
      <dependency>
          <groupId>org.apache.camel.quarkus</groupId>
          <artifactId>camel-quarkus-jta</artifactId>
      </dependency>
      <dependency>
          <groupId>org.apache.camel.quarkus</groupId>
          <artifactId>camel-quarkus-jms</artifactId>
      </dependency>
      <dependency>
          <groupId>org.apache.camel.quarkus</groupId>
          <artifactId>camel-quarkus-jdbc</artifactId>
      </dependency>

      <!-- Quarkus JTA/Narayana -->
      <dependency>
          <groupId>io.quarkus</groupId>
          <artifactId>quarkus-narayana-jta</artifactId>
      </dependency>

      <!-- Quarkus Agroal (XA DataSource) -->
      <dependency>
          <groupId>io.quarkus</groupId>
          <artifactId>quarkus-agroal</artifactId>
      </dependency>
      <dependency>
          <groupId>io.quarkus</groupId>
          <artifactId>quarkus-jdbc-postgresql</artifactId>
      </dependency>

      <!-- ActiveMQ Artemis (XA-capable) -->
      <dependency>
          <groupId>io.quarkiverse.artemis</groupId>
          <artifactId>quarkus-artemis-jms</artifactId>
          <version>3.1.0</version>
      </dependency>
  </dependencies>
```

  2. Configuration (application.properties)

```properties
  # Datasource configuration (XA-enabled)
  quarkus.datasource.db-kind=postgresql
  quarkus.datasource.username=myuser
  quarkus.datasource.password=mypass
  quarkus.datasource.jdbc.url=jdbc:postgresql://localhost:5432/mydb
  quarkus.datasource.jdbc.transactions=xa

  # Artemis JMS configuration (XA-enabled)
  quarkus.artemis.url=tcp://localhost:61616
  quarkus.artemis.username=admin
  quarkus.artemis.password=admin

  # Transaction timeout (optional)
  quarkus.transaction-manager.default-transaction-timeout=300s
```

  3. Camel Route with XA Transaction

```java
  package org.example;

  import jakarta.enterprise.context.ApplicationScoped;
  import org.apache.camel.builder.RouteBuilder;

  @ApplicationScoped
  public class XATransactionRoute extends RouteBuilder {

      @Override
      public void configure() throws Exception {

          // Error handler with redelivery
          errorHandler(deadLetterChannel("jms:queue:DLQ")
              .maximumRedeliveries(3)
              .redeliveryDelay(2000)
              .useOriginalMessage()
              .onRedelivery(exchange ->
                  log.warn("Redelivering message attempt: {}",
                      exchange.getIn().getHeader("CamelRedeliveryCounter"))
              )
          );

          // Route with XA transaction
          from("jms:queue:orders?transacted=true")
              .routeId("xa-transaction-route")
              .log("Received order: ${body}")

              // Parse JSON message
              .unmarshal().json()

              // Enrich with current timestamp
              .setHeader("processedAt", simple("${date:now:yyyy-MM-dd'T'HH:mm:ss}"))

              // Insert into database (participates in XA)
              .to("sql:INSERT INTO orders (order_id, customer_name, amount, processed_at) " +
                  "VALUES (:#${body[orderId]}, :#${body[customerName]}, " +
                  ":#${body[amount]}, :#${header.processedAt})")

              .log("Saved order ${body[orderId]} to database")

              // Update inventory (another DB operation in same XA transaction)
              .to("sql:UPDATE inventory SET quantity = quantity - :#${body[quantity]} " +
                  "WHERE product_id = :#${body[productId]}")

              .log("Updated inventory for product ${body[productId]}")

              // Send confirmation message (participates in XA)
              .setBody(simple("Order ${body[orderId]} processed successfully"))
              .to("jms:queue:confirmations?transacted=true")

              .log("Sent confirmation message");

          // All operations commit or rollback together
          // If any step fails, JMS message is rolled back to queue
          // and database changes are rolled back
      }
  }
```

  4. Alternative: Using @Transactional Annotation

```java
  package org.example;

  import jakarta.enterprise.context.ApplicationScoped;
  import jakarta.inject.Inject;
  import jakarta.jms.ConnectionFactory;
  import jakarta.jms.JMSContext;
  import jakarta.transaction.Transactional;
  import javax.sql.DataSource;
  import java.sql.Connection;
  import java.sql.PreparedStatement;

  @ApplicationScoped
  public class OrderService {

      @Inject
      DataSource dataSource;

      @Inject
      ConnectionFactory connectionFactory;

      @Transactional(Transactional.TxType.REQUIRED)
      public void processOrder(Order order) throws Exception {
          // Both database and JMS operations in same XA transaction

          // Database operation
          try (Connection conn = dataSource.getConnection();
               PreparedStatement ps = conn.prepareStatement(
                   "INSERT INTO orders (id, customer, amount) VALUES (?, ?, ?)")) {
              ps.setLong(1, order.getId());
              ps.setString(2, order.getCustomer());
              ps.setBigDecimal(3, order.getAmount());
              ps.executeUpdate();
          }

          // JMS operation
          try (JMSContext context = connectionFactory.createContext()) {
              context.createProducer()
                  .send(context.createQueue("confirmations"),
                        "Order " + order.getId() + " processed");
          }

          // If any exception occurs, both rollback automatically
      }
  }
```

  5. Using the Service in Camel Route

```java
  @ApplicationScoped
  public class ServiceIntegrationRoute extends RouteBuilder {

      @Inject
      OrderService orderService;

      @Override
      public void configure() {
          from("jms:queue:orders?transacted=true")
              .unmarshal().json(Order.class)
              .bean(orderService, "processOrder")
              .log("Order processed with XA transaction");
      }
  }
```

### Important Considerations for Quarkus

  1. Native Compilation Limitations
  - XA transactions work in JVM mode
  - Native mode has limited XA support (check Quarkus docs for latest status)

  2. Transaction Propagation
```java
  // Routes automatically join existing transactions
  from("jms:queue:input?transacted=true")
      .to("sql:INSERT...") // Joins the JMS transaction
      .to("direct:otherRoute"); // Same transaction propagates
```

  3. Manual Transaction Control
```java
  @Inject
  TransactionManager transactionManager;

  from("timer:trigger")
      .process(exchange -> {
          transactionManager.begin();
          try {
              // Do transactional work
              transactionManager.commit();
          } catch (Exception e) {
              transactionManager.rollback();
          }
      });
```

### Testing with Dev Services

* Quarkus provides dev services for easy testing:

```properties
  # Dev mode automatically starts containers
  %dev.quarkus.artemis.devservices.enabled=true
  %dev.quarkus.datasource.devservices.enabled=true
```

* Common Patterns

Pattern 1: Idempotent Consumer with XA
```java
  from("jms:queue:orders?transacted=true")
      .idempotentConsumer(header("orderId"))
          .messageIdRepository(beanRef("jdbcMessageIdRepository"))
      .to("sql:INSERT INTO orders...")
      .to("jms:queue:confirmations?transacted=true");
```

Pattern 2: Multiple Resource XA
```java
  from("jms:queue:input?transacted=true")
      .to("sql:INSERT INTO table1...")
      .to("sql:INSERT INTO table2...")
      .to("jms:queue:audit?transacted=true")
      .to("jms:queue:output?transacted=true");
```

  The main advantage of Camel Quarkus for XA transactions is simpler configuration and better performance compared to Spring Boot, especially for cloud-native deployments.
