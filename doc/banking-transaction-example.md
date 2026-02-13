  Let me refactor it into modular routes with proper XA transaction propagation:

  ---
  Refactored: Modular Routes with XA Transaction Propagation

  Architecture Overview

  Main Orchestrator Route (XA Transaction boundary)
    ├─> AML Screening Route (propagates XA)
    ├─> Card Authorization Route (propagates XA)
    ├─> International Payment Route (propagates XA)
    └─> Notifications Route (separate transaction, async)

  ---
  Implementation

  // ============================================================================
  // 1. MAIN ORCHESTRATOR ROUTE
  // Defines the XA transaction boundary and coordinates all sub-routes
  // ============================================================================

  @ApplicationScoped
  public class InternationalCardOrchestrationRoute extends RouteBuilder {

      @Override
      public void configure() throws Exception {

          from("jms:queue:international-card-authorizations?transacted=true")
              .routeId("international-card-orchestrator")
              .transacted() // XA transaction starts here
              .log("Orchestrating international card transaction ${body[authorizationId]}")

              // Step 1: AML Screening (blocking, must pass)
              .to("direct:aml-screening")
              .log("AML screening passed")

              // Step 2: Card Authorization (blocking, must pass)
              .to("direct:card-authorization")
              .log("Card authorization approved")

              // Step 3: International Payment Initiation (blocking)
              .to("direct:international-payment")
              .log("International payment initiated")

              // Step 4: Send to external systems (all XA transacted)
              .to("direct:external-system-notifications")

              // Step 5: Customer notifications (async, separate transaction)
              .wireTap("jms:queue:customer-notifications")

              .log("International card transaction ${body[authorizationId]} completed successfully");

          // Global error handling with rollback
          onException(SanctionsViolationException.class, AMLBlockedException.class)
              .handled(true)
              .markRollbackOnly()
              .log(LoggingLevel.ERROR, "COMPLIANCE BLOCK: ${exception.message}")
              .to("direct:send-decline-response")
              .to("jms:queue:compliance-urgent-alerts?transacted=true");

          onException(InsufficientCreditException.class)
              .handled(true)
              .markRollbackOnly()
              .log(LoggingLevel.WARN, "DECLINED: ${exception.message}")
              .to("direct:send-decline-response");

          onException(FraudDetectedException.class)
              .handled(true)
              .markRollbackOnly()
              .log(LoggingLevel.ERROR, "FRAUD DETECTED: ${exception.message}")
              .to("direct:send-decline-response")
              .to("jms:queue:fraud-urgent-alerts?transacted=true");

          onException(Exception.class)
              .handled(true)
              .markRollbackOnly()
              .log(LoggingLevel.ERROR, "SYSTEM ERROR: ${exception.message}")
              .to("direct:send-decline-response");
      }
  }


  // ============================================================================
  // 2. AML SCREENING ROUTE (Reusable)
  // Can be called from any transaction type (cards, wire transfers, etc.)
  // ============================================================================

  @ApplicationScoped
  public class AMLScreeningRoute extends RouteBuilder {

      @Override
      public void configure() throws Exception {

          from("direct:aml-screening")
              .routeId("aml-screening")
              .log("AML screening for transaction ${body[authorizationId]}")

              // Record in audit log
              .to("direct:aml-audit-log")

              // Update velocity metrics
              .to("direct:aml-velocity-check")

              // Sanctions screening
              .to("direct:aml-sanctions-check")

              // Risk scoring
              .to("direct:aml-risk-scoring")

              // CTR reporting if needed
              .to("direct:aml-ctr-check")

              .log("AML screening completed: risk score ${header.amlRiskScore}");


          // Sub-route: AML Audit Log
          from("direct:aml-audit-log")
              .routeId("aml-audit-log")
              .to("sql:INSERT INTO aml_transaction_log " +
                  "(transaction_id, card_number, customer_id, merchant_id, merchant_country, " +
                  "amount, currency, local_amount, local_currency, exchange_rate, " +
                  "merchant_category, timestamp) VALUES " +
                  "(:#${body[authorizationId]}, :#${body[cardNumber]}, :#${body[customerId]}, " +
                  ":#${body[merchantId]}, :#${body[merchantCountry]}, " +
                  ":#${body[amount]}, :#${body[currency]}, :#${body[localAmount]}, " +
                  ":#${body[localCurrency]}, :#${body[exchangeRate]}, " +
                  ":#${body[merchantCategory]}, NOW())");


          // Sub-route: Velocity Check
          from("direct:aml-velocity-check")
              .routeId("aml-velocity-check")
              .to("sql:INSERT INTO customer_velocity " +
                  "(customer_id, window_24h_count, window_24h_amount, " +
                  "window_7d_count, window_7d_amount, window_30d_count, window_30d_amount, " +
                  "international_24h_count, last_updated) VALUES " +
                  "(:#${body[customerId]}, 1, :#${body[amount]}, 1, :#${body[amount]}, " +
                  "1, :#${body[amount]}, 1, NOW()) " +
                  "ON CONFLICT (customer_id) DO UPDATE SET " +
                  "window_24h_count = customer_velocity.window_24h_count + 1, " +
                  "window_24h_amount = customer_velocity.window_24h_amount + :#${body[amount]}, " +
                  "window_7d_count = customer_velocity.window_7d_count + 1, " +
                  "window_7d_amount = customer_velocity.window_7d_amount + :#${body[amount]}, " +
                  "window_30d_count = customer_velocity.window_30d_count + 1, " +
                  "window_30d_amount = customer_velocity.window_30d_amount + :#${body[amount]}, " +
                  "international_24h_count = customer_velocity.international_24h_count + 1, " +
                  "last_updated = NOW()");


          // Sub-route: Sanctions Check
          from("direct:aml-sanctions-check")
              .routeId("aml-sanctions-check")

              // Check sanctioned countries
              .to("sql:SELECT is_sanctioned, risk_level FROM country_sanctions " +
                  "WHERE country_code = :#${body[merchantCountry]}")
              .choice()
                  .when(simple("${body[is_sanctioned]} == true"))
                      .to("sql:INSERT INTO sanctions_alerts " +
                          "(transaction_id, alert_type, alert_details, timestamp) VALUES " +
                          "(:#${body[authorizationId]}, 'SANCTIONED_COUNTRY', " +
                          "'Transaction to sanctioned country: ' || :#${body[merchantCountry]}, NOW())")
                      .throwException(new SanctionsViolationException(
                          "Transaction blocked: Sanctioned country"))
              .end()

              // Check OFAC SDN list
              .to("sql:SELECT COUNT(*) as hits FROM ofac_sdn_list " +
                  "WHERE (name_normalized = normalize_name(:#${body[merchantName]}) " +
                  "OR tax_id = :#${body[merchantTaxId]}) " +
                  "AND country = :#${body[merchantCountry]}")
              .choice()
                  .when(simple("${body[hits]} > 0"))
                      .to("sql:INSERT INTO sanctions_alerts " +
                          "(transaction_id, alert_type, alert_details, timestamp) VALUES " +
                          "(:#${body[authorizationId]}, 'SDN_MATCH', " +
                          "'Merchant matched OFAC SDN list', NOW())")
                      .throwException(new SanctionsViolationException(
                          "Transaction blocked: Merchant on SDN list"))
              .end();


          // Sub-route: Risk Scoring
          from("direct:aml-risk-scoring")
              .routeId("aml-risk-scoring")

              // Calculate risk score
              .to("sql:INSERT INTO aml_risk_scores " +
                  "(transaction_id, velocity_score, country_risk_score, amount_score, " +
                  "merchant_category_score, total_risk_score, risk_factors, calculation_timestamp) " +
                  "SELECT :#${body[authorizationId]}, " +
                  "calculate_velocity_risk(:#${body[customerId]}), " +
                  "get_country_risk_score(:#${body[merchantCountry]}), " +
                  "calculate_amount_risk(:#${body[amount]}, :#${body[customerId]}), " +
                  "get_merchant_category_risk(:#${body[merchantCategory]}), " +
                  "calculate_total_aml_risk(:#${body[authorizationId]}), " +
                  "identify_aml_risk_factors(:#${body[authorizationId]}), NOW()")

              // Retrieve risk score
              .to("sql:SELECT total_risk_score, risk_factors FROM aml_risk_scores " +
                  "WHERE transaction_id = :#${body[authorizationId]}")
              .setHeader("amlRiskScore", simple("${body[total_risk_score]}"))

              // High risk handling
              .choice()
                  .when(simple("${body[total_risk_score]} > ${properties:app.aml.high-risk-threshold}"))
                      .to("direct:aml-high-risk-handling")
              .end();


          // Sub-route: High Risk Handling
          from("direct:aml-high-risk-handling")
              .routeId("aml-high-risk-handling")

              // Create SAR
              .to("sql:INSERT INTO suspicious_activity_reports " +
                  "(transaction_id, customer_id, risk_score, risk_factors, " +
                  "merchant_country, amount, status, filed_date, assigned_analyst) VALUES " +
                  "(:#${body[authorizationId]}, :#${body[customerId]}, " +
                  ":#${body[total_risk_score]}, :#${body[risk_factors]}, " +
                  ":#${body[merchantCountry]}, :#${body[amount]}, " +
                  "'UNDER_REVIEW', NOW(), 'COMPLIANCE_TEAM')")

              // Queue for compliance review
              .to("jms:queue:compliance-high-risk-review?transacted=true")

              // Very high risk: block
              .choice()
                  .when(simple("${body[total_risk_score]} > ${properties:app.aml.block-threshold}"))
                      .throwException(new AMLBlockedException(
                          "Transaction blocked: High AML risk score"))
              .end();


          // Sub-route: CTR Check
          from("direct:aml-ctr-check")
              .routeId("aml-ctr-check")
              .choice()
                  .when(simple("${body[amount]} > ${properties:app.ctr.reporting-threshold}"))
                      .to("sql:INSERT INTO ctr_reports " +
                          "(transaction_id, customer_id, amount, currency, " +
                          "transaction_type, filing_status, created_date) VALUES " +
                          "(:#${body[authorizationId]}, :#${body[customerId]}, " +
                          ":#${body[amount]}, :#${body[currency]}, 'INTERNATIONAL_CARD', " +
                          "'PENDING', NOW())")
                      .to("jms:queue:ctr-filing?transacted=true")
              .end();
      }
  }


  // ============================================================================
  // 3. CARD AUTHORIZATION ROUTE (Reusable)
  // Can be used for domestic and international card transactions
  // ============================================================================

  @ApplicationScoped
  public class CardAuthorizationRoute extends RouteBuilder {

      @Override
      public void configure() throws Exception {

          from("direct:card-authorization")
              .routeId("card-authorization")
              .log("Authorizing card for transaction ${body[authorizationId]}")

              // Validate card and check available credit
              .to("direct:card-credit-check")

              // Create authorization hold
              .to("direct:card-create-hold")

              // Fraud scoring
              .to("direct:card-fraud-check")

              // Reserve rewards
              .to("direct:card-rewards-reserve")

              .log("Card authorization approved: ${body[authorizationId]}");


          // Sub-route: Credit Check
          from("direct:card-credit-check")
              .routeId("card-credit-check")

              // Lock card account
              .to("sql:SELECT credit_limit, current_balance, available_credit, " +
                  "pending_authorizations, card_status, fraud_hold FROM credit_cards " +
                  "WHERE card_number = :#${body[cardNumber]} FOR UPDATE")

              // Validate card status
              .choice()
                  .when(simple("${body[card_status]} != 'ACTIVE'"))
                      .throwException(new CardInactiveException("Card not active"))
                  .when(simple("${body[fraud_hold]} == true"))
                      .throwException(new FraudHoldException("Card on fraud hold"))
                  .when(simple("${body[available_credit]} < ${body[amount]}"))
                      .to("sql:INSERT INTO authorization_declines " +
                          "(authorization_id, card_number, decline_reason, timestamp) VALUES " +
                          "(:#${body[authorizationId]}, :#${body[cardNumber]}, " +
                          "'INSUFFICIENT_CREDIT', NOW())")
                      .throwException(new InsufficientCreditException(
                          "Insufficient credit available"))
              .end();


          // Sub-route: Create Authorization Hold
          from("direct:card-create-hold")
              .routeId("card-create-hold")

              // Update available credit
              .to("sql:UPDATE credit_cards SET " +
                  "available_credit = available_credit - :#${body[amount]}, " +
                  "pending_authorizations = pending_authorizations + :#${body[amount]}, " +
                  "last_transaction_date = NOW(), " +
                  "last_transaction_country = :#${body[merchantCountry]} " +
                  "WHERE card_number = :#${body[cardNumber]}")

              // Record authorization
              .to("sql:INSERT INTO card_transactions " +
                  "(authorization_id, card_number, customer_id, merchant_id, merchant_name, " +
                  "merchant_country, amount, currency, local_amount, local_currency, " +
                  "exchange_rate, authorization_date, status, mcc_code, pos_entry_mode, " +
                  "is_international) VALUES " +
                  "(:#${body[authorizationId]}, :#${body[cardNumber]}, :#${body[customerId]}, " +
                  ":#${body[merchantId]}, :#${body[merchantName]}, :#${body[merchantCountry]}, " +
                  ":#${body[amount]}, :#${body[currency]}, :#${body[localAmount]}, " +
                  ":#${body[localCurrency]}, :#${body[exchangeRate]}, NOW(), 'AUTHORIZED', " +
                  ":#${body[mccCode]}, :#${body[posEntryMode]}, true)");


          // Sub-route: Fraud Check
          from("direct:card-fraud-check")
              .routeId("card-fraud-check")

              // Calculate fraud score
              .to("sql:INSERT INTO card_fraud_scores " +
                  "(authorization_id, location_risk, velocity_risk, amount_risk, " +
                  "merchant_risk, total_fraud_score, fraud_indicators, scoring_timestamp) " +
                  "SELECT :#${body[authorizationId]}, " +
                  "calculate_location_fraud_risk(:#${body[authorizationId]}), " +
                  "calculate_velocity_fraud_risk(:#${body[cardNumber]}), " +
                  "calculate_amount_fraud_risk(:#${body[amount]}, :#${body[cardNumber]}), " +
                  "get_merchant_fraud_risk(:#${body[merchantId]}), " +
                  "calculate_total_fraud_score(:#${body[authorizationId]}), " +
                  "identify_fraud_indicators(:#${body[authorizationId]}), NOW()")

              // Get fraud score
              .to("sql:SELECT total_fraud_score FROM card_fraud_scores " +
                  "WHERE authorization_id = :#${body[authorizationId]}")
              .setHeader("fraudScore", simple("${body[total_fraud_score]}"))

              // Check fraud threshold
              .choice()
                  .when(simple("${body[total_fraud_score]} > ${properties:app.fraud.block-threshold}"))
                      .to("sql:INSERT INTO fraud_alerts " +
                          "(authorization_id, fraud_score, alert_timestamp, status) VALUES " +
                          "(:#${body[authorizationId]}, :#${body[total_fraud_score]}, NOW(), 'BLOCKED')")
                      .throwException(new FraudDetectedException(
                          "Transaction blocked: High fraud score"))
              .end();


          // Sub-route: Rewards Reserve
          from("direct:card-rewards-reserve")
              .routeId("card-rewards-reserve")
              .to("sql:INSERT INTO rewards_pending " +
                  "(authorization_id, card_number, points_amount, calculation_timestamp) VALUES " +
                  "(:#${body[authorizationId]}, :#${body[cardNumber]}, " +
                  "(:#${body[amount]} * get_rewards_rate(:#${body[cardNumber]}, :#${body[mccCode]})), NOW())");
      }
  }


  // ============================================================================
  // 4. INTERNATIONAL PAYMENT ROUTE (Reusable)
  // Can be used for any cross-border payment (cards, wires, etc.)
  // ============================================================================

  @ApplicationScoped
  public class InternationalPaymentRoute extends RouteBuilder {

      @Override
      public void configure() throws Exception {

          from("direct:international-payment")
              .routeId("international-payment")
              .log("Initiating international payment ${body[paymentId]}")

              // Record payment instruction
              .to("direct:payment-record")

              // Reserve funds in nostro account
              .to("direct:payment-nostro-reserve")

              // FX conversion if needed
              .to("direct:payment-fx-conversion")

              // Record fees
              .to("direct:payment-fees")

              // Update metrics
              .to("direct:payment-metrics")

              .log("International payment initiated: ${body[paymentId]}");


          // Sub-route: Record Payment
          from("direct:payment-record")
              .routeId("payment-record")
              .to("sql:INSERT INTO international_payments " +
                  "(payment_id, authorization_id, from_bank_routing, to_bank_swift, " +
                  "to_bank_country, amount, currency, local_amount, local_currency, " +
                  "exchange_rate, payment_type, status, instruction_date, value_date) VALUES " +
                  "(:#${body[paymentId]}, :#${body[authorizationId]}, " +
                  ":#${body[issuingBankRouting]}, :#${body[acquiringBankSwift]}, " +
                  ":#${body[merchantCountry]}, :#${body[amount]}, :#${body[currency]}, " +
                  ":#${body[localAmount]}, :#${body[localCurrency]}, :#${body[exchangeRate]}, " +
                  "'CARD_SETTLEMENT', 'INITIATED', NOW(), CURRENT_DATE + INTERVAL '2 days')");


          // Sub-route: Nostro Reserve
          from("direct:payment-nostro-reserve")
              .routeId("payment-nostro-reserve")
              .to("sql:UPDATE nostro_accounts SET " +
                  "available_balance = available_balance - :#${body[localAmount]}, " +
                  "pending_settlements = pending_settlements + :#${body[localAmount]}, " +
                  "last_transaction_date = NOW() " +
                  "WHERE currency = :#${body[localCurrency]} " +
                  "AND correspondent_bank = :#${body[correspondentBank]}");


          // Sub-route: FX Conversion
          from("direct:payment-fx-conversion")
              .routeId("payment-fx-conversion")
              .choice()
                  .when(simple("${body[currency]} != ${body[localCurrency]}"))
                      .to("sql:INSERT INTO fx_conversions " +
                          "(conversion_id, payment_id, from_currency, to_currency, " +
                          "from_amount, to_amount, exchange_rate, markup_rate, " +
                          "conversion_timestamp) VALUES " +
                          "(:#${body[conversionId]}, :#${body[paymentId]}, " +
                          ":#${body[currency]}, :#${body[localCurrency]}, " +
                          ":#${body[amount]}, :#${body[localAmount]}, :#${body[exchangeRate]}, " +
                          ":#${body[fxMarkupRate]}, NOW())")

                      .to("sql:INSERT INTO fx_positions " +
                          "(currency, long_position, short_position, position_date) VALUES " +
                          "(:#${body[localCurrency]}, :#${body[localAmount]}, 0, CURRENT_DATE), " +
                          "(:#${body[currency]}, 0, :#${body[amount]}, CURRENT_DATE) " +
                          "ON CONFLICT (currency, position_date) DO UPDATE SET " +
                          "long_position = fx_positions.long_position + EXCLUDED.long_position, " +
                          "short_position = fx_positions.short_position + EXCLUDED.short_position")
              .end();


          // Sub-route: Fees
          from("direct:payment-fees")
              .routeId("payment-fees")
              .to("sql:INSERT INTO interchange_fees " +
                  "(authorization_id, fee_amount, fee_currency, fee_type, " +
                  "card_network, calculation_timestamp) VALUES " +
                  "(:#${body[authorizationId]}, " +
                  "calculate_interchange_fee(:#${body[amount]}, :#${body[mccCode]}, :#${body[cardType]}), " +
                  ":#${body[currency]}, 'INTERNATIONAL_INTERCHANGE', " +
                  ":#${body[cardNetwork]}, NOW())");


          // Sub-route: Metrics
          from("direct:payment-metrics")
              .routeId("payment-metrics")
              .to("sql:INSERT INTO payment_metrics " +
                  "(metric_date, international_payment_count, international_payment_volume, " +
                  "currency, country) VALUES " +
                  "(CURRENT_DATE, 1, :#${body[localAmount]}, :#${body[localCurrency]}, " +
                  ":#${body[merchantCountry]}) " +
                  "ON CONFLICT (metric_date, currency, country) DO UPDATE SET " +
                  "international_payment_count = payment_metrics.international_payment_count + 1, " +
                  "international_payment_volume = payment_metrics.international_payment_volume + :#${body[localAmount]}");
      }
  }


  // ============================================================================
  // 5. EXTERNAL SYSTEM NOTIFICATIONS ROUTE
  // Send to card networks, SWIFT, risk systems (all XA transacted)
  // ============================================================================

  @ApplicationScoped
  public class ExternalSystemNotificationsRoute extends RouteBuilder {

      @Override
      public void configure() throws Exception {

          from("direct:external-system-notifications")
              .routeId("external-system-notifications")
              .log("Sending to external systems")

              // All these are XA transacted (same transaction as main flow)
              .multicast()
                  .to("jms:queue:card-network-interchange?transacted=true")
                  .to("jms:queue:swift-payment-instructions?transacted=true")
                  .to("jms:queue:fraud-monitoring-realtime?transacted=true")
                  .to("jms:queue:aml-ongoing-monitoring?transacted=true")
                  .to("jms:queue:risk-aggregation?transacted=true")
                  .to("jms:queue:transaction-analytics?transacted=true")
              .end()

              // Send approval to merchant
              .to("direct:send-approval-response");
      }
  }


  // ============================================================================
  // 6. RESPONSE ROUTES
  // ============================================================================

  @ApplicationScoped
  public class ResponseRoute extends RouteBuilder {

      @Override
      public void configure() throws Exception {

          from("direct:send-approval-response")
              .routeId("send-approval-response")
              .setHeader("authorizationStatus", constant("APPROVED"))
              .setHeader("approvalCode", simple("${body[approvalCode]}"))
              .to("jms:queue:merchant-authorization-responses?transacted=true");

          from("direct:send-decline-response")
              .routeId("send-decline-response")
              .setHeader("authorizationStatus", constant("DECLINED"))
              .to("jms:queue:merchant-authorization-responses?transacted=true");
      }
  }


  // ============================================================================
  // 7. CUSTOMER NOTIFICATIONS ROUTE (Async, separate transaction)
  // Runs in background, doesn't block authorization
  // ============================================================================

  @ApplicationScoped
  public class CustomerNotificationRoute extends RouteBuilder {

      @Override
      public void configure() throws Exception {

          from("jms:queue:customer-notifications")
              .routeId("customer-notifications")
              .log("Sending customer notifications for ${body[authorizationId]}")

              // These are in a SEPARATE transaction (not XA with authorization)
              .multicast()
                  .to("jms:queue:customer-sms-notifications")
                  .to("jms:queue:customer-email-notifications")
                  .to("jms:queue:mobile-app-push-notifications")
              .end();
      }
  }

  ---
  Key Architectural Benefits

  1. Separation of Concerns

  - Each route has a single, clear responsibility
  - AML screening route can be reused for wire transfers, ACH, etc.
  - Card authorization route works for domestic and international

  2. Transaction Propagation

  // Main route starts XA transaction
  from("jms:queue:...?transacted=true")
      .transacted() // XA starts

      // These propagate the same XA transaction
      .to("direct:aml-screening")        // Joins XA
      .to("direct:card-authorization")   // Joins XA
      .to("direct:international-payment") // Joins XA

      // This runs in SEPARATE transaction (async)
      .wireTap("jms:queue:customer-notifications")

  3. Testability

  // Unit test AML screening independently
  @Test
  public void testAMLSanctionsBlock() {
      template.sendBody("direct:aml-screening", createSanctionedTransaction());
      // Assert exception thrown
  }

  // Unit test card authorization independently
  @Test
  public void testInsufficientCredit() {
      template.sendBody("direct:card-authorization", createHighAmountTransaction());
      // Assert exception thrown
  }

  4. Reusability

  // Domestic card transaction (reuses same routes)
  from("jms:queue:domestic-card-authorizations?transacted=true")
      .to("direct:aml-screening")        // Same AML route
      .to("direct:card-authorization")   // Same card route
      // Skip international payment
      .to("direct:send-approval-response");

  // Wire transfer (reuses AML and payment routes)
  from("jms:queue:wire-transfers?transacted=true")
      .to("direct:aml-screening")        // Same AML route
      .to("direct:international-payment") // Same payment route
      .to("jms:queue:wire-confirmations?transacted=true");

  5. Maintainability

  - Each route is ~50-100 lines instead of 300+
  - Easy to find and fix bugs in specific components
  - Clear boundaries for code ownership

  6. Performance Tuning

  # Can tune thread pools per route
  camel.threadpool.pool-size=10
  camel.threadpool.max-pool-size=50

  # Can add caching to specific routes
  # e.g., cache sanctions list lookups in AML route

  ---
  XA Transaction Boundary Visualization

  ┌─────────────────────────────────────────────────────────┐
  │ XA Transaction (Atomic Unit)                            │
  ├─────────────────────────────────────────────────────────┤
  │                                                         │
  │  JMS: Consume from queue                               │
  │  ↓                                                      │
  │  Route: direct:aml-screening                           │
  │    ├─ SQL: Insert audit log                            │
  │    ├─ SQL: Update velocity                             │
  │    ├─ SQL: Check sanctions                             │
  │    └─ SQL: Calculate risk score                        │
  │  ↓                                                      │
  │  Route: direct:card-authorization                      │
  │    ├─ SQL: Check available credit                      │
  │    ├─ SQL: Create authorization hold                   │
  │    └─ SQL: Fraud scoring                               │
  │  ↓                                                      │
  │  Route: direct:international-payment                   │
  │    ├─ SQL: Record payment                              │
  │    ├─ SQL: Reserve nostro funds                        │
  │    └─ SQL: Record FX conversion                        │
  │  ↓                                                      │
  │  Route: direct:external-system-notifications           │
  │    ├─ JMS: Card network (transacted=true)              │
  │    ├─ JMS: SWIFT (transacted=true)                     │
  │    └─ JMS: Risk system (transacted=true)               │
  │                                                         │
  │  COMMIT (if success) or ROLLBACK (if failure)          │
  └─────────────────────────────────────────────────────────┘

  ┌─────────────────────────────────────────────────────────┐
  │ Separate Transaction (Async, non-blocking)              │
  ├─────────────────────────────────────────────────────────┤
  │  JMS: customer-notifications queue                      │
  │    ├─ JMS: Send SMS                                     │
  │    ├─ JMS: Send email                                   │
  │    └─ JMS: Push notification                            │
  └─────────────────────────────────────────────────────────┘

  ---
  Summary

  Single Route:
  - ❌ 300+ lines, hard to maintain
  - ❌ Can't reuse logic
  - ❌ Hard to test
  - ❌ Violates Single Responsibility Principle

  Multiple Routes:
  - ✅ ~50-100 lines per route
  - ✅ Reusable components (AML for wire transfers, cards, ACH)
  - ✅ Easy unit testing
  - ✅ Clear separation of concerns
  - ✅ Same XA transaction guarantees via propagation
  - ✅ Better error handling
  - ✅ Easier to optimize individual components

  The XA transaction still covers everything atomically, but the code is much more maintainable and professional.