Integrated Use Case: International Credit Card Payment with Real-Time Settlement & AML Screening

  Business Scenario

  "Cross-Border Credit Card Transaction Processing"

  A customer uses their US-issued credit card to make a purchase at a merchant in Europe. The transaction requires:
  1. Credit card authorization (Use Case #4)
  2. Cross-border payment settlement to merchant's bank (Use Case #1)
  3. Real-time AML/sanctions screening (Use Case #6)

  All three must happen atomically - if AML flags it, the card authorization fails AND the cross-border payment doesn't initiate.

  ---
  Technical Implementation

  @ApplicationScoped
  public class InternationalCardTransactionRoute extends RouteBuilder {

      @Override
      public void configure() throws Exception {

          // Main route: International card transaction processing
          from("jms:queue:international-card-authorizations?transacted=true")
              .routeId("international-card-xa-transaction")
              .log("Processing international card transaction ${body[authorizationId]}")

              // ========================================================================
              // PHASE 1: AML/SANCTIONS SCREENING (Use Case #6)
              // Must happen FIRST - if blocked, entire transaction fails
              // ========================================================================

              // Record transaction in AML audit log (immutable, regulatory requirement)
              .to("sql:INSERT INTO aml_transaction_log " +
                  "(transaction_id, card_number, customer_id, merchant_id, merchant_country, " +
                  "amount, currency, local_amount, local_currency, exchange_rate, " +
                  "merchant_category, timestamp) VALUES " +
                  "(:#${body[authorizationId]}, :#${body[cardNumber]}, :#${body[customerId]}, " +
                  ":#${body[merchantId]}, :#${body[merchantCountry]}, " +
                  ":#${body[amount]}, :#${body[currency]}, :#${body[localAmount]}, " +
                  ":#${body[localCurrency]}, :#${body[exchangeRate]}, " +
                  ":#${body[merchantCategory]}, NOW())")

              // Update customer transaction velocity (24h, 7d, 30d rolling windows)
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
                  "last_updated = NOW()")

              // Check OFAC sanctions list for merchant country
              .to("sql:SELECT is_sanctioned, risk_level FROM country_sanctions " +
                  "WHERE country_code = :#${body[merchantCountry]}")
              .choice()
                  .when(simple("${body[is_sanctioned]} == true"))
                      // Log sanctions hit
                      .to("sql:INSERT INTO sanctions_alerts " +
                          "(transaction_id, alert_type, alert_details, timestamp) VALUES " +
                          "(:#${body[authorizationId]}, 'SANCTIONED_COUNTRY', " +
                          "'Transaction to sanctioned country: ' || :#${body[merchantCountry]}, NOW())")
                      // Block transaction immediately
                      .throwException(new SanctionsViolationException(
                          "Transaction blocked: Sanctioned country"))
              .end()

              // Check merchant against OFAC SDN (Specially Designated Nationals) list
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
              .end()

              // Calculate AML risk score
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

              // High risk transactions require additional processing
              .choice()
                  .when(simple("${body[total_risk_score]} > 80"))
                      // Create SAR (Suspicious Activity Report) case
                      .to("sql:INSERT INTO suspicious_activity_reports " +
                          "(transaction_id, customer_id, risk_score, risk_factors, " +
                          "merchant_country, amount, status, filed_date, assigned_analyst) VALUES " +
                          "(:#${body[authorizationId]}, :#${body[customerId]}, " +
                          ":#${body[total_risk_score]}, :#${body[risk_factors]}, " +
                          ":#${body[merchantCountry]}, :#${body[amount]}, " +
                          "'UNDER_REVIEW', NOW(), 'COMPLIANCE_TEAM')")

                      // Queue for compliance review
                      .to("jms:queue:compliance-high-risk-review?transacted=true")

                      // Very high risk: block immediately
                      .choice()
                          .when(simple("${body[total_risk_score]} > 95"))
                              .throwException(new AMLBlockedException(
                                  "Transaction blocked: High AML risk score"))
                      .end()
              .end()

              // CTR (Currency Transaction Report) for large amounts (>$10,000 equivalent)
              .choice()
                  .when(simple("${body[amount]} > 10000"))
                      .to("sql:INSERT INTO ctr_reports " +
                          "(transaction_id, customer_id, amount, currency, " +
                          "transaction_type, filing_status, created_date) VALUES " +
                          "(:#${body[authorizationId]}, :#${body[customerId]}, " +
                          ":#${body[amount]}, :#${body[currency]}, 'INTERNATIONAL_CARD', " +
                          "'PENDING', NOW())")
                      .to("jms:queue:ctr-filing?transacted=true")
              .end()

              .log("AML screening passed for ${body[authorizationId]}")

              // ========================================================================
              // PHASE 2: CREDIT CARD AUTHORIZATION (Use Case #4)
              // Only proceeds if AML screening passed
              // ========================================================================

              // Lock customer's card account
              .to("sql:SELECT credit_limit, current_balance, available_credit, " +
                  "pending_authorizations, card_status, fraud_hold FROM credit_cards " +
                  "WHERE card_number = :#${body[cardNumber]} FOR UPDATE")

              // Check card status
              .choice()
                  .when(simple("${body[card_status]} != 'ACTIVE'"))
                      .throwException(new CardInactiveException("Card not active"))
                  .when(simple("${body[fraud_hold]} == true"))
                      .throwException(new FraudHoldException("Card on fraud hold"))
              .end()

              // Check available credit (including pending authorizations)
              .choice()
                  .when(simple("${body[available_credit]} < ${body[amount]}"))
                      // Log decline reason
                      .to("sql:INSERT INTO authorization_declines " +
                          "(authorization_id, card_number, decline_reason, timestamp) VALUES " +
                          "(:#${body[authorizationId]}, :#${body[cardNumber]}, " +
                          "'INSUFFICIENT_CREDIT', NOW())")
                      .throwException(new InsufficientCreditException(
                          "Insufficient credit available"))
              .end()

              // Create authorization hold on available credit
              .to("sql:UPDATE credit_cards SET " +
                  "available_credit = available_credit - :#${body[amount]}, " +
                  "pending_authorizations = pending_authorizations + :#${body[amount]}, " +
                  "last_transaction_date = NOW(), " +
                  "last_transaction_country = :#${body[merchantCountry]} " +
                  "WHERE card_number = :#${body[cardNumber]}")

              // Record authorization in transaction log
              .to("sql:INSERT INTO card_transactions " +
                  "(authorization_id, card_number, customer_id, merchant_id, merchant_name, " +
                  "merchant_country, amount, currency, local_amount, local_currency, " +
                  "exchange_rate, authorization_date, status, mcc_code, pos_entry_mode, " +
                  "is_international) VALUES " +
                  "(:#${body[authorizationId]}, :#${body[cardNumber]}, :#${body[customerId]}, " +
                  ":#${body[merchantId]}, :#${body[merchantName]}, :#${body[merchantCountry]}, " +
                  ":#${body[amount]}, :#${body[currency]}, :#${body[localAmount]}, " +
                  ":#${body[localCurrency]}, :#${body[exchangeRate]}, NOW(), 'AUTHORIZED', " +
                  ":#${body[mccCode]}, :#${body[posEntryMode]}, true)")

              // Fraud scoring for card transaction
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

              // Check fraud threshold
              .choice()
                  .when(simple("${body[total_fraud_score]} > 75"))
                      // High fraud risk - decline and rollback authorization
                      .to("sql:INSERT INTO fraud_alerts " +
                          "(authorization_id, fraud_score, alert_timestamp, status) VALUES " +
                          "(:#${body[authorizationId]}, :#${body[total_fraud_score]}, NOW(), 'BLOCKED')")
                      .throwException(new FraudDetectedException(
                          "Transaction blocked: High fraud score"))
              .end()

              // Calculate and reserve rewards points (pending settlement)
              .to("sql:INSERT INTO rewards_pending " +
                  "(authorization_id, card_number, points_amount, calculation_timestamp) VALUES " +
                  "(:#${body[authorizationId]}, :#${body[cardNumber]}, " +
                  "(:#${body[amount]} * get_rewards_rate(:#${body[cardNumber]}, :#${body[mccCode]})), NOW())")

              .log("Card authorization approved for ${body[authorizationId]}")

              // ========================================================================
              // PHASE 3: CROSS-BORDER PAYMENT INITIATION (Use Case #1)
              // Initiate payment to merchant's acquiring bank
              // ========================================================================

              // Record outgoing international payment instruction
              .to("sql:INSERT INTO international_payments " +
                  "(payment_id, authorization_id, from_bank_routing, to_bank_swift, " +
                  "to_bank_country, amount, currency, local_amount, local_currency, " +
                  "exchange_rate, payment_type, status, instruction_date, value_date) VALUES " +
                  "(:#${body[paymentId]}, :#${body[authorizationId]}, " +
                  ":#${body[issuingBankRouting]}, :#${body[acquiringBankSwift]}, " +
                  ":#${body[merchantCountry]}, :#${body[amount]}, :#${body[currency]}, " +
                  ":#${body[localAmount]}, :#${body[localCurrency]}, :#${body[exchangeRate]}, " +
                  "'CARD_SETTLEMENT', 'INITIATED', NOW(), CURRENT_DATE + INTERVAL '2 days')")

              // Reserve funds in nostro account (bank's account at correspondent bank)
              .to("sql:UPDATE nostro_accounts SET " +
                  "available_balance = available_balance - :#${body[localAmount]}, " +
                  "pending_settlements = pending_settlements + :#${body[localAmount]}, " +
                  "last_transaction_date = NOW() " +
                  "WHERE currency = :#${body[localCurrency]} " +
                  "AND correspondent_bank = :#${body[correspondentBank]}")

              // Record FX conversion if currencies differ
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

                      // Update bank's FX position
                      .to("sql:INSERT INTO fx_positions " +
                          "(currency, long_position, short_position, position_date) VALUES " +
                          "(:#${body[localCurrency]}, :#${body[localAmount]}, 0, CURRENT_DATE), " +
                          "(:#${body[currency]}, 0, :#${body[amount]}, CURRENT_DATE) " +
                          "ON CONFLICT (currency, position_date) DO UPDATE SET " +
                          "long_position = fx_positions.long_position + EXCLUDED.long_position, " +
                          "short_position = fx_positions.short_position + EXCLUDED.short_position")
              .end()

              // Record interchange fee (bank's revenue from card network)
              .to("sql:INSERT INTO interchange_fees " +
                  "(authorization_id, fee_amount, fee_currency, fee_type, " +
                  "card_network, calculation_timestamp) VALUES " +
                  "(:#${body[authorizationId]}, " +
                  "calculate_interchange_fee(:#${body[amount]}, :#${body[mccCode]}, :#${body[cardType]}), " +
                  ":#${body[currency]}, 'INTERNATIONAL_INTERCHANGE', " +
                  ":#${body[cardNetwork]}, NOW())")

              // Update bank's payment processing metrics
              .to("sql:INSERT INTO payment_metrics " +
                  "(metric_date, international_payment_count, international_payment_volume, " +
                  "currency, country) VALUES " +
                  "(CURRENT_DATE, 1, :#${body[localAmount]}, :#${body[localCurrency]}, " +
                  ":#${body[merchantCountry]}) " +
                  "ON CONFLICT (metric_date, currency, country) DO UPDATE SET " +
                  "international_payment_count = payment_metrics.international_payment_count + 1, " +
                  "international_payment_volume = payment_metrics.international_payment_volume + :#${body[localAmount]}")

              .log("International payment initiated for ${body[paymentId]}")

              // ========================================================================
              // CROSS-CUTTING: Send to external systems (all transactional)
              // ========================================================================

              // Send to card network (Visa/Mastercard) for authorization
              .setHeader("cardNetwork.authorizationId", simple("${body[authorizationId]}"))
              .setHeader("cardNetwork.approvalCode", simple("${body[approvalCode]}"))
              .to("jms:queue:card-network-interchange?transacted=true")

              // Send to SWIFT network for cross-border payment
              .to("jms:queue:swift-payment-instructions?transacted=true")

              // Send to real-time fraud monitoring system
              .to("jms:queue:fraud-monitoring-realtime?transacted=true")

              // Send to AML transaction monitoring system
              .to("jms:queue:aml-ongoing-monitoring?transacted=true")

              // Send to risk management (credit exposure, FX exposure)
              .to("jms:queue:risk-aggregation?transacted=true")

              // Send authorization response to merchant (via acquirer)
              .setHeader("authorizationStatus", constant("APPROVED"))
              .setHeader("approvalCode", simple("${body[approvalCode]}"))
              .to("jms:queue:merchant-authorization-responses?transacted=true")

              // Send notification to customer (SMS/Email)
              .multicast()
                  .to("jms:queue:customer-sms-notifications?transacted=true")
                  .to("jms:queue:customer-email-notifications?transacted=true")
              .end()

              // Send to analytics/reporting
              .to("jms:queue:transaction-analytics?transacted=true")

              .log("International card transaction ${body[authorizationId]} completed successfully");


          // ========================================================================
          // ERROR HANDLING: Global rollback if any component fails
          // ========================================================================

          onException(SanctionsViolationException.class)
              .handled(true)
              .markRollbackOnly() // Rollback entire XA transaction
              .log(LoggingLevel.ERROR, "SANCTIONS VIOLATION: ${exception.message}")
              .to("sql:INSERT INTO blocked_transactions " +
                  "(transaction_id, block_reason, block_timestamp) VALUES " +
                  "(:#${body[authorizationId]}, 'SANCTIONS_VIOLATION', NOW())")
              .to("jms:queue:compliance-urgent-alerts?transacted=true")
              .setHeader("authorizationStatus", constant("DECLINED"))
              .setHeader("declineReason", constant("SANCTIONS_VIOLATION"))
              .to("jms:queue:merchant-authorization-responses?transacted=true");

          onException(AMLBlockedException.class)
              .handled(true)
              .markRollbackOnly()
              .log(LoggingLevel.ERROR, "AML BLOCK: ${exception.message}")
              .to("jms:queue:compliance-urgent-alerts?transacted=true")
              .setHeader("authorizationStatus", constant("DECLINED"))
              .setHeader("declineReason", constant("AML_BLOCK"))
              .to("jms:queue:merchant-authorization-responses?transacted=true");

          onException(InsufficientCreditException.class)
              .handled(true)
              .markRollbackOnly()
              .log(LoggingLevel.WARN, "DECLINED: Insufficient credit")
              .setHeader("authorizationStatus", constant("DECLINED"))
              .setHeader("declineReason", constant("INSUFFICIENT_CREDIT"))
              .to("jms:queue:merchant-authorization-responses?transacted=true");

          onException(FraudDetectedException.class)
              .handled(true)
              .markRollbackOnly()
              .log(LoggingLevel.ERROR, "FRAUD DETECTED: ${exception.message}")
              .to("jms:queue:fraud-urgent-alerts?transacted=true")
              .setHeader("authorizationStatus", constant("DECLINED"))
              .setHeader("declineReason", constant("FRAUD_SUSPECTED"))
              .to("jms:queue:merchant-authorization-responses?transacted=true");

          onException(Exception.class)
              .handled(true)
              .markRollbackOnly()
              .log(LoggingLevel.ERROR, "SYSTEM ERROR: ${exception.message}")
              .setHeader("authorizationStatus", constant("DECLINED"))
              .setHeader("declineReason", constant("SYSTEM_ERROR"))
              .to("jms:queue:merchant-authorization-responses?transacted=true");
      }
  }

  ---
  Configuration (Camel Quarkus)

  # XA DataSource Configuration
  quarkus.datasource.db-kind=postgresql
  quarkus.datasource.username=cardprocessor
  quarkus.datasource.password=secure_password
  quarkus.datasource.jdbc.url=jdbc:postgresql://localhost:5432/card_processing
  quarkus.datasource.jdbc.transactions=xa
  quarkus.datasource.jdbc.max-size=50

  # Artemis JMS (XA enabled)
  quarkus.artemis.url=tcp://localhost:61616
  quarkus.artemis.username=admin
  quarkus.artemis.password=admin

  # Transaction timeout (international payments may take longer)
  quarkus.transaction-manager.default-transaction-timeout=600s

  # Application settings
  app.aml.high-risk-threshold=80
  app.aml.block-threshold=95
  app.fraud.block-threshold=75
  app.ctr.reporting-threshold=10000

  ---
  Database Schema

  -- AML Transaction Log (immutable audit trail)
  CREATE TABLE aml_transaction_log (
      transaction_id VARCHAR(50) PRIMARY KEY,
      card_number VARCHAR(20),
      customer_id VARCHAR(50),
      merchant_id VARCHAR(50),
      merchant_country VARCHAR(3),
      amount DECIMAL(15,2),
      currency VARCHAR(3),
      local_amount DECIMAL(15,2),
      local_currency VARCHAR(3),
      exchange_rate DECIMAL(10,6),
      merchant_category VARCHAR(10),
      timestamp TIMESTAMP NOT NULL
  );

  -- Customer velocity tracking
  CREATE TABLE customer_velocity (
      customer_id VARCHAR(50) PRIMARY KEY,
      window_24h_count INTEGER DEFAULT 0,
      window_24h_amount DECIMAL(15,2) DEFAULT 0,
      window_7d_count INTEGER DEFAULT 0,
      window_7d_amount DECIMAL(15,2) DEFAULT 0,
      window_30d_count INTEGER DEFAULT 0,
      window_30d_amount DECIMAL(15,2) DEFAULT 0,
      international_24h_count INTEGER DEFAULT 0,
      last_updated TIMESTAMP
  );

  -- Credit card accounts
  CREATE TABLE credit_cards (
      card_number VARCHAR(20) PRIMARY KEY,
      customer_id VARCHAR(50),
      credit_limit DECIMAL(15,2),
      current_balance DECIMAL(15,2),
      available_credit DECIMAL(15,2),
      pending_authorizations DECIMAL(15,2),
      card_status VARCHAR(20),
      fraud_hold BOOLEAN DEFAULT false,
      last_transaction_date TIMESTAMP,
      last_transaction_country VARCHAR(3)
  );

  -- Card transactions
  CREATE TABLE card_transactions (
      authorization_id VARCHAR(50) PRIMARY KEY,
      card_number VARCHAR(20),
      customer_id VARCHAR(50),
      merchant_id VARCHAR(50),
      merchant_name VARCHAR(200),
      merchant_country VARCHAR(3),
      amount DECIMAL(15,2),
      currency VARCHAR(3),
      local_amount DECIMAL(15,2),
      local_currency VARCHAR(3),
      exchange_rate DECIMAL(10,6),
      authorization_date TIMESTAMP,
      settlement_date DATE,
      status VARCHAR(20),
      mcc_code VARCHAR(10),
      pos_entry_mode VARCHAR(20),
      is_international BOOLEAN
  );

  -- International payments
  CREATE TABLE international_payments (
      payment_id VARCHAR(50) PRIMARY KEY,
      authorization_id VARCHAR(50),
      from_bank_routing VARCHAR(20),
      to_bank_swift VARCHAR(20),
      to_bank_country VARCHAR(3),
      amount DECIMAL(15,2),
      currency VARCHAR(3),
      local_amount DECIMAL(15,2),
      local_currency VARCHAR(3),
      exchange_rate DECIMAL(10,6),
      payment_type VARCHAR(30),
      status VARCHAR(20),
      instruction_date TIMESTAMP,
      value_date DATE
  );

  -- Nostro accounts (bank's foreign currency accounts)
  CREATE TABLE nostro_accounts (
      account_id VARCHAR(50) PRIMARY KEY,
      currency VARCHAR(3),
      correspondent_bank VARCHAR(20),
      available_balance DECIMAL(15,2),
      pending_settlements DECIMAL(15,2),
      last_transaction_date TIMESTAMP
  );

  -- AML risk scores
  CREATE TABLE aml_risk_scores (
      transaction_id VARCHAR(50) PRIMARY KEY,
      velocity_score INTEGER,
      country_risk_score INTEGER,
      amount_score INTEGER,
      merchant_category_score INTEGER,
      total_risk_score INTEGER,
      risk_factors TEXT,
      calculation_timestamp TIMESTAMP
  );

  -- Suspicious Activity Reports
  CREATE TABLE suspicious_activity_reports (
      sar_id SERIAL PRIMARY KEY,
      transaction_id VARCHAR(50),
      customer_id VARCHAR(50),
      risk_score INTEGER,
      risk_factors TEXT,
      merchant_country VARCHAR(3),
      amount DECIMAL(15,2),
      status VARCHAR(30),
      filed_date DATE,
      assigned_analyst VARCHAR(50)
  );

  ---
  Why XA Transaction is Critical Here

  If ANY step fails, EVERYTHING rolls back:

  1. AML blocks transaction → Card not authorized, payment not initiated
  2. Card authorization fails (insufficient credit) → AML screening wasted but payment not sent
  3. Cross-border payment fails → Card authorization reversed, customer not charged
  4. SWIFT message fails → Card authorization reversed, AML screening recorded but no payment
  5. Database failure → Nothing committed anywhere

  Real-World Impact:

  - Customer charged but merchant not paid ❌ (Prevented by XA)
  - Sanctioned transaction processed ❌ (Prevented by XA)
  - Payment sent but no audit trail ❌ (Prevented by XA)
  - Partial fraud data recorded ❌ (Prevented by XA)

  Regulatory Compliance:
  - OFAC - Sanctions screening must block the entire transaction
  - PCI-DSS - Card authorization must be fully audited
  - BSA/AML - No transaction can bypass AML monitoring
  - SWIFT - Payment instructions must match authorizations

  This is exactly why financial institutions use XA transactions - the cost of inconsistency is massive fines, customer lawsuits, and regulatory sanctions.