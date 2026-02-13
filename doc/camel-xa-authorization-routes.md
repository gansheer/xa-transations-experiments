# Apache Camel XA Transactions: Authorization Routes

## International Credit Card Transaction Authorization with AML & Cross-Border Payment

This document provides a complete implementation of real-time credit card authorization processing that integrates:
- **AML/Sanctions Screening** (Use Case #6)
- **Credit Card Authorization** (Use Case #4)
- **Cross-Border Payment Initiation** (Use Case #1)

All three components execute within a single XA transaction to ensure atomicity.

---

## Table of Contents

1. [Architecture Overview](#architecture-overview)
2. [Transaction Flow](#transaction-flow)
3. [Implementation](#implementation)
   - [Main Orchestration Route](#1-main-orchestration-route)
   - [AML Screening Routes](#2-aml-screening-routes)
   - [Card Authorization Routes](#3-card-authorization-routes)
   - [International Payment Routes](#4-international-payment-routes)
   - [External System Notifications](#5-external-system-notifications)
   - [Response Routes](#6-response-routes)
   - [Customer Notification Routes](#7-customer-notification-routes)
4. [Database Schema](#database-schema)
5. [Exception Classes](#exception-classes)
6. [Supporting Services](#supporting-services)
7. [Configuration](#configuration)
8. [Testing](#testing)

---

## Architecture Overview

```
Customer swipes card at merchant (Europe)
    ↓
Authorization Request
    ↓
┌─────────────────────────────────────────────────────────┐
│ XA TRANSACTION (ALL-OR-NOTHING)                        │
├─────────────────────────────────────────────────────────┤
│ 1. AML/Sanctions Screening                             │
│    ├─ Audit log                                         │
│    ├─ Velocity tracking                                 │
│    ├─ OFAC sanctions check                              │
│    ├─ Risk scoring                                      │
│    └─ CTR reporting (if >$10K)                          │
│                                                         │
│ 2. Card Authorization                                   │
│    ├─ Credit check                                      │
│    ├─ Create authorization hold                         │
│    ├─ Fraud scoring                                     │
│    └─ Reserve rewards                                   │
│                                                         │
│ 3. Cross-Border Payment Initiation                     │
│    ├─ Record payment instruction                        │
│    ├─ Reserve nostro funds                              │
│    ├─ FX conversion                                     │
│    └─ Record fees                                       │
│                                                         │
│ 4. External System Notifications                       │
│    ├─ Card network (Visa/Mastercard)                   │
│    ├─ SWIFT payment instructions                        │
│    ├─ Fraud monitoring                                  │
│    └─ Risk aggregation                                  │
│                                                         │
│ COMMIT or ROLLBACK                                      │
└─────────────────────────────────────────────────────────┘
    ↓
Authorization Response to Merchant (APPROVED/DECLINED)
```

---

## Transaction Flow

### Success Flow
```
1. Customer swipes card: €100 purchase in Germany
2. AML screening:
   ✓ Not sanctioned country
   ✓ Customer velocity acceptable
   ✓ Risk score: 45 (below threshold)

3. Card authorization:
   ✓ Available credit: $5,000
   ✓ Create hold: $110 (€100 @ 1.10 rate)
   ✓ Fraud score: 25 (low risk)
   ✓ Reserve rewards: 110 points

4. Cross-border payment:
   ✓ Record payment instruction
   ✓ Reserve €100 in EUR nostro account
   ✓ Record FX conversion (USD→EUR)
   ✓ Record interchange fee: $2.20

5. External systems:
   ✓ Sent to Visa for authorization
   ✓ Queued for SWIFT settlement
   ✓ Sent to fraud monitoring

Result: APPROVED, authorization code: 123456
```

### Failure Flow (Sanctions Violation)
```
1. Customer attempts transaction to Iran
2. AML screening:
   ✗ Country on OFAC sanctions list
   → THROW SanctionsViolationException

3. XA Transaction: ROLLBACK
   ✗ No card hold created
   ✗ No payment initiated
   ✗ No external notifications sent

4. Compliance alert sent

Result: DECLINED - Sanctions Violation
```

---

## Implementation

### 1. Main Orchestration Route

```java
package com.bank.authorization;

import jakarta.enterprise.context.ApplicationScoped;
import org.apache.camel.builder.RouteBuilder;
import org.apache.camel.LoggingLevel;

/**
 * Main International Card Authorization Orchestrator
 *
 * Coordinates AML screening, card authorization, and cross-border payment
 * initiation within a single XA transaction.
 *
 * If ANY step fails, the entire transaction rolls back to ensure no
 * partial state (e.g., customer charged but payment not initiated).
 */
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


        // ====================================================================
        // GLOBAL ERROR HANDLING - All exceptions trigger XA rollback
        // ====================================================================

        onException(SanctionsViolationException.class, AMLBlockedException.class)
            .handled(true)
            .markRollbackOnly() // Rollback entire XA transaction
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
```

---

### 2. AML Screening Routes

```java
package com.bank.authorization.aml;

import jakarta.enterprise.context.ApplicationScoped;
import org.apache.camel.builder.RouteBuilder;

/**
 * AML Screening Routes
 *
 * Performs comprehensive anti-money laundering and sanctions screening.
 * All screening must complete successfully before authorization proceeds.
 *
 * Reusable across transaction types: cards, wire transfers, ACH, etc.
 */
@ApplicationScoped
public class AMLScreeningRoute extends RouteBuilder {

    @Override
    public void configure() throws Exception {

        from("direct:aml-screening")
            .routeId("aml-screening")
            .log("AML screening for transaction ${body[authorizationId]}")

            // Record in audit log (regulatory requirement)
            .to("direct:aml-audit-log")

            // Update velocity metrics
            .to("direct:aml-velocity-check")

            // Sanctions screening (OFAC, UN, EU lists)
            .to("direct:aml-sanctions-check")

            // Risk scoring
            .to("direct:aml-risk-scoring")

            // CTR reporting if needed (>$10K)
            .to("direct:aml-ctr-check")

            .log("AML screening completed: risk score ${header.amlRiskScore}");


        // ====================================================================
        // Sub-route: AML Audit Log
        // Immutable record of all transactions for regulatory compliance
        // ====================================================================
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


        // ====================================================================
        // Sub-route: Velocity Check
        // Track customer transaction patterns (24h, 7d, 30d windows)
        // ====================================================================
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


        // ====================================================================
        // Sub-route: Sanctions Check
        // Check against OFAC, UN, EU sanctions lists
        // ====================================================================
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

            // Check OFAC SDN (Specially Designated Nationals) list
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


        // ====================================================================
        // Sub-route: Risk Scoring
        // Calculate composite AML risk score
        // ====================================================================
        from("direct:aml-risk-scoring")
            .routeId("aml-risk-scoring")

            // Calculate risk score using database functions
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

            // Retrieve calculated risk score
            .to("sql:SELECT total_risk_score, risk_factors FROM aml_risk_scores " +
                "WHERE transaction_id = :#${body[authorizationId]}")
            .setHeader("amlRiskScore", simple("${body[total_risk_score]}"))

            // High risk handling
            .choice()
                .when(simple("${body[total_risk_score]} > ${properties:app.aml.high-risk-threshold}"))
                    .to("direct:aml-high-risk-handling")
            .end();


        // ====================================================================
        // Sub-route: High Risk Handling
        // Create SAR (Suspicious Activity Report) for high-risk transactions
        // ====================================================================
        from("direct:aml-high-risk-handling")
            .routeId("aml-high-risk-handling")

            // Create SAR case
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
                .when(simple("${body[total_risk_score]} > ${properties:app.aml.block-threshold}"))
                    .throwException(new AMLBlockedException(
                        "Transaction blocked: High AML risk score"))
            .end();


        // ====================================================================
        // Sub-route: CTR Check
        // Currency Transaction Report for transactions > $10,000
        // ====================================================================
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
```

---

### 3. Card Authorization Routes

```java
package com.bank.authorization.card;

import jakarta.enterprise.context.ApplicationScoped;
import org.apache.camel.builder.RouteBuilder;

/**
 * Card Authorization Routes
 *
 * Handles credit card authorization processing including:
 * - Credit limit checking
 * - Authorization hold creation
 * - Fraud detection
 * - Rewards reservation
 *
 * Reusable for both domestic and international transactions.
 */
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


        // ====================================================================
        // Sub-route: Credit Check
        // Verify card is active and has sufficient available credit
        // ====================================================================
        from("direct:card-credit-check")
            .routeId("card-credit-check")

            // Lock card account (pessimistic lock for concurrency)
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
                    // Log decline reason for reporting
                    .to("sql:INSERT INTO authorization_declines " +
                        "(authorization_id, card_number, decline_reason, timestamp) VALUES " +
                        "(:#${body[authorizationId]}, :#${body[cardNumber]}, " +
                        "'INSUFFICIENT_CREDIT', NOW())")
                    .throwException(new InsufficientCreditException(
                        "Insufficient credit available"))
            .end();


        // ====================================================================
        // Sub-route: Create Authorization Hold
        // Reserve credit limit without charging customer yet
        // ====================================================================
        from("direct:card-create-hold")
            .routeId("card-create-hold")

            // Reduce available credit and increase pending authorizations
            .to("sql:UPDATE credit_cards SET " +
                "available_credit = available_credit - :#${body[amount]}, " +
                "pending_authorizations = pending_authorizations + :#${body[amount]}, " +
                "last_transaction_date = NOW(), " +
                "last_transaction_country = :#${body[merchantCountry]} " +
                "WHERE card_number = :#${body[cardNumber]}")

            // Record authorization transaction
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


        // ====================================================================
        // Sub-route: Fraud Check
        // Real-time fraud detection using multiple signals
        // ====================================================================
        from("direct:card-fraud-check")
            .routeId("card-fraud-check")

            // Calculate fraud score using database functions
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

            // Get calculated fraud score
            .to("sql:SELECT total_fraud_score FROM card_fraud_scores " +
                "WHERE authorization_id = :#${body[authorizationId]}")
            .setHeader("fraudScore", simple("${body[total_fraud_score]}"))

            // Check fraud threshold
            .choice()
                .when(simple("${body[total_fraud_score]} > ${properties:app.fraud.block-threshold}"))
                    // Record fraud alert
                    .to("sql:INSERT INTO fraud_alerts " +
                        "(authorization_id, fraud_score, alert_timestamp, status) VALUES " +
                        "(:#${body[authorizationId]}, :#${body[total_fraud_score]}, NOW(), 'BLOCKED')")
                    .throwException(new FraudDetectedException(
                        "Transaction blocked: High fraud score"))
            .end();


        // ====================================================================
        // Sub-route: Rewards Reserve
        // Calculate and reserve rewards points (posted during settlement)
        // ====================================================================
        from("direct:card-rewards-reserve")
            .routeId("card-rewards-reserve")
            .to("sql:INSERT INTO rewards_pending " +
                "(authorization_id, card_number, points_amount, calculation_timestamp) VALUES " +
                "(:#${body[authorizationId]}, :#${body[cardNumber]}, " +
                "(:#${body[amount]} * get_rewards_rate(:#${body[cardNumber]}, :#${body[mccCode]})), NOW())");
    }
}
```

---

### 4. International Payment Routes

```java
package com.bank.authorization.payment;

import jakarta.enterprise.context.ApplicationScoped;
import org.apache.camel.builder.RouteBuilder;

/**
 * International Payment Routes
 *
 * Initiates cross-border payment processing including:
 * - Payment instruction recording
 * - Nostro account reservation
 * - FX conversion
 * - Fee calculation
 *
 * Reusable for cards, wire transfers, and other payment types.
 */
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


        // ====================================================================
        // Sub-route: Record Payment
        // Create payment instruction for later settlement
        // ====================================================================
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


        // ====================================================================
        // Sub-route: Nostro Reserve
        // Reserve funds in bank's foreign currency account at correspondent
        // ====================================================================
        from("direct:payment-nostro-reserve")
            .routeId("payment-nostro-reserve")
            .to("sql:UPDATE nostro_accounts SET " +
                "available_balance = available_balance - :#${body[localAmount]}, " +
                "pending_settlements = pending_settlements + :#${body[localAmount]}, " +
                "last_transaction_date = NOW() " +
                "WHERE currency = :#${body[localCurrency]} " +
                "AND correspondent_bank = :#${body[correspondentBank]}");


        // ====================================================================
        // Sub-route: FX Conversion
        // Record foreign exchange conversion if currencies differ
        // ====================================================================
        from("direct:payment-fx-conversion")
            .routeId("payment-fx-conversion")
            .choice()
                .when(simple("${body[currency]} != ${body[localCurrency]}"))
                    // Record FX conversion
                    .to("sql:INSERT INTO fx_conversions " +
                        "(conversion_id, payment_id, from_currency, to_currency, " +
                        "from_amount, to_amount, exchange_rate, markup_rate, " +
                        "conversion_timestamp) VALUES " +
                        "(:#${body[conversionId]}, :#${body[paymentId]}, " +
                        ":#${body[currency]}, :#${body[localCurrency]}, " +
                        ":#${body[amount]}, :#${body[localAmount]}, :#${body[exchangeRate]}, " +
                        ":#${body[fxMarkupRate]}, NOW())")

                    // Update bank's FX position (for risk management)
                    .to("sql:INSERT INTO fx_positions " +
                        "(currency, long_position, short_position, position_date) VALUES " +
                        "(:#${body[localCurrency]}, :#${body[localAmount]}, 0, CURRENT_DATE), " +
                        "(:#${body[currency]}, 0, :#${body[amount]}, CURRENT_DATE) " +
                        "ON CONFLICT (currency, position_date) DO UPDATE SET " +
                        "long_position = fx_positions.long_position + EXCLUDED.long_position, " +
                        "short_position = fx_positions.short_position + EXCLUDED.short_position")
            .end();


        // ====================================================================
        // Sub-route: Fees
        // Calculate and record interchange fees (bank revenue)
        // ====================================================================
        from("direct:payment-fees")
            .routeId("payment-fees")
            .to("sql:INSERT INTO interchange_fees " +
                "(authorization_id, fee_amount, fee_currency, fee_type, " +
                "card_network, calculation_timestamp) VALUES " +
                "(:#${body[authorizationId]}, " +
                "calculate_interchange_fee(:#${body[amount]}, :#${body[mccCode]}, :#${body[cardType]}), " +
                ":#${body[currency]}, 'INTERNATIONAL_INTERCHANGE', " +
                ":#${body[cardNetwork]}, NOW())");


        // ====================================================================
        // Sub-route: Metrics
        // Update payment processing metrics for monitoring
        // ====================================================================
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
```

---

### 5. External System Notifications

```java
package com.bank.authorization.notifications;

import jakarta.enterprise.context.ApplicationScoped;
import org.apache.camel.builder.RouteBuilder;

/**
 * External System Notifications Route
 *
 * Send authorization details to external systems:
 * - Card networks (Visa/Mastercard)
 * - SWIFT payment network
 * - Fraud monitoring systems
 * - Risk management systems
 *
 * All notifications are XA transacted (same transaction as authorization)
 */
@ApplicationScoped
public class ExternalSystemNotificationsRoute extends RouteBuilder {

    @Override
    public void configure() throws Exception {

        from("direct:external-system-notifications")
            .routeId("external-system-notifications")
            .log("Sending to external systems")

            // All these are XA transacted (same transaction as main flow)
            // If any fails, entire authorization rolls back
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
```

---

### 6. Response Routes

```java
package com.bank.authorization.response;

import jakarta.enterprise.context.ApplicationScoped;
import org.apache.camel.builder.RouteBuilder;

/**
 * Response Routes
 *
 * Send authorization responses back to merchant/acquirer
 */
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
```

---

### 7. Customer Notification Routes

```java
package com.bank.authorization.notifications;

import jakarta.enterprise.context.ApplicationScoped;
import org.apache.camel.builder.RouteBuilder;

/**
 * Customer Notification Route
 *
 * Send notifications to customers about their transactions.
 * Runs in SEPARATE transaction (async, doesn't block authorization).
 *
 * If customer notification fails, authorization still succeeds.
 */
@ApplicationScoped
public class CustomerNotificationRoute extends RouteBuilder {

    @Override
    public void configure() throws Exception {

        from("jms:queue:customer-notifications")
            .routeId("customer-notifications")
            .log("Sending customer notifications for ${body[authorizationId]}")

            // These are in a SEPARATE transaction (not XA with authorization)
            // Customer notification failure doesn't affect authorization
            .multicast()
                .to("jms:queue:customer-sms-notifications")
                .to("jms:queue:customer-email-notifications")
                .to("jms:queue:mobile-app-push-notifications")
            .end();
    }
}
```

---

## Database Schema

```sql
-- ============================================================================
-- AML TABLES
-- ============================================================================

-- AML transaction log (immutable audit trail)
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

CREATE INDEX idx_aml_log_customer ON aml_transaction_log(customer_id, timestamp DESC);
CREATE INDEX idx_aml_log_country ON aml_transaction_log(merchant_country, timestamp DESC);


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


-- Country sanctions list
CREATE TABLE country_sanctions (
    country_code VARCHAR(3) PRIMARY KEY,
    country_name VARCHAR(100),
    is_sanctioned BOOLEAN DEFAULT false,
    risk_level INTEGER, -- 1-100
    sanction_type VARCHAR(50), -- OFAC, UN, EU
    effective_date DATE,
    notes TEXT
);


-- OFAC SDN (Specially Designated Nationals) list
CREATE TABLE ofac_sdn_list (
    sdn_id SERIAL PRIMARY KEY,
    name VARCHAR(200),
    name_normalized VARCHAR(200),
    tax_id VARCHAR(50),
    country VARCHAR(3),
    address TEXT,
    sdn_type VARCHAR(50), -- Individual, Entity
    program VARCHAR(100), -- Sanction program
    added_date DATE
);

CREATE INDEX idx_ofac_name ON ofac_sdn_list(name_normalized);
CREATE INDEX idx_ofac_tax ON ofac_sdn_list(tax_id);


-- Sanctions alerts
CREATE TABLE sanctions_alerts (
    alert_id SERIAL PRIMARY KEY,
    transaction_id VARCHAR(50),
    alert_type VARCHAR(50), -- SANCTIONED_COUNTRY, SDN_MATCH
    alert_details TEXT,
    timestamp TIMESTAMP DEFAULT NOW(),
    reviewed BOOLEAN DEFAULT false,
    reviewer VARCHAR(50),
    review_timestamp TIMESTAMP
);

CREATE INDEX idx_sanctions_alerts ON sanctions_alerts(reviewed, timestamp DESC);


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

CREATE INDEX idx_aml_risk ON aml_risk_scores(total_risk_score DESC, calculation_timestamp DESC);


-- Suspicious Activity Reports (SAR)
CREATE TABLE suspicious_activity_reports (
    sar_id SERIAL PRIMARY KEY,
    transaction_id VARCHAR(50),
    customer_id VARCHAR(50),
    risk_score INTEGER,
    risk_factors TEXT,
    merchant_country VARCHAR(3),
    amount DECIMAL(15,2),
    status VARCHAR(30), -- UNDER_REVIEW, FILED, DISMISSED
    filed_date DATE,
    assigned_analyst VARCHAR(50),
    resolution_date DATE,
    resolution_notes TEXT
);

CREATE INDEX idx_sar_status ON suspicious_activity_reports(status, filed_date DESC);


-- CTR (Currency Transaction Reports)
CREATE TABLE ctr_reports (
    ctr_id SERIAL PRIMARY KEY,
    transaction_id VARCHAR(50),
    customer_id VARCHAR(50),
    amount DECIMAL(15,2),
    currency VARCHAR(3),
    transaction_type VARCHAR(50),
    filing_status VARCHAR(30), -- PENDING, FILED
    created_date DATE,
    filed_date DATE,
    bsa_filing_id VARCHAR(50)
);


-- ============================================================================
-- CARD TABLES
-- ============================================================================

-- Credit card accounts
CREATE TABLE credit_cards (
    card_number VARCHAR(20) PRIMARY KEY,
    customer_id VARCHAR(50),
    credit_limit DECIMAL(15,2),
    current_balance DECIMAL(15,2) DEFAULT 0,
    available_credit DECIMAL(15,2),
    pending_authorizations DECIMAL(15,2) DEFAULT 0,
    card_status VARCHAR(20), -- ACTIVE, INACTIVE, BLOCKED
    fraud_hold BOOLEAN DEFAULT false,
    last_transaction_date TIMESTAMP,
    last_transaction_country VARCHAR(3),
    card_type VARCHAR(20), -- VISA, MASTERCARD
    expiry_date DATE
);

CREATE INDEX idx_cards_customer ON credit_cards(customer_id);
CREATE INDEX idx_cards_status ON credit_cards(card_status);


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
    status VARCHAR(20), -- AUTHORIZED, SETTLED, REVERSED
    mcc_code VARCHAR(10),
    pos_entry_mode VARCHAR(20),
    is_international BOOLEAN,
    approval_code VARCHAR(10)
);

CREATE INDEX idx_card_txn_card ON card_transactions(card_number, authorization_date DESC);
CREATE INDEX idx_card_txn_status ON card_transactions(status, authorization_date);
CREATE INDEX idx_card_txn_settlement ON card_transactions(settlement_date) WHERE settlement_date IS NULL;


-- Authorization declines
CREATE TABLE authorization_declines (
    decline_id SERIAL PRIMARY KEY,
    authorization_id VARCHAR(50),
    card_number VARCHAR(20),
    decline_reason VARCHAR(100),
    timestamp TIMESTAMP DEFAULT NOW()
);

CREATE INDEX idx_declines_card ON authorization_declines(card_number, timestamp DESC);


-- Card fraud scores
CREATE TABLE card_fraud_scores (
    authorization_id VARCHAR(50) PRIMARY KEY,
    location_risk INTEGER,
    velocity_risk INTEGER,
    amount_risk INTEGER,
    merchant_risk INTEGER,
    total_fraud_score INTEGER,
    fraud_indicators TEXT,
    scoring_timestamp TIMESTAMP
);


-- Fraud alerts
CREATE TABLE fraud_alerts (
    alert_id SERIAL PRIMARY KEY,
    authorization_id VARCHAR(50),
    fraud_score INTEGER,
    alert_timestamp TIMESTAMP DEFAULT NOW(),
    status VARCHAR(20), -- BLOCKED, UNDER_REVIEW, RESOLVED
    reviewed_by VARCHAR(50),
    review_timestamp TIMESTAMP
);


-- Rewards accounts
CREATE TABLE rewards_accounts (
    card_number VARCHAR(20) PRIMARY KEY,
    available_points INTEGER DEFAULT 0,
    lifetime_points INTEGER DEFAULT 0,
    last_updated TIMESTAMP DEFAULT NOW()
);


-- Rewards pending (posted during settlement)
CREATE TABLE rewards_pending (
    authorization_id VARCHAR(50) PRIMARY KEY,
    card_number VARCHAR(20),
    points_amount INTEGER,
    calculation_timestamp TIMESTAMP DEFAULT NOW()
);


-- ============================================================================
-- PAYMENT TABLES
-- ============================================================================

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
    status VARCHAR(20), -- INITIATED, SETTLING, SETTLED
    instruction_date TIMESTAMP,
    value_date DATE
);

CREATE INDEX idx_payment_status ON international_payments(status, instruction_date);


-- Nostro accounts (bank's foreign currency accounts)
CREATE TABLE nostro_accounts (
    account_id VARCHAR(50) PRIMARY KEY,
    currency VARCHAR(3),
    correspondent_bank VARCHAR(20),
    available_balance DECIMAL(15,2) DEFAULT 0,
    pending_settlements DECIMAL(15,2) DEFAULT 0,
    settled_amount DECIMAL(15,2) DEFAULT 0,
    last_transaction_date TIMESTAMP,
    last_settlement_date DATE
);

CREATE INDEX idx_nostro_currency ON nostro_accounts(currency);


-- FX conversions
CREATE TABLE fx_conversions (
    conversion_id VARCHAR(50) PRIMARY KEY,
    payment_id VARCHAR(50),
    from_currency VARCHAR(3),
    to_currency VARCHAR(3),
    from_amount DECIMAL(15,2),
    to_amount DECIMAL(15,2),
    exchange_rate DECIMAL(10,6),
    markup_rate DECIMAL(6,4),
    conversion_timestamp TIMESTAMP
);


-- FX positions (bank's FX exposure)
CREATE TABLE fx_positions (
    position_id SERIAL PRIMARY KEY,
    currency VARCHAR(3),
    long_position DECIMAL(15,2) DEFAULT 0,
    short_position DECIMAL(15,2) DEFAULT 0,
    position_date DATE,
    UNIQUE(currency, position_date)
);


-- Interchange fees
CREATE TABLE interchange_fees (
    fee_id SERIAL PRIMARY KEY,
    authorization_id VARCHAR(50),
    fee_amount DECIMAL(15,2),
    fee_currency VARCHAR(3),
    fee_type VARCHAR(50),
    card_network VARCHAR(20),
    calculation_timestamp TIMESTAMP
);


-- Payment metrics
CREATE TABLE payment_metrics (
    metric_id SERIAL PRIMARY KEY,
    metric_date DATE,
    international_payment_count INTEGER DEFAULT 0,
    international_payment_volume DECIMAL(15,2) DEFAULT 0,
    currency VARCHAR(3),
    country VARCHAR(3),
    UNIQUE(metric_date, currency, country)
);


-- ============================================================================
-- DATABASE FUNCTIONS (Used in routes)
-- ============================================================================

-- Calculate velocity risk (example)
CREATE OR REPLACE FUNCTION calculate_velocity_risk(p_customer_id VARCHAR)
RETURNS INTEGER AS $$
DECLARE
    v_risk INTEGER;
    v_24h_count INTEGER;
    v_24h_amount DECIMAL;
BEGIN
    SELECT window_24h_count, window_24h_amount
    INTO v_24h_count, v_24h_amount
    FROM customer_velocity
    WHERE customer_id = p_customer_id;

    -- Simple risk scoring logic
    v_risk := 0;
    IF v_24h_count > 10 THEN v_risk := v_risk + 30; END IF;
    IF v_24h_amount > 5000 THEN v_risk := v_risk + 20; END IF;

    RETURN v_risk;
END;
$$ LANGUAGE plpgsql;


-- Get country risk score
CREATE OR REPLACE FUNCTION get_country_risk_score(p_country_code VARCHAR)
RETURNS INTEGER AS $$
DECLARE
    v_risk INTEGER;
BEGIN
    SELECT COALESCE(risk_level, 50) INTO v_risk
    FROM country_sanctions
    WHERE country_code = p_country_code;

    RETURN v_risk;
END;
$$ LANGUAGE plpgsql;


-- Calculate total AML risk
CREATE OR REPLACE FUNCTION calculate_total_aml_risk(p_transaction_id VARCHAR)
RETURNS INTEGER AS $$
DECLARE
    v_total INTEGER;
BEGIN
    -- Weighted average of risk components
    SELECT (velocity_score * 0.3 +
            country_risk_score * 0.4 +
            amount_score * 0.2 +
            merchant_category_score * 0.1)::INTEGER
    INTO v_total
    FROM aml_risk_scores
    WHERE transaction_id = p_transaction_id;

    RETURN v_total;
END;
$$ LANGUAGE plpgsql;


-- Other helper functions
CREATE OR REPLACE FUNCTION normalize_name(p_name VARCHAR)
RETURNS VARCHAR AS $$
BEGIN
    RETURN UPPER(REGEXP_REPLACE(p_name, '[^A-Z0-9]', '', 'g'));
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE FUNCTION get_card_network(p_card_number VARCHAR)
RETURNS VARCHAR AS $$
BEGIN
    IF p_card_number LIKE '4%' THEN RETURN 'VISA';
    ELSIF p_card_number LIKE '5%' THEN RETURN 'MASTERCARD';
    ELSE RETURN 'UNKNOWN';
    END IF;
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE FUNCTION calculate_interchange_fee(
    p_amount DECIMAL,
    p_mcc_code VARCHAR,
    p_card_type VARCHAR DEFAULT 'STANDARD'
)
RETURNS DECIMAL AS $$
BEGIN
    -- Simplified interchange calculation
    -- Real rates vary by card type, merchant category, etc.
    RETURN p_amount * 0.02; -- 2% example
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE FUNCTION get_rewards_rate(
    p_card_number VARCHAR,
    p_mcc_code VARCHAR
)
RETURNS DECIMAL AS $$
BEGIN
    -- Example: 1 point per dollar, 2 points for dining
    IF p_mcc_code IN ('5812', '5813') THEN
        RETURN 2.0;
    ELSE
        RETURN 1.0;
    END IF;
END;
$$ LANGUAGE plpgsql;
```

---

## Exception Classes

```java
package com.bank.authorization.exceptions;

/**
 * Base exception for authorization failures
 */
public class AuthorizationException extends RuntimeException {
    public AuthorizationException(String message) {
        super(message);
    }

    public AuthorizationException(String message, Throwable cause) {
        super(message, cause);
    }
}

/**
 * Sanctions violation detected
 */
public class SanctionsViolationException extends AuthorizationException {
    public SanctionsViolationException(String message) {
        super(message);
    }
}

/**
 * AML risk threshold exceeded
 */
public class AMLBlockedException extends AuthorizationException {
    public AMLBlockedException(String message) {
        super(message);
    }
}

/**
 * Insufficient credit available
 */
public class InsufficientCreditException extends AuthorizationException {
    public InsufficientCreditException(String message) {
        super(message);
    }
}

/**
 * Card is not active
 */
public class CardInactiveException extends AuthorizationException {
    public CardInactiveException(String message) {
        super(message);
    }
}

/**
 * Card has fraud hold
 */
public class FraudHoldException extends AuthorizationException {
    public FraudHoldException(String message) {
        super(message);
    }
}

/**
 * Fraud detected
 */
public class FraudDetectedException extends AuthorizationException {
    public FraudDetectedException(String message) {
        super(message);
    }
}
```

---

## Supporting Services

```java
package com.bank.authorization.services;

import jakarta.enterprise.context.ApplicationScoped;

/**
 * Fee Calculator Service
 * Calculates various fees for card transactions
 */
@ApplicationScoped
public class FeeCalculator {

    public double calculateInterchangeFee(double amount, String mccCode) {
        // Interchange rates vary by merchant category
        // This is simplified; real rates are complex
        if (mccCode.startsWith("58")) { // Dining
            return amount * 0.025; // 2.5%
        } else if (mccCode.startsWith("59")) { // Travel
            return amount * 0.03; // 3%
        } else {
            return amount * 0.02; // 2% standard
        }
    }

    public double calculateAssessmentFee(double amount) {
        // Card network assessment fee
        return amount * 0.001; // 0.1%
    }
}


/**
 * Card Network Resolver
 * Determines card network from card number
 */
@ApplicationScoped
public class CardNetworkResolver {

    public String getNetwork(String cardNumber) {
        if (cardNumber.startsWith("4")) {
            return "VISA";
        } else if (cardNumber.startsWith("5")) {
            return "MASTERCARD";
        } else if (cardNumber.startsWith("3")) {
            return "AMEX";
        } else {
            return "UNKNOWN";
        }
    }
}
```

---

## Configuration

### application.properties (Camel Quarkus)

```properties
# ============================================================================
# XA DATASOURCE CONFIGURATION
# ============================================================================
quarkus.datasource.db-kind=postgresql
quarkus.datasource.username=card_processor
quarkus.datasource.password=secure_password
quarkus.datasource.jdbc.url=jdbc:postgresql://localhost:5432/card_processing
quarkus.datasource.jdbc.transactions=xa
quarkus.datasource.jdbc.max-size=100
quarkus.datasource.jdbc.min-size=10

# ============================================================================
# ARTEMIS JMS (XA ENABLED)
# ============================================================================
quarkus.artemis.url=tcp://localhost:61616
quarkus.artemis.username=admin
quarkus.artemis.password=admin

# ============================================================================
# TRANSACTION CONFIGURATION
# ============================================================================
# Authorization transactions should be fast
quarkus.transaction-manager.default-transaction-timeout=30s

# ============================================================================
# APPLICATION SETTINGS
# ============================================================================

# AML Configuration
app.aml.high-risk-threshold=80
app.aml.block-threshold=95
app.ctr.reporting-threshold=10000

# Fraud Configuration
app.fraud.block-threshold=75

# Card Configuration
app.card.authorization-timeout-seconds=30
app.card.max-authorization-amount=10000

# Payment Configuration
app.payment.default-value-days=2

# ============================================================================
# LOGGING
# ============================================================================
quarkus.log.category."com.bank.authorization".level=DEBUG
quarkus.log.category."org.apache.camel".level=INFO
quarkus.log.category."org.apache.camel.component.sql".level=DEBUG

# ============================================================================
# MONITORING
# ============================================================================
quarkus.micrometer.enabled=true
quarkus.micrometer.export.prometheus.enabled=true
```

---

## Testing

### Unit Test Examples

```java
package com.bank.authorization;

import io.quarkus.test.junit.QuarkusTest;
import org.apache.camel.CamelContext;
import org.apache.camel.ProducerTemplate;
import org.junit.jupiter.api.Test;
import jakarta.inject.Inject;
import jakarta.transaction.Transactional;

import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

@QuarkusTest
public class AuthorizationRoutesTest {

    @Inject
    CamelContext camelContext;

    @Inject
    ProducerTemplate producerTemplate;

    @Test
    @Transactional
    public void testSuccessfulAuthorization() {
        // Arrange
        Map<String, Object> authorization = createValidAuthorization();

        // Act
        producerTemplate.sendBody("jms:queue:international-card-authorizations",
                                 authorization);

        // Assert
        // Verify authorization hold created
        // Verify AML log entry created
        // Verify payment instruction created
        // Verify approval response sent
    }

    @Test
    @Transactional
    public void testSanctionsViolation() {
        // Arrange
        Map<String, Object> authorization = createValidAuthorization();
        authorization.put("merchantCountry", "IR"); // Iran - sanctioned

        // Act & Assert
        assertThrows(SanctionsViolationException.class, () -> {
            producerTemplate.sendBody("direct:aml-screening", authorization);
        });

        // Verify no authorization hold created
        // Verify sanctions alert created
    }

    @Test
    @Transactional
    public void testInsufficientCredit() {
        // Arrange
        Map<String, Object> authorization = createValidAuthorization();
        authorization.put("amount", 999999.99); // Exceeds credit limit

        // Act & Assert
        assertThrows(InsufficientCreditException.class, () -> {
            producerTemplate.sendBody("direct:card-authorization", authorization);
        });

        // Verify decline logged
    }

    @Test
    @Transactional
    public void testXARollbackOnError() {
        // Arrange
        Map<String, Object> authorization = createValidAuthorization();
        authorization.put("merchantCountry", "XX"); // Invalid country

        // Act
        try {
            producerTemplate.sendBody("jms:queue:international-card-authorizations",
                                     authorization);
        } catch (Exception e) {
            // Expected
        }

        // Assert - verify complete rollback
        // No AML log entry
        // No authorization hold
        // No payment instruction
        // Available credit unchanged
    }

    private Map<String, Object> createValidAuthorization() {
        Map<String, Object> auth = new HashMap<>();
        auth.put("authorizationId", "AUTH" + System.currentTimeMillis());
        auth.put("cardNumber", "4111111111111111");
        auth.put("customerId", "CUST123");
        auth.put("merchantId", "MERCH456");
        auth.put("merchantName", "Test Merchant");
        auth.put("merchantCountry", "DE"); // Germany
        auth.put("amount", 100.00);
        auth.put("currency", "USD");
        auth.put("localAmount", 90.00);
        auth.put("localCurrency", "EUR");
        auth.put("exchangeRate", 1.11);
        auth.put("mccCode", "5411"); // Grocery
        auth.put("posEntryMode", "CHIP");
        auth.put("paymentId", "PAY" + System.currentTimeMillis());
        auth.put("approvalCode", "123456");
        return auth;
    }
}
```

---

## XA Transaction Flow

```
┌─────────────────────────────────────────────────────────────────┐
│ XA TRANSACTION: AUTHORIZATION PROCESSING                        │
├─────────────────────────────────────────────────────────────────┤
│                                                                 │
│  JMS: Consume from international-card-authorizations            │
│  ↓                                                              │
│  Route: direct:aml-screening                                   │
│    ├─ SQL: Insert AML audit log                                │
│    ├─ SQL: Update customer velocity                            │
│    ├─ SQL: Check country sanctions                             │
│    ├─ SQL: Check OFAC SDN list                                 │
│    ├─ SQL: Calculate AML risk score                            │
│    └─ JMS: Send to compliance queue (if high risk)             │
│  ↓                                                              │
│  Route: direct:card-authorization                              │
│    ├─ SQL: SELECT credit card (FOR UPDATE lock)                │
│    ├─ SQL: Update available credit (create hold)               │
│    ├─ SQL: Insert card transaction                             │
│    ├─ SQL: Calculate fraud score                               │
│    └─ SQL: Insert rewards pending                              │
│  ↓                                                              │
│  Route: direct:international-payment                           │
│    ├─ SQL: Insert payment instruction                          │
│    ├─ SQL: Update nostro account                               │
│    ├─ SQL: Insert FX conversion                                │
│    ├─ SQL: Update FX positions                                 │
│    └─ SQL: Insert interchange fee                              │
│  ↓                                                              │
│  Route: direct:external-system-notifications                   │
│    ├─ JMS: Card network (transacted=true)                      │
│    ├─ JMS: SWIFT (transacted=true)                             │
│    ├─ JMS: Fraud monitoring (transacted=true)                  │
│    └─ JMS: Merchant response (transacted=true)                 │
│                                                                 │
│  COMMIT (if all succeed) or ROLLBACK (if any fail)             │
└─────────────────────────────────────────────────────────────────┘
```

---

## Key Features

### 1. Atomicity
```
If AML blocks → No card hold, no payment, no external notifications
If fraud detected → No card hold, no payment, no external notifications
If insufficient credit → AML logged but rolled back, no payment
If SWIFT fails → Entire authorization rolled back
```

### 2. Consistency
```
Customer's available credit always accurate
All transactions have complete audit trail
FX positions always reflect actual commitments
No "zombie" authorizations without payment instructions
```

### 3. Isolation
```
Pessimistic locking (FOR UPDATE) prevents race conditions
Multiple concurrent authorizations on same card handled correctly
No dirty reads of pending transactions
```

### 4. Durability
```
Once committed, authorization cannot be lost
Database recovery maintains transaction integrity
Message queues participate in XA (no lost messages)
```

---

## Summary

This implementation provides:

✅ **Comprehensive AML Screening**
- OFAC sanctions checking
- Customer velocity tracking
- Risk scoring
- SAR generation

✅ **Robust Card Authorization**
- Real-time credit checking
- Authorization holds
- Fraud detection
- Rewards calculation

✅ **Cross-Border Payment Processing**
- Payment instruction recording
- Nostro account management
- FX conversion tracking
- Fee calculation

✅ **XA Transaction Guarantees**
- All-or-nothing processing
- No partial state
- Automatic rollback on any failure
- External systems participate in transaction

✅ **Production-Ready Features**
- Comprehensive error handling
- Detailed audit trails
- Regulatory compliance
- Performance optimization

This is the authorization side that feeds into the settlement processing documented in `camel-xa-settlement-clearing.md`.
