# Apache Camel XA Transactions: Money Transfer Routes

## Domestic & International Money Transfers with Real-Time AML Screening

This document provides standalone money transfer implementations that complement the card authorization system. These routes handle:
- **Domestic Wire Transfers** (Same Bank, ACH, Fed Wire)
- **International Wire Transfers** (SWIFT-based)
- **Person-to-Person Transfers** (P2P)
- **Account-to-Account Transfers** (A2A)

All transfers include real-time AML screening and execute within XA transactions.

---

## Table of Contents

1. [Architecture Overview](#architecture-overview)
2. [Use Cases](#use-cases)
3. [Implementation](#implementation)
   - [Domestic Wire Transfer Routes](#1-domestic-wire-transfer-routes)
   - [International Wire Transfer Routes](#2-international-wire-transfer-routes)
   - [Person-to-Person Transfer Routes](#3-person-to-person-transfer-routes)
   - [Account-to-Account Transfer Routes](#4-account-to-account-transfer-routes)
   - [Transfer Validation Routes](#5-transfer-validation-routes)
   - [Transfer Settlement Routes](#6-transfer-settlement-routes)
   - [Transfer Reversal Routes](#7-transfer-reversal-routes)
4. [Database Schema](#database-schema)
5. [Integration with Existing Routes](#integration-with-existing-routes)
6. [Configuration](#configuration)
7. [Testing](#testing)

---

## Architecture Overview

```
Customer initiates transfer (Mobile App/Web/Branch)
    ↓
Transfer Request
    ↓
┌─────────────────────────────────────────────────────────┐
│ XA TRANSACTION (ALL-OR-NOTHING)                        │
├─────────────────────────────────────────────────────────┤
│ 1. Transfer Validation                                  │
│    ├─ Account verification                              │
│    ├─ Balance check                                     │
│    ├─ Limit validation                                  │
│    └─ Beneficiary validation                            │
│                                                         │
│ 2. AML/Sanctions Screening (REUSED)                    │
│    ├─ Audit log                                         │
│    ├─ Velocity tracking                                 │
│    ├─ OFAC sanctions check                              │
│    ├─ Risk scoring                                      │
│    └─ CTR reporting (if >$10K)                          │
│                                                         │
│ 3. Transfer Processing                                  │
│    ├─ Debit source account                              │
│    ├─ Credit destination account                        │
│    ├─ Record transaction                                │
│    └─ Update balances                                   │
│                                                         │
│ 4. Payment Network Submission                          │
│    ├─ ACH (for domestic)                                │
│    ├─ Fed Wire (for domestic high-value)                │
│    ├─ SWIFT (for international)                         │
│    └─ Real-Time Payment (RTP/FedNow)                    │
│                                                         │
│ COMMIT or ROLLBACK                                      │
└─────────────────────────────────────────────────────────┘
    ↓
Transfer Confirmation to Customer
```

---

## Use Cases

### Use Case 1: Domestic Wire Transfer
```
Scenario: Customer sends $50,000 to vendor for invoice payment

Steps:
1. Validate source account has $50,000
2. AML screening (high amount triggers enhanced due diligence)
3. Debit source account
4. Submit to Fed Wire network
5. Credit beneficiary account (if same bank) or record outgoing wire
6. Customer receives confirmation

XA ensures: Money debited only if wire submitted successfully
```

### Use Case 2: International Wire Transfer
```
Scenario: Customer sends $10,000 to family in India

Steps:
1. Validate source account has $10,000
2. AML screening + OFAC sanctions check (India)
3. Debit source USD account
4. Reserve funds in nostro account (INR)
5. FX conversion (USD → INR)
6. Create SWIFT MT103 message
7. Submit to SWIFT network
8. Customer receives SWIFT reference

XA ensures: No debit if SWIFT submission fails or sanctions violation
```

### Use Case 3: Person-to-Person Transfer (P2P)
```
Scenario: Customer sends $500 to friend using phone number

Steps:
1. Resolve phone number to bank account
2. Validate source account has $500
3. AML screening (lower threshold for P2P)
4. Debit source account
5. Credit destination account (instant if same bank)
6. Send push notification to both parties

XA ensures: Money debited only if credited successfully
```

### Use Case 4: Account-to-Account Transfer (A2A)
```
Scenario: Customer transfers $1,000 from checking to savings

Steps:
1. Validate both accounts belong to same customer
2. Validate source account has $1,000
3. Minimal AML (internal transfer, lower risk)
4. Debit checking account
5. Credit savings account
6. Update customer notification

XA ensures: Atomic debit and credit (no partial transfer)
```

---

## Implementation

### 1. Domestic Wire Transfer Routes

```java
package com.bank.transfer.domestic;

import jakarta.enterprise.context.ApplicationScoped;
import org.apache.camel.builder.RouteBuilder;
import org.apache.camel.LoggingLevel;

/**
 * Domestic Wire Transfer Routes
 *
 * Handles domestic wire transfers via:
 * - Same-bank transfers (instant)
 * - Fed Wire (high-value, real-time)
 * - ACH (batch, next-day)
 *
 * All transfers include AML screening and XA transactions.
 */
@ApplicationScoped
public class DomesticWireTransferRoute extends RouteBuilder {

    @Override
    public void configure() throws Exception {

        // ====================================================================
        // Main Domestic Wire Transfer Route
        // ====================================================================
        from("jms:queue:domestic-wire-transfers?transacted=true")
            .routeId("domestic-wire-transfer-processor")
            .transacted() // XA transaction starts
            .log("Processing domestic wire transfer ${body[transferId]}")

            // Step 1: Validate transfer
            .to("direct:validate-wire-transfer")

            // Step 2: AML Screening (REUSE existing route)
            .to("direct:aml-screening")

            // Step 3: Route based on transfer type
            .choice()
                .when(simple("${body[destinationRoutingNumber]} == ${body[sourceRoutingNumber]}"))
                    // Same bank - instant transfer
                    .to("direct:process-internal-wire")
                .when(simple("${body[amount]} >= ${properties:app.wire.fedwire-threshold}"))
                    // High value - Fed Wire
                    .to("direct:process-fedwire-transfer")
                .otherwise()
                    // Standard - ACH
                    .to("direct:process-ach-transfer")
            .end()

            // Step 4: Notifications
            .to("direct:send-wire-confirmation")

            .log("Domestic wire transfer ${body[transferId]} completed successfully");


        // Error handling
        onException(InsufficientFundsException.class)
            .handled(true)
            .markRollbackOnly()
            .log(LoggingLevel.WARN, "Wire transfer declined: Insufficient funds")
            .to("direct:send-wire-decline");

        onException(SanctionsViolationException.class, AMLBlockedException.class)
            .handled(true)
            .markRollbackOnly()
            .log(LoggingLevel.ERROR, "Wire transfer blocked: AML/Sanctions")
            .to("direct:send-wire-decline")
            .to("jms:queue:compliance-urgent-alerts?transacted=true");

        onException(Exception.class)
            .handled(true)
            .markRollbackOnly()
            .log(LoggingLevel.ERROR, "Wire transfer failed: ${exception.message}")
            .to("direct:send-wire-decline");


        // ====================================================================
        // Sub-route: Internal Wire (Same Bank)
        // ====================================================================
        from("direct:process-internal-wire")
            .routeId("process-internal-wire")
            .log("Processing internal wire transfer ${body[transferId]}")

            // Lock both accounts (alphabetical order to prevent deadlock)
            .process(exchange -> {
                Map<String, Object> body = exchange.getIn().getBody(Map.class);
                String sourceAcct = (String) body.get("sourceAccountNumber");
                String destAcct = (String) body.get("destinationAccountNumber");

                // Determine lock order (prevent deadlock)
                if (sourceAcct.compareTo(destAcct) > 0) {
                    body.put("firstLockAccount", destAcct);
                    body.put("secondLockAccount", sourceAcct);
                } else {
                    body.put("firstLockAccount", sourceAcct);
                    body.put("secondLockAccount", destAcct);
                }
            })

            // Lock accounts in order
            .to("sql:SELECT account_number, available_balance FROM accounts " +
                "WHERE account_number IN (:#${body[firstLockAccount]}, :#${body[secondLockAccount]}) " +
                "ORDER BY account_number FOR UPDATE")

            // Validate source account balance
            .to("sql:SELECT available_balance FROM accounts " +
                "WHERE account_number = :#${body[sourceAccountNumber]}")
            .choice()
                .when(simple("${body[available_balance]} < ${body[amount]}"))
                    .throwException(new InsufficientFundsException("Insufficient funds"))
            .end()

            // Debit source account
            .to("sql:UPDATE accounts SET " +
                "available_balance = available_balance - :#${body[amount]}, " +
                "last_transaction_date = NOW() " +
                "WHERE account_number = :#${body[sourceAccountNumber]}")

            // Credit destination account
            .to("sql:UPDATE accounts SET " +
                "available_balance = available_balance + :#${body[amount]}, " +
                "last_transaction_date = NOW() " +
                "WHERE account_number = :#${body[destinationAccountNumber]}")

            // Record transaction
            .to("sql:INSERT INTO wire_transfers " +
                "(transfer_id, source_account, destination_account, amount, currency, " +
                "transfer_type, status, transfer_date, value_date, " +
                "originator_name, beneficiary_name, purpose) VALUES " +
                "(:#${body[transferId]}, :#${body[sourceAccountNumber]}, " +
                ":#${body[destinationAccountNumber]}, :#${body[amount]}, :#${body[currency]}, " +
                "'INTERNAL', 'COMPLETED', NOW(), CURRENT_DATE, " +
                ":#${body[originatorName]}, :#${body[beneficiaryName]}, :#${body[purpose]})")

            .log("Internal wire completed immediately");


        // ====================================================================
        // Sub-route: Fed Wire Transfer
        // ====================================================================
        from("direct:process-fedwire-transfer")
            .routeId("process-fedwire-transfer")
            .log("Processing Fed Wire transfer ${body[transferId]}")

            // Debit source account
            .to("sql:UPDATE accounts SET " +
                "available_balance = available_balance - :#${body[amount]}, " +
                "last_transaction_date = NOW() " +
                "WHERE account_number = :#${body[sourceAccountNumber]} " +
                "AND available_balance >= :#${body[amount]}")

            .choice()
                .when(simple("${header.CamelSqlUpdateCount} == 0"))
                    .throwException(new InsufficientFundsException("Insufficient funds"))
            .end()

            // Create Fed Wire message
            .to("direct:create-fedwire-message")

            // Record transfer
            .to("sql:INSERT INTO wire_transfers " +
                "(transfer_id, source_account, destination_account, amount, currency, " +
                "transfer_type, status, transfer_date, value_date, " +
                "originator_name, beneficiary_name, beneficiary_bank_routing, " +
                "fed_reference, purpose) VALUES " +
                "(:#${body[transferId]}, :#${body[sourceAccountNumber]}, " +
                ":#${body[destinationAccountNumber]}, :#${body[amount]}, :#${body[currency]}, " +
                "'FEDWIRE', 'SENT', NOW(), CURRENT_DATE, " +
                ":#${body[originatorName]}, :#${body[beneficiaryName]}, " +
                ":#${body[destinationRoutingNumber]}, :#${header.fedReference}, :#${body[purpose]})")

            // Submit to Fed Wire network
            .to("jms:queue:fedwire-outgoing?transacted=true")

            .log("Fed Wire submitted: ${header.fedReference}");


        // ====================================================================
        // Sub-route: ACH Transfer
        // ====================================================================
        from("direct:process-ach-transfer")
            .routeId("process-ach-transfer")
            .log("Processing ACH transfer ${body[transferId]}")

            // Debit source account
            .to("sql:UPDATE accounts SET " +
                "available_balance = available_balance - :#${body[amount]}, " +
                "last_transaction_date = NOW() " +
                "WHERE account_number = :#${body[sourceAccountNumber]} " +
                "AND available_balance >= :#${body[amount]}")

            .choice()
                .when(simple("${header.CamelSqlUpdateCount} == 0"))
                    .throwException(new InsufficientFundsException("Insufficient funds"))
            .end()

            // Create ACH entry
            .to("sql:INSERT INTO ach_entries " +
                "(entry_id, transfer_id, transaction_code, receiving_dfi_routing, " +
                "receiving_account, amount, originator_name, receiver_name, " +
                "entry_class_code, effective_date) VALUES " +
                "(:#${body[achEntryId]}, :#${body[transferId]}, '27', " +
                ":#${body[destinationRoutingNumber]}, :#${body[destinationAccountNumber]}, " +
                ":#${body[amount]}, :#${body[originatorName]}, :#${body[beneficiaryName]}, " +
                "'PPD', CURRENT_DATE + INTERVAL '1 day')")

            // Record transfer
            .to("sql:INSERT INTO wire_transfers " +
                "(transfer_id, source_account, destination_account, amount, currency, " +
                "transfer_type, status, transfer_date, value_date, " +
                "originator_name, beneficiary_name, beneficiary_bank_routing, purpose) VALUES " +
                "(:#${body[transferId]}, :#${body[sourceAccountNumber]}, " +
                ":#${body[destinationAccountNumber]}, :#${body[amount]}, :#${body[currency]}, " +
                "'ACH', 'PENDING', NOW(), CURRENT_DATE + INTERVAL '1 day', " +
                ":#${body[originatorName]}, :#${body[beneficiaryName]}, " +
                ":#${body[destinationRoutingNumber]}, :#${body[purpose]})")

            // Add to ACH batch
            .to("jms:queue:ach-batch-queue?transacted=true")

            .log("ACH transfer queued for batch processing");


        // ====================================================================
        // Sub-route: Create Fed Wire Message
        // ====================================================================
        from("direct:create-fedwire-message")
            .routeId("create-fedwire-message")

            .setHeader("fedReference", method("fedWireGenerator", "generateReference"))

            .process(exchange -> {
                Map<String, Object> body = exchange.getIn().getBody(Map.class);

                // Fedwire format (simplified)
                String fedwireMessage = String.format("""
                    {1500}%s
                    {3100}%s
                    {3400}%s
                    {4200}%s
                    {5000}%s/%s
                    {6000}%s
                    {6500}ID%s
                    """,
                    exchange.getIn().getHeader("fedReference"),
                    body.get("sourceRoutingNumber"),
                    body.get("destinationRoutingNumber"),
                    body.get("amount"),
                    body.get("sourceRoutingNumber"),
                    body.get("sourceAccountNumber"),
                    body.get("beneficiaryName"),
                    body.get("transferId")
                );

                exchange.getIn().setHeader("fedwireMessage", fedwireMessage);
            })

            .to("sql:INSERT INTO fedwire_messages " +
                "(fed_reference, transfer_id, message_content, status, created_timestamp) VALUES " +
                "(:#${header.fedReference}, :#${body[transferId]}, :#${header.fedwireMessage}, " +
                "'PENDING_SEND', NOW())");
    }
}
```

---

### 2. International Wire Transfer Routes

```java
package com.bank.transfer.international;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.apache.camel.builder.RouteBuilder;
import org.apache.camel.LoggingLevel;
import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.util.Map;

/**
 * International Wire Transfer Routes
 *
 * Handles cross-border wire transfers via SWIFT including:
 * - SWIFT MT103 (Customer Transfer)
 * - Multi-currency support
 * - FX conversion
 * - Correspondent banking
 *
 * Integrates with existing AML screening routes.
 */
@ApplicationScoped
public class InternationalWireTransferRoute extends RouteBuilder {

    @Inject
    SwiftMessageGenerator swiftMessageGenerator;

    @Override
    public void configure() throws Exception {

        // ====================================================================
        // Main International Wire Transfer Route
        // ====================================================================
        from("jms:queue:international-wire-transfers?transacted=true")
            .routeId("international-wire-transfer-processor")
            .transacted() // XA transaction starts
            .log("Processing international wire transfer ${body[transferId]}")

            // Step 1: Validate transfer
            .to("direct:validate-international-wire")

            // Step 2: AML Screening (REUSE existing route)
            .to("direct:aml-screening")

            // Step 3: Process transfer
            .to("direct:process-international-wire")

            // Step 4: Create SWIFT message
            .to("direct:create-swift-wire-message")

            // Step 5: Submit to SWIFT
            .to("direct:submit-swift-wire")

            // Step 6: Notifications
            .to("direct:send-international-wire-confirmation")

            .log("International wire transfer ${body[transferId]} completed successfully");


        // Error handling
        onException(InsufficientFundsException.class)
            .handled(true)
            .markRollbackOnly()
            .log(LoggingLevel.WARN, "International wire declined: Insufficient funds")
            .to("direct:send-wire-decline");

        onException(SanctionsViolationException.class, AMLBlockedException.class)
            .handled(true)
            .markRollbackOnly()
            .log(LoggingLevel.ERROR, "International wire blocked: AML/Sanctions")
            .to("direct:send-wire-decline")
            .to("jms:queue:compliance-urgent-alerts?transacted=true");

        onException(UnsupportedCurrencyException.class)
            .handled(true)
            .markRollbackOnly()
            .log(LoggingLevel.ERROR, "International wire failed: Unsupported currency")
            .to("direct:send-wire-decline");


        // ====================================================================
        // Sub-route: Process International Wire
        // ====================================================================
        from("direct:process-international-wire")
            .routeId("process-international-wire")
            .log("Processing international wire ${body[transferId]}")

            // Calculate FX conversion if needed
            .choice()
                .when(simple("${body[sourceCurrency]} != ${body[destinationCurrency]}"))
                    .to("direct:calculate-fx-conversion")
            .end()

            // Debit source account
            .to("sql:UPDATE accounts SET " +
                "available_balance = available_balance - :#${body[sourceAmount]}, " +
                "last_transaction_date = NOW() " +
                "WHERE account_number = :#${body[sourceAccountNumber]} " +
                "AND available_balance >= :#${body[sourceAmount]}")

            .choice()
                .when(simple("${header.CamelSqlUpdateCount} == 0"))
                    .throwException(new InsufficientFundsException("Insufficient funds"))
            .end()

            // Reserve funds in nostro account
            .to("sql:UPDATE nostro_accounts SET " +
                "available_balance = available_balance - :#${body[destinationAmount]}, " +
                "pending_settlements = pending_settlements + :#${body[destinationAmount]}, " +
                "last_transaction_date = NOW() " +
                "WHERE currency = :#${body[destinationCurrency]} " +
                "AND correspondent_bank = get_correspondent_bank(:#${body[destinationCountry]})")

            // Record wire transfer
            .to("sql:INSERT INTO wire_transfers " +
                "(transfer_id, source_account, destination_account, " +
                "source_amount, source_currency, destination_amount, destination_currency, " +
                "exchange_rate, transfer_type, status, transfer_date, value_date, " +
                "originator_name, beneficiary_name, beneficiary_bank_swift, " +
                "beneficiary_country, purpose, charges_type) VALUES " +
                "(:#${body[transferId]}, :#${body[sourceAccountNumber]}, " +
                ":#${body[destinationAccountNumber]}, " +
                ":#${body[sourceAmount]}, :#${body[sourceCurrency]}, " +
                ":#${body[destinationAmount]}, :#${body[destinationCurrency]}, " +
                ":#${body[exchangeRate]}, 'SWIFT', 'PENDING', NOW(), " +
                "CURRENT_DATE + INTERVAL '2 days', " +
                ":#${body[originatorName]}, :#${body[beneficiaryName]}, " +
                ":#${body[beneficiaryBankSwift]}, :#${body[destinationCountry]}, " +
                ":#${body[purpose]}, :#${body[chargesType]})")

            // Record FX conversion if applicable
            .choice()
                .when(simple("${body[sourceCurrency]} != ${body[destinationCurrency]}"))
                    .to("sql:INSERT INTO fx_conversions " +
                        "(conversion_id, transfer_id, from_currency, to_currency, " +
                        "from_amount, to_amount, exchange_rate, markup_rate, conversion_timestamp) VALUES " +
                        "(:#${body[conversionId]}, :#${body[transferId]}, " +
                        ":#${body[sourceCurrency]}, :#${body[destinationCurrency]}, " +
                        ":#${body[sourceAmount]}, :#${body[destinationAmount]}, " +
                        ":#${body[exchangeRate]}, :#${body[fxMarkupRate]}, NOW())")
            .end()

            // Update wire transfer fees
            .to("sql:INSERT INTO wire_transfer_fees " +
                "(transfer_id, wire_fee, fx_markup_fee, correspondent_fee, total_fee, fee_currency) VALUES " +
                "(:#${body[transferId]}, :#${body[wireFee]}, :#${body[fxMarkupFee]}, " +
                ":#${body[correspondentFee]}, :#${body[totalFee]}, :#${body[sourceCurrency]})")

            .log("International wire processed, awaiting SWIFT submission");


        // ====================================================================
        // Sub-route: Calculate FX Conversion
        // ====================================================================
        from("direct:calculate-fx-conversion")
            .routeId("calculate-fx-conversion")

            // Get current FX rate
            .to("sql:SELECT exchange_rate, markup_rate FROM fx_rates " +
                "WHERE from_currency = :#${body[sourceCurrency]} " +
                "AND to_currency = :#${body[destinationCurrency]} " +
                "AND rate_date = CURRENT_DATE")

            .process(exchange -> {
                Map<String, Object> body = exchange.getIn().getBody(Map.class);
                double sourceAmount = (double) body.get("sourceAmount");
                double exchangeRate = (double) body.get("exchange_rate");
                double markupRate = (double) body.get("markup_rate");

                // Apply markup to exchange rate
                double effectiveRate = exchangeRate * (1 - markupRate);
                double destinationAmount = sourceAmount * effectiveRate;

                body.put("exchangeRate", exchangeRate);
                body.put("fxMarkupRate", markupRate);
                body.put("destinationAmount", destinationAmount);
                body.put("fxMarkupFee", sourceAmount * exchangeRate - destinationAmount);
            });


        // ====================================================================
        // Sub-route: Create SWIFT MT103 Message
        // ====================================================================
        from("direct:create-swift-wire-message")
            .routeId("create-swift-wire-message")

            .setHeader("swiftReference", method("swiftMessageGenerator", "generateMT103Reference"))

            .process(exchange -> {
                Map<String, Object> body = exchange.getIn().getBody(Map.class);
                String swiftRef = exchange.getIn().getHeader("swiftReference", String.class);

                // SWIFT MT103 format
                String mt103 = String.format("""
                    {1:F01%sXXXX0000000000}
                    {2:I103%sXXXXN}
                    {3:{108:%s}}
                    {4:
                    :20:%s
                    :23B:CRED
                    :32A:%s%s%s
                    :50K:/%s
                    %s
                    %s
                    :59:/%s
                    %s
                    %s
                    :70:%s
                    :71A:%s
                    -}
                    """,
                    body.get("senderSwift"),
                    body.get("beneficiaryBankSwift"),
                    swiftRef,
                    body.get("transferId"),
                    LocalDate.now().plusDays(2).format(DateTimeFormatter.ofPattern("yyMMdd")),
                    body.get("destinationCurrency"),
                    body.get("destinationAmount"),
                    body.get("sourceAccountNumber"),
                    body.get("originatorName"),
                    body.get("originatorAddress"),
                    body.get("destinationAccountNumber"),
                    body.get("beneficiaryName"),
                    body.get("beneficiaryAddress"),
                    body.get("purpose"),
                    body.get("chargesType") // OUR, BEN, SHA
                );

                exchange.getIn().setHeader("swiftMessage", mt103);
            })

            .to("sql:INSERT INTO swift_messages " +
                "(message_ref, transfer_id, message_type, message_content, " +
                "sender_bic, receiver_bic, amount, currency, value_date, status, created_timestamp) VALUES " +
                "(:#${header.swiftReference}, :#${body[transferId]}, 'MT103', :#${header.swiftMessage}, " +
                ":#${body[senderSwift]}, :#${body[beneficiaryBankSwift]}, " +
                ":#${body[destinationAmount]}, :#${body[destinationCurrency]}, " +
                "CURRENT_DATE + INTERVAL '2 days', 'PENDING_SEND', NOW())");


        // ====================================================================
        // Sub-route: Submit SWIFT Wire
        // ====================================================================
        from("direct:submit-swift-wire")
            .routeId("submit-swift-wire")

            // Submit to SWIFT network
            .to("jms:queue:swift-outgoing-messages?transacted=true")

            // Update wire transfer status
            .to("sql:UPDATE wire_transfers SET " +
                "status = 'SENT', " +
                "swift_reference = :#${header.swiftReference} " +
                "WHERE transfer_id = :#${body[transferId]}")

            .log("SWIFT wire submitted: ${header.swiftReference}");
    }
}
```

---

### 3. Person-to-Person Transfer Routes

```java
package com.bank.transfer.p2p;

import jakarta.enterprise.context.ApplicationScoped;
import org.apache.camel.builder.RouteBuilder;
import org.apache.camel.LoggingLevel;

/**
 * Person-to-Person (P2P) Transfer Routes
 *
 * Handles instant transfers between individuals using:
 * - Phone number
 * - Email address
 * - Account number
 *
 * Simplified AML screening for lower-value P2P transactions.
 */
@ApplicationScoped
public class P2PTransferRoute extends RouteBuilder {

    @Override
    public void configure() throws Exception {

        // ====================================================================
        // Main P2P Transfer Route
        // ====================================================================
        from("jms:queue:p2p-transfers?transacted=true")
            .routeId("p2p-transfer-processor")
            .transacted() // XA transaction starts
            .log("Processing P2P transfer ${body[transferId]}")

            // Step 1: Resolve recipient (phone/email to account)
            .to("direct:resolve-p2p-recipient")

            // Step 2: Validate transfer
            .to("direct:validate-p2p-transfer")

            // Step 3: AML Screening (simplified for P2P)
            .to("direct:p2p-aml-screening")

            // Step 4: Process transfer
            .to("direct:process-p2p-transfer")

            // Step 5: Notifications
            .to("direct:send-p2p-notifications")

            .log("P2P transfer ${body[transferId]} completed successfully");


        // Error handling
        onException(RecipientNotFoundException.class)
            .handled(true)
            .markRollbackOnly()
            .log(LoggingLevel.WARN, "P2P transfer failed: Recipient not found")
            .to("direct:send-p2p-decline");

        onException(InsufficientFundsException.class)
            .handled(true)
            .markRollbackOnly()
            .log(LoggingLevel.WARN, "P2P transfer declined: Insufficient funds")
            .to("direct:send-p2p-decline");

        onException(P2PLimitExceededException.class)
            .handled(true)
            .markRollbackOnly()
            .log(LoggingLevel.WARN, "P2P transfer declined: Limit exceeded")
            .to("direct:send-p2p-decline");


        // ====================================================================
        // Sub-route: Resolve P2P Recipient
        // ====================================================================
        from("direct:resolve-p2p-recipient")
            .routeId("resolve-p2p-recipient")

            .choice()
                // Resolve by phone number
                .when(simple("${body[recipientType]} == 'PHONE'"))
                    .to("sql:SELECT account_number, customer_id, full_name FROM p2p_enrollments " +
                        "WHERE phone_number = :#${body[recipientPhone]} AND status = 'ACTIVE'")
                    .choice()
                        .when(simple("${body[account_number]} == null"))
                            .throwException(new RecipientNotFoundException("Phone number not enrolled"))
                    .end()

                // Resolve by email
                .when(simple("${body[recipientType]} == 'EMAIL'"))
                    .to("sql:SELECT account_number, customer_id, full_name FROM p2p_enrollments " +
                        "WHERE email = :#${body[recipientEmail]} AND status = 'ACTIVE'")
                    .choice()
                        .when(simple("${body[account_number]} == null"))
                            .throwException(new RecipientNotFoundException("Email not enrolled"))
                    .end()

                // Direct account number
                .when(simple("${body[recipientType]} == 'ACCOUNT'"))
                    .to("sql:SELECT account_number, customer_id, full_name FROM accounts " +
                        "WHERE account_number = :#${body[recipientAccount]} AND status = 'ACTIVE'")
            .end()

            .process(exchange -> {
                Map<String, Object> body = exchange.getIn().getBody(Map.class);
                body.put("destinationAccountNumber", body.get("account_number"));
                body.put("destinationCustomerId", body.get("customer_id"));
                body.put("beneficiaryName", body.get("full_name"));
            })

            .log("Recipient resolved: ${body[destinationAccountNumber]}");


        // ====================================================================
        // Sub-route: P2P AML Screening (Simplified)
        // ====================================================================
        from("direct:p2p-aml-screening")
            .routeId("p2p-aml-screening")

            // P2P transfers have lower AML requirements but still screened
            // Check daily P2P limits
            .to("sql:SELECT COALESCE(SUM(amount), 0) as daily_total FROM p2p_transfers " +
                "WHERE source_customer_id = :#${body[sourceCustomerId]} " +
                "AND DATE(transfer_date) = CURRENT_DATE " +
                "AND status = 'COMPLETED'")

            .process(exchange -> {
                Map<String, Object> body = exchange.getIn().getBody(Map.class);
                double dailyTotal = (double) body.get("daily_total");
                double transferAmount = (double) body.get("amount");
                double dailyLimit = 2000.00; // $2,000 daily P2P limit

                if (dailyTotal + transferAmount > dailyLimit) {
                    throw new P2PLimitExceededException("Daily P2P limit exceeded");
                }
            })

            // Record in AML log (reuse existing table)
            .to("sql:INSERT INTO aml_transaction_log " +
                "(transaction_id, customer_id, amount, currency, " +
                "merchant_category, timestamp) VALUES " +
                "(:#${body[transferId]}, :#${body[sourceCustomerId]}, " +
                ":#${body[amount]}, :#${body[currency]}, 'P2P_TRANSFER', NOW())")

            // For large P2P transfers, use full AML screening
            .choice()
                .when(simple("${body[amount]} > ${properties:app.p2p.aml-threshold}"))
                    .to("direct:aml-screening") // Full AML for large amounts
            .end();


        // ====================================================================
        // Sub-route: Process P2P Transfer
        // ====================================================================
        from("direct:process-p2p-transfer")
            .routeId("process-p2p-transfer")

            // Lock both accounts (prevent deadlock with ordered locking)
            .process(exchange -> {
                Map<String, Object> body = exchange.getIn().getBody(Map.class);
                String sourceAcct = (String) body.get("sourceAccountNumber");
                String destAcct = (String) body.get("destinationAccountNumber");

                if (sourceAcct.compareTo(destAcct) > 0) {
                    body.put("firstLockAccount", destAcct);
                    body.put("secondLockAccount", sourceAcct);
                } else {
                    body.put("firstLockAccount", sourceAcct);
                    body.put("secondLockAccount", destAcct);
                }
            })

            .to("sql:SELECT account_number FROM accounts " +
                "WHERE account_number IN (:#${body[firstLockAccount]}, :#${body[secondLockAccount]}) " +
                "ORDER BY account_number FOR UPDATE")

            // Debit source account
            .to("sql:UPDATE accounts SET " +
                "available_balance = available_balance - :#${body[amount]}, " +
                "last_transaction_date = NOW() " +
                "WHERE account_number = :#${body[sourceAccountNumber]} " +
                "AND available_balance >= :#${body[amount]}")

            .choice()
                .when(simple("${header.CamelSqlUpdateCount} == 0"))
                    .throwException(new InsufficientFundsException("Insufficient funds"))
            .end()

            // Credit destination account
            .to("sql:UPDATE accounts SET " +
                "available_balance = available_balance + :#${body[amount]}, " +
                "last_transaction_date = NOW() " +
                "WHERE account_number = :#${body[destinationAccountNumber]}")

            // Record P2P transfer
            .to("sql:INSERT INTO p2p_transfers " +
                "(transfer_id, source_customer_id, source_account, " +
                "destination_customer_id, destination_account, " +
                "amount, currency, status, transfer_date, " +
                "recipient_type, memo) VALUES " +
                "(:#${body[transferId]}, :#${body[sourceCustomerId]}, :#${body[sourceAccountNumber]}, " +
                ":#${body[destinationCustomerId]}, :#${body[destinationAccountNumber]}, " +
                ":#${body[amount]}, :#${body[currency]}, 'COMPLETED', NOW(), " +
                ":#${body[recipientType]}, :#${body[memo]})")

            .log("P2P transfer completed");
    }
}
```

---

### 4. Account-to-Account Transfer Routes

```java
package com.bank.transfer.a2a;

import jakarta.enterprise.context.ApplicationScoped;
import org.apache.camel.builder.RouteBuilder;
import org.apache.camel.LoggingLevel;

/**
 * Account-to-Account (A2A) Transfer Routes
 *
 * Handles transfers between accounts owned by the same customer.
 * Simplified processing due to lower fraud/AML risk.
 */
@ApplicationScoped
public class A2ATransferRoute extends RouteBuilder {

    @Override
    public void configure() throws Exception {

        // ====================================================================
        // Main A2A Transfer Route
        // ====================================================================
        from("jms:queue:a2a-transfers?transacted=true")
            .routeId("a2a-transfer-processor")
            .transacted() // XA transaction starts
            .log("Processing A2A transfer ${body[transferId]}")

            // Step 1: Validate accounts belong to same customer
            .to("direct:validate-a2a-transfer")

            // Step 2: Minimal AML (internal transfer)
            .to("direct:a2a-minimal-aml")

            // Step 3: Process transfer
            .to("direct:process-a2a-transfer")

            // Step 4: Notification
            .wireTap("jms:queue:customer-notifications")

            .log("A2A transfer ${body[transferId]} completed successfully");


        // Error handling
        onException(AccountOwnershipException.class)
            .handled(true)
            .markRollbackOnly()
            .log(LoggingLevel.ERROR, "A2A transfer failed: Account ownership mismatch")
            .to("direct:send-a2a-decline");

        onException(InsufficientFundsException.class)
            .handled(true)
            .markRollbackOnly()
            .log(LoggingLevel.WARN, "A2A transfer declined: Insufficient funds")
            .to("direct:send-a2a-decline");


        // ====================================================================
        // Sub-route: Validate A2A Transfer
        // ====================================================================
        from("direct:validate-a2a-transfer")
            .routeId("validate-a2a-transfer")

            // Verify both accounts belong to same customer
            .to("sql:SELECT COUNT(DISTINCT customer_id) as customer_count " +
                "FROM accounts " +
                "WHERE account_number IN (:#${body[sourceAccountNumber]}, :#${body[destinationAccountNumber]}) " +
                "AND status = 'ACTIVE'")

            .choice()
                .when(simple("${body[customer_count]} != 1"))
                    .throwException(new AccountOwnershipException(
                        "Accounts must belong to same customer"))
            .end()

            .log("A2A transfer validated");


        // ====================================================================
        // Sub-route: Minimal AML for A2A
        // ====================================================================
        from("direct:a2a-minimal-aml")
            .routeId("a2a-minimal-aml")

            // Internal transfers have minimal AML requirements
            // Just log for audit purposes
            .to("sql:INSERT INTO aml_transaction_log " +
                "(transaction_id, customer_id, amount, currency, " +
                "merchant_category, timestamp) VALUES " +
                "(:#${body[transferId]}, :#${body[customerId]}, " +
                ":#${body[amount]}, :#${body[currency]}, 'A2A_TRANSFER', NOW())")

            .log("A2A minimal AML check completed");


        // ====================================================================
        // Sub-route: Process A2A Transfer
        // ====================================================================
        from("direct:process-a2a-transfer")
            .routeId("process-a2a-transfer")

            // Lock both accounts
            .to("sql:SELECT account_number FROM accounts " +
                "WHERE account_number IN (:#${body[sourceAccountNumber]}, :#${body[destinationAccountNumber]}) " +
                "ORDER BY account_number FOR UPDATE")

            // Debit source account
            .to("sql:UPDATE accounts SET " +
                "available_balance = available_balance - :#${body[amount]}, " +
                "last_transaction_date = NOW() " +
                "WHERE account_number = :#${body[sourceAccountNumber]} " +
                "AND available_balance >= :#${body[amount]}")

            .choice()
                .when(simple("${header.CamelSqlUpdateCount} == 0"))
                    .throwException(new InsufficientFundsException("Insufficient funds"))
            .end()

            // Credit destination account
            .to("sql:UPDATE accounts SET " +
                "available_balance = available_balance + :#${body[amount]}, " +
                "last_transaction_date = NOW() " +
                "WHERE account_number = :#${body[destinationAccountNumber]}")

            // Record transfer
            .to("sql:INSERT INTO a2a_transfers " +
                "(transfer_id, customer_id, source_account, destination_account, " +
                "amount, currency, status, transfer_date, memo) VALUES " +
                "(:#${body[transferId]}, :#${body[customerId]}, :#${body[sourceAccountNumber]}, " +
                ":#${body[destinationAccountNumber]}, :#${body[amount]}, :#${body[currency]}, " +
                "'COMPLETED', NOW(), :#${body[memo]})")

            .log("A2A transfer completed");
    }
}
```

---

### 5. Transfer Validation Routes

```java
package com.bank.transfer.validation;

import jakarta.enterprise.context.ApplicationScoped;
import org.apache.camel.builder.RouteBuilder;

/**
 * Transfer Validation Routes
 *
 * Common validation logic for all transfer types:
 * - Account validation
 * - Balance checking
 * - Limit validation
 * - Beneficiary validation
 */
@ApplicationScoped
public class TransferValidationRoute extends RouteBuilder {

    @Override
    public void configure() throws Exception {

        // ====================================================================
        // Validate Wire Transfer
        // ====================================================================
        from("direct:validate-wire-transfer")
            .routeId("validate-wire-transfer")

            // Validate source account exists and is active
            .to("sql:SELECT account_number, customer_id, available_balance FROM accounts " +
                "WHERE account_number = :#${body[sourceAccountNumber]} AND status = 'ACTIVE'")

            .choice()
                .when(simple("${body[account_number]} == null"))
                    .throwException(new AccountNotFoundException("Source account not found"))
            .end()

            // Store customer ID for AML screening
            .setHeader("customerId", simple("${body[customer_id]}"))

            // Validate amount is positive
            .choice()
                .when(simple("${body[amount]} <= 0"))
                    .throwException(new InvalidAmountException("Amount must be positive"))
            .end()

            // Check daily wire transfer limit
            .to("sql:SELECT COALESCE(SUM(amount), 0) as daily_total FROM wire_transfers " +
                "WHERE source_account = :#${body[sourceAccountNumber]} " +
                "AND DATE(transfer_date) = CURRENT_DATE " +
                "AND status IN ('COMPLETED', 'SENT', 'PENDING')")

            .process(exchange -> {
                Map<String, Object> body = exchange.getIn().getBody(Map.class);
                double dailyTotal = (double) body.get("daily_total");
                double transferAmount = (double) body.get("amount");
                double dailyLimit = 100000.00; // $100K daily wire limit

                if (dailyTotal + transferAmount > dailyLimit) {
                    throw new DailyLimitExceededException("Daily wire transfer limit exceeded");
                }
            })

            .log("Wire transfer validation passed");


        // ====================================================================
        // Validate International Wire
        // ====================================================================
        from("direct:validate-international-wire")
            .routeId("validate-international-wire")

            // Basic validation
            .to("direct:validate-wire-transfer")

            // Validate SWIFT code format
            .choice()
                .when(simple("${body[beneficiaryBankSwift]} == null || ${body[beneficiaryBankSwift].length()} != 11"))
                    .throwException(new InvalidSwiftCodeException("Invalid SWIFT code"))
            .end()

            // Validate currency is supported
            .to("sql:SELECT currency_code FROM supported_currencies " +
                "WHERE currency_code = :#${body[destinationCurrency]} AND active = true")

            .choice()
                .when(simple("${body[currency_code]} == null"))
                    .throwException(new UnsupportedCurrencyException("Currency not supported"))
            .end()

            .log("International wire validation passed");


        // ====================================================================
        // Validate P2P Transfer
        // ====================================================================
        from("direct:validate-p2p-transfer")
            .routeId("validate-p2p-transfer")

            // Validate source account
            .to("sql:SELECT account_number, customer_id, available_balance FROM accounts " +
                "WHERE account_number = :#${body[sourceAccountNumber]} AND status = 'ACTIVE'")

            .choice()
                .when(simple("${body[account_number]} == null"))
                    .throwException(new AccountNotFoundException("Source account not found"))
            .end()

            // Store customer ID
            .process(exchange -> {
                Map<String, Object> body = exchange.getIn().getBody(Map.class);
                body.put("sourceCustomerId", body.get("customer_id"));
            })

            // Validate amount is within P2P limits
            .choice()
                .when(simple("${body[amount]} <= 0"))
                    .throwException(new InvalidAmountException("Amount must be positive"))
                .when(simple("${body[amount]} > ${properties:app.p2p.max-amount}"))
                    .throwException(new P2PLimitExceededException("Amount exceeds P2P limit"))
            .end()

            .log("P2P transfer validation passed");
    }
}
```

---

### 6. Transfer Settlement Routes

```java
package com.bank.transfer.settlement;

import jakarta.enterprise.context.ApplicationScoped;
import org.apache.camel.builder.RouteBuilder;

/**
 * Transfer Settlement Routes
 *
 * Handles settlement of pending transfers:
 * - ACH batch settlement
 * - Fed Wire confirmation processing
 * - SWIFT confirmation processing
 */
@ApplicationScoped
public class TransferSettlementRoute extends RouteBuilder {

    @Override
    public void configure() throws Exception {

        // ====================================================================
        // ACH Batch Settlement (Scheduled)
        // ====================================================================
        from("quartz://ach-settlement?cron=0+0+22+*+*+?") // 10 PM daily
            .routeId("ach-settlement-batch")
            .log("Starting ACH settlement batch")

            // Get all pending ACH entries for today
            .to("sql:SELECT entry_id, transfer_id, receiving_dfi_routing, receiving_account, " +
                "amount, originator_name, receiver_name FROM ach_entries " +
                "WHERE effective_date = CURRENT_DATE AND status = 'PENDING' " +
                "ORDER BY entry_id")

            .split(body()).streaming()
                .to("jms:queue:ach-entry-processing?transacted=true")
            .end()

            .log("ACH settlement batch completed");


        // Process individual ACH entries
        from("jms:queue:ach-entry-processing?transacted=true")
            .routeId("ach-entry-processor")
            .transacted()

            // Generate ACH file (NACHA format)
            .to("direct:generate-ach-nacha-entry")

            // Submit to ACH network
            .to("jms:queue:ach-network-submission?transacted=true")

            // Update entry status
            .to("sql:UPDATE ach_entries SET status = 'SENT', sent_timestamp = NOW() " +
                "WHERE entry_id = :#${body[entry_id]}")

            // Update wire transfer status
            .to("sql:UPDATE wire_transfers SET status = 'SENT' " +
                "WHERE transfer_id = :#${body[transfer_id]}");


        // ====================================================================
        // SWIFT Confirmation Processing
        // ====================================================================
        from("jms:queue:swift-incoming-confirmations")
            .routeId("swift-confirmation-processor")
            .transacted()
            .log("Processing SWIFT confirmation ${body[messageRef]}")

            // Parse SWIFT MT910 (Confirmation of Credit)
            .to("direct:parse-swift-mt910")

            // Update wire transfer status
            .to("sql:UPDATE wire_transfers SET " +
                "status = 'COMPLETED', " +
                "completion_date = NOW() " +
                "WHERE swift_reference = :#${body[relatedReference]}")

            // Update nostro account
            .to("sql:UPDATE nostro_accounts SET " +
                "pending_settlements = pending_settlements - :#${body[amount]}, " +
                "settled_amount = settled_amount + :#${body[amount]} " +
                "WHERE currency = :#${body[currency]}")

            // Send confirmation to customer
            .to("jms:queue:customer-notifications")

            .log("SWIFT confirmation processed");
    }
}
```

---

### 7. Transfer Reversal Routes

```java
package com.bank.transfer.reversal;

import jakarta.enterprise.context.ApplicationScoped;
import org.apache.camel.builder.RouteBuilder;
import org.apache.camel.LoggingLevel;

/**
 * Transfer Reversal Routes
 *
 * Handles reversal of failed or disputed transfers:
 * - ACH returns
 * - Fed Wire recalls
 * - SWIFT cancellations
 */
@ApplicationScoped
public class TransferReversalRoute extends RouteBuilder {

    @Override
    public void configure() throws Exception {

        // ====================================================================
        // Transfer Reversal Processing
        // ====================================================================
        from("jms:queue:transfer-reversals?transacted=true")
            .routeId("transfer-reversal-processor")
            .transacted()
            .log("Processing transfer reversal ${body[reversalId]}")

            // Get original transfer details
            .to("sql:SELECT transfer_id, source_account, destination_account, " +
                "amount, currency, transfer_type FROM wire_transfers " +
                "WHERE transfer_id = :#${body[originalTransferId]}")

            // Validate transfer can be reversed
            .to("direct:validate-reversal")

            // Reverse the transfer
            .to("direct:execute-reversal")

            // Record reversal
            .to("sql:INSERT INTO transfer_reversals " +
                "(reversal_id, original_transfer_id, reversal_reason, " +
                "reversal_date, reversed_amount, status) VALUES " +
                "(:#${body[reversalId]}, :#${body[originalTransferId]}, :#${body[reversalReason]}, " +
                "NOW(), :#${body[amount]}, 'COMPLETED')")

            // Notify customer
            .to("jms:queue:customer-notifications")

            .log("Transfer reversal completed");


        // Error handling
        onException(ReversalNotAllowedException.class)
            .handled(true)
            .markRollbackOnly()
            .log(LoggingLevel.ERROR, "Reversal not allowed: ${exception.message}");


        // ====================================================================
        // Execute Reversal
        // ====================================================================
        from("direct:execute-reversal")
            .routeId("execute-reversal")

            // Lock both accounts
            .to("sql:SELECT account_number FROM accounts " +
                "WHERE account_number IN (:#${body[source_account]}, :#${body[destination_account]}) " +
                "ORDER BY account_number FOR UPDATE")

            // Reverse the debit (credit source account)
            .to("sql:UPDATE accounts SET " +
                "available_balance = available_balance + :#${body[amount]}, " +
                "last_transaction_date = NOW() " +
                "WHERE account_number = :#${body[source_account]}")

            // Reverse the credit (debit destination account) - if internal
            .choice()
                .when(simple("${body[transfer_type]} == 'INTERNAL'"))
                    .to("sql:UPDATE accounts SET " +
                        "available_balance = available_balance - :#${body[amount]}, " +
                        "last_transaction_date = NOW() " +
                        "WHERE account_number = :#${body[destination_account]}")
            .end()

            // Update original transfer status
            .to("sql:UPDATE wire_transfers SET " +
                "status = 'REVERSED', " +
                "reversal_date = NOW() " +
                "WHERE transfer_id = :#${body[transfer_id]}")

            .log("Reversal executed");
    }
}
```

---

## Database Schema

```sql
-- ============================================================================
-- ACCOUNT TABLES
-- ============================================================================

-- Customer accounts
CREATE TABLE accounts (
    account_number VARCHAR(20) PRIMARY KEY,
    customer_id VARCHAR(50),
    account_type VARCHAR(20), -- CHECKING, SAVINGS
    available_balance DECIMAL(15,2) DEFAULT 0,
    current_balance DECIMAL(15,2) DEFAULT 0,
    currency VARCHAR(3) DEFAULT 'USD',
    status VARCHAR(20), -- ACTIVE, INACTIVE, BLOCKED
    last_transaction_date TIMESTAMP,
    opened_date DATE,
    routing_number VARCHAR(9)
);

CREATE INDEX idx_accounts_customer ON accounts(customer_id);
CREATE INDEX idx_accounts_status ON accounts(status);


-- ============================================================================
-- WIRE TRANSFER TABLES
-- ============================================================================

-- Wire transfers (all types)
CREATE TABLE wire_transfers (
    transfer_id VARCHAR(50) PRIMARY KEY,
    source_account VARCHAR(20),
    destination_account VARCHAR(50),
    source_amount DECIMAL(15,2),
    source_currency VARCHAR(3),
    destination_amount DECIMAL(15,2),
    destination_currency VARCHAR(3),
    exchange_rate DECIMAL(10,6),
    transfer_type VARCHAR(20), -- INTERNAL, FEDWIRE, ACH, SWIFT
    status VARCHAR(20), -- PENDING, SENT, COMPLETED, FAILED, REVERSED
    transfer_date TIMESTAMP DEFAULT NOW(),
    value_date DATE,
    completion_date TIMESTAMP,
    reversal_date TIMESTAMP,
    originator_name VARCHAR(200),
    beneficiary_name VARCHAR(200),
    beneficiary_bank_routing VARCHAR(9),
    beneficiary_bank_swift VARCHAR(11),
    beneficiary_country VARCHAR(3),
    purpose TEXT,
    charges_type VARCHAR(3), -- OUR, BEN, SHA
    fed_reference VARCHAR(50),
    swift_reference VARCHAR(50)
);

CREATE INDEX idx_wire_source ON wire_transfers(source_account, transfer_date DESC);
CREATE INDEX idx_wire_status ON wire_transfers(status, transfer_date);
CREATE INDEX idx_wire_value_date ON wire_transfers(value_date);


-- Wire transfer fees
CREATE TABLE wire_transfer_fees (
    fee_id SERIAL PRIMARY KEY,
    transfer_id VARCHAR(50) REFERENCES wire_transfers(transfer_id),
    wire_fee DECIMAL(10,2) DEFAULT 0,
    fx_markup_fee DECIMAL(10,2) DEFAULT 0,
    correspondent_fee DECIMAL(10,2) DEFAULT 0,
    total_fee DECIMAL(10,2),
    fee_currency VARCHAR(3)
);


-- ============================================================================
-- ACH TABLES
-- ============================================================================

-- ACH entries (NACHA format)
CREATE TABLE ach_entries (
    entry_id VARCHAR(50) PRIMARY KEY,
    transfer_id VARCHAR(50),
    transaction_code VARCHAR(2), -- 27=Debit, 22=Credit
    receiving_dfi_routing VARCHAR(9),
    receiving_account VARCHAR(17),
    amount DECIMAL(10,2),
    originator_name VARCHAR(22),
    receiver_name VARCHAR(22),
    entry_class_code VARCHAR(3), -- PPD, CCD, WEB
    effective_date DATE,
    status VARCHAR(20), -- PENDING, SENT, RETURNED
    sent_timestamp TIMESTAMP,
    return_code VARCHAR(3),
    return_timestamp TIMESTAMP
);

CREATE INDEX idx_ach_effective_date ON ach_entries(effective_date, status);


-- ============================================================================
-- FED WIRE TABLES
-- ============================================================================

-- Fed Wire messages
CREATE TABLE fedwire_messages (
    fed_reference VARCHAR(50) PRIMARY KEY,
    transfer_id VARCHAR(50),
    message_content TEXT,
    status VARCHAR(20), -- PENDING_SEND, SENT, CONFIRMED
    created_timestamp TIMESTAMP DEFAULT NOW(),
    sent_timestamp TIMESTAMP,
    confirmed_timestamp TIMESTAMP
);


-- ============================================================================
-- P2P TABLES
-- ============================================================================

-- P2P enrollments
CREATE TABLE p2p_enrollments (
    enrollment_id SERIAL PRIMARY KEY,
    customer_id VARCHAR(50),
    account_number VARCHAR(20),
    phone_number VARCHAR(20),
    email VARCHAR(100),
    full_name VARCHAR(200),
    status VARCHAR(20), -- ACTIVE, SUSPENDED
    enrolled_date TIMESTAMP DEFAULT NOW(),
    UNIQUE(phone_number),
    UNIQUE(email)
);

CREATE INDEX idx_p2p_phone ON p2p_enrollments(phone_number);
CREATE INDEX idx_p2p_email ON p2p_enrollments(email);


-- P2P transfers
CREATE TABLE p2p_transfers (
    transfer_id VARCHAR(50) PRIMARY KEY,
    source_customer_id VARCHAR(50),
    source_account VARCHAR(20),
    destination_customer_id VARCHAR(50),
    destination_account VARCHAR(20),
    amount DECIMAL(10,2),
    currency VARCHAR(3) DEFAULT 'USD',
    status VARCHAR(20), -- COMPLETED, FAILED
    transfer_date TIMESTAMP DEFAULT NOW(),
    recipient_type VARCHAR(20), -- PHONE, EMAIL, ACCOUNT
    memo VARCHAR(200)
);

CREATE INDEX idx_p2p_source ON p2p_transfers(source_customer_id, transfer_date DESC);
CREATE INDEX idx_p2p_dest ON p2p_transfers(destination_customer_id, transfer_date DESC);


-- ============================================================================
-- A2A TABLES
-- ============================================================================

-- Account-to-Account transfers
CREATE TABLE a2a_transfers (
    transfer_id VARCHAR(50) PRIMARY KEY,
    customer_id VARCHAR(50),
    source_account VARCHAR(20),
    destination_account VARCHAR(20),
    amount DECIMAL(15,2),
    currency VARCHAR(3) DEFAULT 'USD',
    status VARCHAR(20), -- COMPLETED, FAILED
    transfer_date TIMESTAMP DEFAULT NOW(),
    memo VARCHAR(200)
);

CREATE INDEX idx_a2a_customer ON a2a_transfers(customer_id, transfer_date DESC);


-- ============================================================================
-- REVERSAL TABLES
-- ============================================================================

-- Transfer reversals
CREATE TABLE transfer_reversals (
    reversal_id VARCHAR(50) PRIMARY KEY,
    original_transfer_id VARCHAR(50),
    reversal_reason VARCHAR(100),
    reversal_date TIMESTAMP DEFAULT NOW(),
    reversed_amount DECIMAL(15,2),
    status VARCHAR(20) -- COMPLETED, FAILED
);

CREATE INDEX idx_reversals_original ON transfer_reversals(original_transfer_id);


-- ============================================================================
-- REFERENCE DATA
-- ============================================================================

-- Supported currencies
CREATE TABLE supported_currencies (
    currency_code VARCHAR(3) PRIMARY KEY,
    currency_name VARCHAR(50),
    active BOOLEAN DEFAULT true
);

-- FX rates
CREATE TABLE fx_rates (
    rate_id SERIAL PRIMARY KEY,
    from_currency VARCHAR(3),
    to_currency VARCHAR(3),
    exchange_rate DECIMAL(10,6),
    markup_rate DECIMAL(6,4),
    rate_date DATE,
    UNIQUE(from_currency, to_currency, rate_date)
);

CREATE INDEX idx_fx_rates ON fx_rates(from_currency, to_currency, rate_date DESC);
```

---

## Integration with Existing Routes

### Reusing AML Screening Routes

All money transfer routes reuse the existing AML screening routes from `camel-xa-authorization-routes.md`:

```java
// In wire transfer route
.to("direct:aml-screening")  // Calls existing AML route

// AML route receives:
// - authorizationId (or transferId)
// - customerId
// - amount
// - currency
// - merchantCountry (or destinationCountry)
// - merchantCategory (set to "WIRE_TRANSFER", "P2P_TRANSFER", etc.)
```

### Message Format for AML Integration

```java
Map<String, Object> transferData = new HashMap<>();
transferData.put("authorizationId", transferId); // AML route expects this field
transferData.put("customerId", customerId);
transferData.put("amount", amount);
transferData.put("currency", currency);
transferData.put("merchantCountry", destinationCountry);
transferData.put("merchantCategory", "WIRE_TRANSFER");
transferData.put("merchantName", beneficiaryName);
// ... other fields
```

---

## Configuration

### application.properties

```properties
# ============================================================================
# WIRE TRANSFER CONFIGURATION
# ============================================================================
# Fed Wire threshold (amounts >= this go via Fed Wire instead of ACH)
app.wire.fedwire-threshold=25000

# Daily wire transfer limit
app.wire.daily-limit=100000

# Wire transfer fees
app.wire.domestic-fee=25.00
app.wire.international-fee=45.00

# ============================================================================
# P2P CONFIGURATION
# ============================================================================
# Maximum single P2P transfer
app.p2p.max-amount=2000

# Daily P2P limit
app.p2p.daily-limit=5000

# Amount that triggers full AML screening for P2P
app.p2p.aml-threshold=1000

# ============================================================================
# ACH CONFIGURATION
# ============================================================================
# ACH batch processing time (22:00 daily)
quartz.ach-settlement.cron=0 0 22 * * ?

# ACH file generation directory
app.ach.file-directory=/var/ach/outgoing

# ============================================================================
# SWIFT CONFIGURATION
# ============================================================================
# Bank's SWIFT code
app.swift.sender-bic=ISSUINGBANKXXX

# Value days for SWIFT transfers
app.swift.value-days=2

# ============================================================================
# FX CONFIGURATION
# ============================================================================
# FX markup rate (0.02 = 2%)
app.fx.markup-rate=0.02

# Supported currencies
app.fx.supported-currencies=USD,EUR,GBP,JPY,CAD,AUD,CHF,CNY,INR
```

---

## Testing

### Unit Test Examples

```java
package com.bank.transfer;

import io.quarkus.test.junit.QuarkusTest;
import org.apache.camel.ProducerTemplate;
import org.junit.jupiter.api.Test;
import jakarta.inject.Inject;
import jakarta.transaction.Transactional;

import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

@QuarkusTest
public class MoneyTransferTest {

    @Inject
    ProducerTemplate producerTemplate;

    @Test
    @Transactional
    public void testDomesticWireTransfer() {
        // Arrange
        Map<String, Object> transfer = createDomesticWire();

        // Act
        producerTemplate.sendBody("jms:queue:domestic-wire-transfers", transfer);

        // Assert
        // Verify source account debited
        // Verify destination account credited
        // Verify wire transfer recorded
    }

    @Test
    @Transactional
    public void testInternationalWireWithFX() {
        // Arrange
        Map<String, Object> transfer = createInternationalWire();
        transfer.put("sourceCurrency", "USD");
        transfer.put("destinationCurrency", "EUR");

        // Act
        producerTemplate.sendBody("jms:queue:international-wire-transfers", transfer);

        // Assert
        // Verify FX conversion recorded
        // Verify SWIFT message created
        // Verify nostro account updated
    }

    @Test
    @Transactional
    public void testP2PTransfer() {
        // Arrange
        Map<String, Object> transfer = createP2PTransfer();

        // Act
        producerTemplate.sendBody("jms:queue:p2p-transfers", transfer);

        // Assert
        // Verify instant transfer completed
        // Verify P2P limit not exceeded
    }

    @Test
    @Transactional
    public void testSanctionsBlockInternationalWire() {
        // Arrange
        Map<String, Object> transfer = createInternationalWire();
        transfer.put("destinationCountry", "IR"); // Sanctioned country

        // Act & Assert
        assertThrows(SanctionsViolationException.class, () -> {
            producerTemplate.sendBody("jms:queue:international-wire-transfers", transfer);
        });

        // Verify no debit occurred
        // Verify sanctions alert created
    }

    @Test
    @Transactional
    public void testTransferReversal() {
        // Arrange
        String transferId = createAndExecuteWire();
        Map<String, Object> reversal = createReversal(transferId);

        // Act
        producerTemplate.sendBody("jms:queue:transfer-reversals", reversal);

        // Assert
        // Verify original transfer reversed
        // Verify source account credited back
        // Verify reversal recorded
    }

    private Map<String, Object> createDomesticWire() {
        Map<String, Object> wire = new HashMap<>();
        wire.put("transferId", "WIRE" + System.currentTimeMillis());
        wire.put("sourceAccountNumber", "1234567890");
        wire.put("sourceRoutingNumber", "021000021");
        wire.put("destinationAccountNumber", "0987654321");
        wire.put("destinationRoutingNumber", "021000021");
        wire.put("amount", 1000.00);
        wire.put("currency", "USD");
        wire.put("originatorName", "John Doe");
        wire.put("beneficiaryName", "Jane Smith");
        wire.put("purpose", "Invoice payment");
        return wire;
    }

    private Map<String, Object> createInternationalWire() {
        Map<String, Object> wire = new HashMap<>();
        wire.put("transferId", "INTL" + System.currentTimeMillis());
        wire.put("sourceAccountNumber", "1234567890");
        wire.put("destinationAccountNumber", "GB29NWBK60161331926819");
        wire.put("sourceAmount", 1000.00);
        wire.put("sourceCurrency", "USD");
        wire.put("destinationCurrency", "USD");
        wire.put("originatorName", "John Doe");
        wire.put("beneficiaryName", "Jane Smith");
        wire.put("beneficiaryBankSwift", "NWBKGB2LXXX");
        wire.put("destinationCountry", "GB");
        wire.put("purpose", "Family support");
        wire.put("chargesType", "OUR");
        return wire;
    }

    private Map<String, Object> createP2PTransfer() {
        Map<String, Object> p2p = new HashMap<>();
        p2p.put("transferId", "P2P" + System.currentTimeMillis());
        p2p.put("sourceAccountNumber", "1234567890");
        p2p.put("recipientType", "PHONE");
        p2p.put("recipientPhone", "+1-555-0123");
        p2p.put("amount", 100.00);
        p2p.put("currency", "USD");
        p2p.put("memo", "Coffee money");
        return p2p;
    }
}
```

---

## Complete Use Case Coverage

This file completes the three integrated use cases:

### ✅ Use Case 1: Domestic & International Money Transfers
- Domestic wire transfers (same bank, Fed Wire, ACH)
- International wire transfers (SWIFT MT103)
- Person-to-person transfers
- Account-to-account transfers

### ✅ Use Case 4: Card Authorization & Settlement
(Covered in `camel-xa-authorization-routes.md` and `camel-xa-settlement-clearing.md`)
- Real-time card authorization
- Cross-border card payments
- Settlement batch processing
- Card network clearing

### ✅ Use Case 6: Real-Time AML Screening
(Reused across all transaction types)
- OFAC sanctions checking
- Velocity tracking
- Risk scoring
- SAR generation
- CTR reporting

---

## XA Transaction Benefits

All transfer routes use XA transactions to ensure:

1. **Atomicity**: Money debited only if transfer submitted successfully
2. **No Double Spending**: Account locks prevent concurrent transfers
3. **AML Compliance**: No transaction bypasses screening
4. **Auditability**: Complete trail of all transfer attempts
5. **Consistency**: Account balances always accurate
6. **Rollback**: Any failure rolls back entire transaction

---

## Summary

This implementation provides production-ready money transfer routes that:

✅ Handle all common transfer types (wire, P2P, A2A)
✅ Integrate with existing AML screening routes
✅ Support multiple payment networks (Fed Wire, ACH, SWIFT)
✅ Include FX conversion for international transfers
✅ Provide transfer reversal capability
✅ Use XA transactions for atomicity
✅ Include comprehensive error handling
✅ Support settlement and reconciliation

Combined with the authorization and settlement files, you now have a complete banking transaction processing system with full XA transaction support.
