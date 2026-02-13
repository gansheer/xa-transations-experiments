# Apache Camel XA Transactions: Complete System Integration

## How Authorization, Settlement, and Money Transfer Routes Work Together

This document explains how the three main subsystems integrate to form a complete banking transaction processing platform with XA transactions.

---

## Table of Contents

1. [System Architecture Overview](#system-architecture-overview)
2. [Shared Components](#shared-components)
3. [Integration Points](#integration-points)
4. [Complete Transaction Flows](#complete-transaction-flows)
5. [XA Transaction Boundaries](#xa-transaction-boundaries)
6. [Data Flow Diagrams](#data-flow-diagrams)
7. [Real-World Scenarios](#real-world-scenarios)
8. [Deployment Architecture](#deployment-architecture)

---

## System Architecture Overview

```
┌─────────────────────────────────────────────────────────────────────────┐
│                   COMPLETE BANKING TRANSACTION PLATFORM                 │
├─────────────────────────────────────────────────────────────────────────┤
│                                                                         │
│  ┌───────────────────────────────────────────────────────────────┐    │
│  │  FILE 1: camel-xa-authorization-routes.md                      │    │
│  │  REAL-TIME AUTHORIZATION PROCESSING                            │    │
│  ├───────────────────────────────────────────────────────────────┤    │
│  │                                                                │    │
│  │  • International Card Authorization Orchestrator               │    │
│  │    └─> Coordinates card transactions                          │    │
│  │                                                                │    │
│  │  • AML Screening Routes (REUSABLE)                            │    │
│  │    ├─> aml-screening                                          │    │
│  │    ├─> aml-audit-log                                          │    │
│  │    ├─> aml-velocity-check                                     │    │
│  │    ├─> aml-sanctions-check                                    │    │
│  │    ├─> aml-risk-scoring                                       │    │
│  │    └─> aml-ctr-check                                          │    │
│  │                                                                │    │
│  │  • Card Authorization Routes                                   │    │
│  │    ├─> card-credit-check                                      │    │
│  │    ├─> card-create-hold                                       │    │
│  │    ├─> card-fraud-check                                       │    │
│  │    └─> card-rewards-reserve                                   │    │
│  │                                                                │    │
│  │  • International Payment Routes                                │    │
│  │    ├─> payment-record                                         │    │
│  │    ├─> payment-nostro-reserve                                 │    │
│  │    ├─> payment-fx-conversion                                  │    │
│  │    └─> payment-fees                                           │    │
│  │                                                                │    │
│  └───────────────────────────────────────────────────────────────┘    │
│                                  │                                     │
│                                  │ Calls                               │
│                                  ▼                                     │
│  ┌───────────────────────────────────────────────────────────────┐    │
│  │  FILE 2: camel-xa-settlement-clearing.md                       │    │
│  │  BATCH SETTLEMENT & CLEARING                                   │    │
│  ├───────────────────────────────────────────────────────────────┤    │
│  │                                                                │    │
│  │  • Settlement Batch Orchestrator                               │    │
│  │    └─> Processes authorized transactions daily                │    │
│  │                                                                │    │
│  │  • Settlement Conversion Routes                                │    │
│  │    └─> Converts authorization holds to charges                │    │
│  │                                                                │    │
│  │  • Card Network Clearing Routes                                │    │
│  │    └─> Submits to Visa/Mastercard                             │    │
│  │                                                                │    │
│  │  • Cross-Border Settlement Routes                              │    │
│  │    └─> SWIFT settlement execution                             │    │
│  │                                                                │    │
│  │  • Reconciliation Routes                                       │    │
│  │    └─> Daily reconciliation & variance detection              │    │
│  │                                                                │    │
│  └───────────────────────────────────────────────────────────────┘    │
│                                                                         │
│  ┌───────────────────────────────────────────────────────────────┐    │
│  │  FILE 3: camel-xa-money-transfer-routes.md                     │    │
│  │  STANDALONE MONEY TRANSFERS                                    │    │
│  ├───────────────────────────────────────────────────────────────┤    │
│  │                                                                │    │
│  │  • Domestic Wire Transfer Routes                               │    │
│  │    ├─> Same-bank transfers (instant)                          │    │
│  │    ├─> Fed Wire (high-value)                                  │    │
│  │    └─> ACH (batch)                                            │    │
│  │         │                                                      │    │
│  │         └─> Calls: direct:aml-screening (FROM FILE 1)        │    │
│  │                                                                │    │
│  │  • International Wire Transfer Routes                          │    │
│  │    ├─> SWIFT MT103 generation                                 │    │
│  │    ├─> FX conversion                                          │    │
│  │    └─> Nostro account management                              │    │
│  │         │                                                      │    │
│  │         └─> Calls: direct:aml-screening (FROM FILE 1)        │    │
│  │                                                                │    │
│  │  • P2P Transfer Routes                                        │    │
│  │    └─> Instant person-to-person transfers                     │    │
│  │         │                                                      │    │
│  │         └─> Calls: direct:aml-screening (FROM FILE 1)        │    │
│  │                                                                │    │
│  │  • A2A Transfer Routes                                        │    │
│  │    └─> Account-to-account transfers                           │    │
│  │                                                                │    │
│  └───────────────────────────────────────────────────────────────┘    │
│                                                                         │
└─────────────────────────────────────────────────────────────────────────┘

                    ┌────────────────────────────┐
                    │  SHARED INFRASTRUCTURE     │
                    ├────────────────────────────┤
                    │  • PostgreSQL (XA)         │
                    │  • Artemis JMS (XA)        │
                    │  • Narayana JTA Manager    │
                    │  • AML Screening Engine    │
                    │  • SWIFT Network           │
                    │  • Card Networks           │
                    └────────────────────────────┘
```

---

## Shared Components

### 1. AML Screening Routes (Core Reusable Component)

**Location:** `camel-xa-authorization-routes.md`

**Used By:**
- Card authorizations (File 1)
- Domestic wire transfers (File 3)
- International wire transfers (File 3)
- P2P transfers (File 3)
- A2A transfers (File 3 - simplified version)

**Integration Pattern:**

```java
// FILE 1: Card Authorization
from("jms:queue:international-card-authorizations?transacted=true")
    .transacted()
    .to("direct:aml-screening")  // ← Defined in File 1
    .to("direct:card-authorization")
    // ...

// FILE 3: Domestic Wire Transfer
from("jms:queue:domestic-wire-transfers?transacted=true")
    .transacted()
    .to("direct:aml-screening")  // ← REUSES route from File 1
    .to("direct:process-internal-wire")
    // ...

// FILE 3: International Wire Transfer
from("jms:queue:international-wire-transfers?transacted=true")
    .transacted()
    .to("direct:aml-screening")  // ← REUSES route from File 1
    .to("direct:process-international-wire")
    // ...
```

**Key Point:** The AML screening route is defined once in File 1 and reused by all transaction types. This ensures:
- Consistent AML screening across all products
- Single point of maintenance
- Unified compliance reporting

---

### 2. International Payment Routes

**Location:** `camel-xa-authorization-routes.md`

**Used By:**
- Card settlements (File 2)
- International wire transfers (File 3)

**Shared Components:**
- `payment-nostro-reserve`: Manages nostro accounts
- `payment-fx-conversion`: FX conversion logic
- `payment-fees`: Fee calculation
- SWIFT message generation

**Integration Pattern:**

```java
// FILE 1: Card authorization creates payment instruction
from("direct:international-payment")
    .to("direct:payment-record")           // Create payment record
    .to("direct:payment-nostro-reserve")   // Reserve nostro funds
    .to("direct:payment-fx-conversion")    // FX conversion
    .to("direct:payment-fees");            // Record fees

// FILE 2: Settlement executes the payment
from("direct:settlement-cross-border")
    .to("sql:UPDATE international_payments SET status = 'SETTLING'...")
    .to("direct:create-swift-mt103")       // REUSES SWIFT logic
    .to("jms:queue:swift-outgoing-messages");

// FILE 3: Wire transfer creates & executes payment
from("direct:process-international-wire")
    .to("direct:create-swift-wire-message") // Similar SWIFT logic
    .to("direct:submit-swift-wire");
```

---

### 3. Database Tables (Shared Schema)

**Shared Across All Files:**

```sql
-- AML tables (File 1, used by all)
aml_transaction_log
customer_velocity
country_sanctions
ofac_sdn_list
aml_risk_scores

-- Account tables (File 3, used by File 1 for card accounts)
accounts
credit_cards

-- Payment tables (File 1, used by Files 2 & 3)
international_payments
nostro_accounts
fx_conversions
fx_positions

-- Card tables (File 1, used by File 2)
card_transactions
card_fraud_scores

-- Wire transfer tables (File 3)
wire_transfers
ach_entries
fedwire_messages

-- Settlement tables (File 2)
card_network_clearing
settlement_transactions
settlement_log
```

---

## Integration Points

### Integration Point 1: Card Authorization → Settlement

```
DAY 1: AUTHORIZATION (File 1)
═══════════════════════════════════════════════════════════════
Customer swipes card in Europe (€100)
    ↓
from("jms:queue:international-card-authorizations")
    ├─> AML screening passes
    ├─> Card authorization hold created ($110)
    ├─> Payment instruction recorded:
    │   INSERT INTO international_payments
    │   (payment_id, authorization_id, status='INITIATED', ...)
    └─> Transaction status: AUTHORIZED

Database State After Authorization:
┌─────────────────────────────────────────────────────┐
│ card_transactions                                   │
├─────────────────────────────────────────────────────┤
│ authorization_id: AUTH123                           │
│ status: AUTHORIZED                                  │
│ amount: $110                                        │
└─────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────┐
│ credit_cards                                        │
├─────────────────────────────────────────────────────┤
│ available_credit: $4,890 (reduced by $110)         │
│ pending_authorizations: $110                        │
└─────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────┐
│ international_payments                              │
├─────────────────────────────────────────────────────┤
│ payment_id: PAY123                                  │
│ authorization_id: AUTH123                           │
│ status: INITIATED                                   │
│ local_amount: €100                                  │
└─────────────────────────────────────────────────────┘


DAY 1: SETTLEMENT (File 2)
═══════════════════════════════════════════════════════════════
11:00 PM - Settlement batch runs
    ↓
from("quartz://settlement-batch?cron=0+0+23+*+*+?")
    ├─> Query: SELECT * FROM card_transactions
    │         WHERE status='AUTHORIZED' AND settlement_date IS NULL
    │
    ├─> Finds AUTH123
    │
    └─> Send to: jms:queue:settlement-processing

from("jms:queue:settlement-processing?transacted=true")
    ├─> Convert hold to charge:
    │   UPDATE credit_cards SET
    │     current_balance = current_balance + $110,
    │     pending_authorizations = pending_authorizations - $110
    │
    ├─> Submit to Visa clearing
    │
    ├─> Process cross-border settlement:
    │   UPDATE international_payments SET status='SETTLING'
    │   WHERE authorization_id='AUTH123'
    │
    ├─> Create SWIFT MT103 message
    │
    └─> UPDATE card_transactions SET status='SETTLED'

Database State After Settlement:
┌─────────────────────────────────────────────────────┐
│ card_transactions                                   │
├─────────────────────────────────────────────────────┤
│ authorization_id: AUTH123                           │
│ status: SETTLED                                     │
│ settlement_date: 2026-02-14                         │
└─────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────┐
│ credit_cards                                        │
├─────────────────────────────────────────────────────┤
│ current_balance: $110 (charge posted)               │
│ available_credit: $4,890                            │
│ pending_authorizations: $0 (hold removed)           │
└─────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────┐
│ international_payments                              │
├─────────────────────────────────────────────────────┤
│ payment_id: PAY123                                  │
│ status: SETTLED                                     │
└─────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────┐
│ swift_messages                                      │
├─────────────────────────────────────────────────────┤
│ message_ref: MT103-20260214-001                     │
│ transfer_id: AUTH123                                │
│ status: SENT                                        │
│ amount: €100                                        │
└─────────────────────────────────────────────────────┘
```

---

### Integration Point 2: Money Transfer → AML Screening

```
DOMESTIC WIRE TRANSFER (File 3 calls File 1)
═══════════════════════════════════════════════════════════════
Customer initiates $50,000 wire transfer
    ↓
from("jms:queue:domestic-wire-transfers")  // File 3
    ├─> Validate transfer
    │
    ├─> Call AML screening (FROM FILE 1):
    │   .to("direct:aml-screening")
    │       │
    │       ├─> from("direct:aml-screening")  // File 1
    │       │   ├─> INSERT INTO aml_transaction_log
    │       │   ├─> UPDATE customer_velocity
    │       │   ├─> Check country_sanctions
    │       │   ├─> Check ofac_sdn_list
    │       │   ├─> Calculate risk score
    │       │   └─> If high amount: CREATE SAR
    │       │
    │       └─> Returns to File 3
    │
    ├─> Process wire transfer:
    │   ├─> Debit source account
    │   ├─> Submit to Fed Wire network
    │   └─> Record transfer
    │
    └─> Send confirmation

The SAME AML route is used by:
- Card authorizations (File 1)
- Domestic wires (File 3)
- International wires (File 3)
- P2P transfers (File 3)
```

---

### Integration Point 3: International Wire → Settlement

```
INTERNATIONAL WIRE TRANSFER (File 3)
═══════════════════════════════════════════════════════════════
Customer initiates $10,000 wire to India
    ↓
from("jms:queue:international-wire-transfers")  // File 3
    ├─> AML screening (REUSES File 1)
    ├─> Process wire:
    │   ├─> Debit USD account: $10,000
    │   ├─> Reserve nostro INR account: ₹850,000
    │   ├─> Record FX conversion (USD→INR @ 85)
    │   └─> INSERT INTO wire_transfers (status='PENDING')
    │
    ├─> Create SWIFT MT103
    └─> Submit to SWIFT

Later: SWIFT Confirmation (File 3)
    ↓
from("jms:queue:swift-incoming-confirmations")  // File 3
    ├─> Parse SWIFT MT910 (Confirmation)
    ├─> UPDATE wire_transfers SET status='COMPLETED'
    ├─> UPDATE nostro_accounts:
    │   pending_settlements -= ₹850,000
    │   settled_amount += ₹850,000
    └─> Notify customer

This uses the SAME nostro account management as:
- Card settlements (File 2)
- Other international wires (File 3)
```

---

## Complete Transaction Flows

### Flow 1: Customer Buys Product Overseas (Card)

```
┌─────────────────────────────────────────────────────────────────────┐
│ COMPLETE CARD TRANSACTION FLOW (Files 1 + 2)                       │
├─────────────────────────────────────────────────────────────────────┤
│                                                                     │
│ T+0 (Authorization - Real-time)                                    │
│ ═══════════════════════════════════════════════════════════════    │
│ Customer swipes card in Paris (€500)                               │
│     ↓                                                               │
│ FILE 1: Authorization Route (XA Transaction #1)                    │
│     ├─> AML Screening                                              │
│     │   ├─> Log transaction                                        │
│     │   ├─> Check velocity (OK)                                    │
│     │   ├─> Check sanctions (France = OK)                          │
│     │   └─> Risk score: 25 (low)                                   │
│     │                                                               │
│     ├─> Card Authorization                                         │
│     │   ├─> Check credit: $5,000 available (OK)                    │
│     │   ├─> Create hold: $550 (€500 @ 1.10 rate)                  │
│     │   ├─> Fraud check: Score 15 (low)                            │
│     │   └─> Reserve rewards: 550 points                            │
│     │                                                               │
│     ├─> Payment Initiation                                         │
│     │   ├─> Record payment instruction                             │
│     │   ├─> Reserve €500 in EUR nostro account                     │
│     │   └─> Record FX conversion                                   │
│     │                                                               │
│     └─> COMMIT → Authorization APPROVED                            │
│                                                                     │
│ Database State:                                                     │
│   • card_transactions: status=AUTHORIZED, amount=$550              │
│   • credit_cards: pending_authorizations=$550                      │
│   • international_payments: status=INITIATED                       │
│   • nostro_accounts: pending_settlements=€500                      │
│                                                                     │
│                                                                     │
│ T+0 (Settlement - Batch at 11 PM)                                  │
│ ═══════════════════════════════════════════════════════════════    │
│ FILE 2: Settlement Route (XA Transaction #2)                       │
│     ├─> Query authorized transactions                              │
│     ├─> Convert hold to charge:                                    │
│     │   UPDATE credit_cards:                                       │
│     │     current_balance += $550                                  │
│     │     pending_authorizations -= $550                           │
│     │                                                               │
│     ├─> Submit to Visa clearing ($548 after fees)                  │
│     │                                                               │
│     ├─> Cross-border settlement:                                   │
│     │   ├─> UPDATE international_payments (status=SETTLING)        │
│     │   ├─> Create SWIFT MT103 (€500 to merchant's bank)          │
│     │   └─> Submit to SWIFT network                                │
│     │                                                               │
│     ├─> Post rewards: 550 points → available_points                │
│     │                                                               │
│     └─> COMMIT → Settlement COMPLETED                              │
│                                                                     │
│ Database State:                                                     │
│   • card_transactions: status=SETTLED                              │
│   • credit_cards: current_balance=$550, pending_auth=$0            │
│   • international_payments: status=SETTLED                         │
│   • swift_messages: message sent                                   │
│   • rewards_accounts: available_points=550                         │
│                                                                     │
│                                                                     │
│ T+2 (Clearing - External Networks)                                 │
│ ═══════════════════════════════════════════════════════════════    │
│ • Visa processes clearing file                                     │
│ • SWIFT delivers payment to merchant's bank in France              │
│ • Merchant receives €500                                           │
│                                                                     │
│                                                                     │
│ T+3 (Reconciliation)                                                │
│ ═══════════════════════════════════════════════════════════════    │
│ FILE 2: Reconciliation Route                                       │
│     ├─> Daily reconciliation report                                │
│     ├─> Card network reconciliation (Visa)                         │
│     └─> SWIFT confirmation matching                                │
│                                                                     │
└─────────────────────────────────────────────────────────────────────┘
```

---

### Flow 2: Customer Sends International Wire Transfer

```
┌─────────────────────────────────────────────────────────────────────┐
│ COMPLETE INTERNATIONAL WIRE FLOW (Files 1 + 3)                     │
├─────────────────────────────────────────────────────────────────────┤
│                                                                     │
│ T+0 (Wire Initiation - Real-time)                                  │
│ ═══════════════════════════════════════════════════════════════    │
│ Customer initiates $10,000 wire to family in India                 │
│     ↓                                                               │
│ FILE 3: International Wire Route (XA Transaction)                  │
│     ├─> Validate transfer                                          │
│     │   ├─> Check source account exists                            │
│     │   ├─> Check SWIFT code valid                                 │
│     │   └─> Check currency supported (INR = Yes)                   │
│     │                                                               │
│     ├─> AML Screening (CALLS FILE 1)                               │
│     │   ├─> from("direct:aml-screening")  ← FROM FILE 1            │
│     │   ├─> Log in aml_transaction_log                             │
│     │   ├─> Update velocity tracking                               │
│     │   ├─> Check India sanctions (OK)                             │
│     │   ├─> Risk score: 55 (medium)                                │
│     │   └─> Amount >$10K: CREATE CTR report                        │
│     │                                                               │
│     ├─> Process Wire                                               │
│     │   ├─> Calculate FX: $10,000 → ₹850,000 (rate 85)            │
│     │   ├─> Debit USD account: $10,000                             │
│     │   ├─> Reserve INR nostro: ₹850,000                           │
│     │   └─> Record FX conversion                                   │
│     │                                                               │
│     ├─> Create SWIFT MT103                                         │
│     │   ├─> Generate reference: MT103-20260214-001                 │
│     │   ├─> Build SWIFT message                                    │
│     │   └─> INSERT INTO swift_messages                             │
│     │                                                               │
│     ├─> Submit to SWIFT                                            │
│     │   └─> JMS: swift-outgoing-messages (XA transacted)           │
│     │                                                               │
│     └─> COMMIT → Wire SENT                                         │
│                                                                     │
│ Database State:                                                     │
│   • accounts: USD balance -= $10,000                               │
│   • wire_transfers: status=SENT, amount=$10,000                    │
│   • nostro_accounts: pending_settlements=₹850,000                  │
│   • swift_messages: status=PENDING_SEND                            │
│   • fx_conversions: USD→INR conversion recorded                    │
│   • aml_transaction_log: transaction logged                        │
│   • ctr_reports: CTR filed (amount >$10K)                          │
│                                                                     │
│                                                                     │
│ T+2 (SWIFT Confirmation - Async)                                   │
│ ═══════════════════════════════════════════════════════════════    │
│ SWIFT network delivers payment to beneficiary bank in India        │
│     ↓                                                               │
│ FILE 3: SWIFT Confirmation Route                                   │
│     ├─> Receive SWIFT MT910 (Confirmation)                         │
│     ├─> UPDATE wire_transfers (status=COMPLETED)                   │
│     ├─> UPDATE nostro_accounts:                                    │
│     │   pending_settlements -= ₹850,000                            │
│     │   settled_amount += ₹850,000                                 │
│     └─> Notify customer                                            │
│                                                                     │
│ Database State:                                                     │
│   • wire_transfers: status=COMPLETED                               │
│   • nostro_accounts: settled                                       │
│   • Customer receives confirmation                                 │
│                                                                     │
└─────────────────────────────────────────────────────────────────────┘
```

---

### Flow 3: Customer Sends P2P Transfer

```
┌─────────────────────────────────────────────────────────────────────┐
│ COMPLETE P2P TRANSFER FLOW (Files 1 + 3)                           │
├─────────────────────────────────────────────────────────────────────┤
│                                                                     │
│ T+0 (P2P Transfer - Real-time)                                     │
│ ═══════════════════════════════════════════════════════════════    │
│ Customer sends $100 to friend via phone number                     │
│     ↓                                                               │
│ FILE 3: P2P Transfer Route (XA Transaction)                        │
│     ├─> Resolve Recipient                                          │
│     │   ├─> Query: SELECT * FROM p2p_enrollments                   │
│     │   │         WHERE phone_number='+1-555-0123'                 │
│     │   └─> Found: account_number=9876543210                       │
│     │                                                               │
│     ├─> Validate Transfer                                          │
│     │   ├─> Check source balance: $5,000 (OK)                      │
│     │   ├─> Check P2P limits: Daily $500/$2,000 limit (OK)         │
│     │   └─> Check amount: $100 (OK)                                │
│     │                                                               │
│     ├─> P2P AML Screening (SIMPLIFIED)                             │
│     │   ├─> Check daily P2P velocity                               │
│     │   ├─> Log in aml_transaction_log                             │
│     │   └─> Amount <$1,000: Skip full AML                          │
│     │                                                               │
│     ├─> Process Transfer                                           │
│     │   ├─> Lock accounts (ordered to prevent deadlock)            │
│     │   ├─> Debit source: $100                                     │
│     │   ├─> Credit destination: $100                               │
│     │   └─> INSERT INTO p2p_transfers                              │
│     │                                                               │
│     └─> COMMIT → Transfer COMPLETED (instant!)                     │
│                                                                     │
│ Database State:                                                     │
│   • accounts[1234567890]: balance -= $100                          │
│   • accounts[9876543210]: balance += $100                          │
│   • p2p_transfers: status=COMPLETED                                │
│   • Both customers receive push notifications                      │
│                                                                     │
└─────────────────────────────────────────────────────────────────────┘
```

---

## XA Transaction Boundaries

### Transaction Boundary 1: Card Authorization (File 1)

```
┌─────────────────────────────────────────────────────────────┐
│ XA TRANSACTION: Card Authorization                         │
├─────────────────────────────────────────────────────────────┤
│                                                             │
│ START XA TRANSACTION                                        │
│   ↓                                                         │
│ JMS: Consume message from queue (XA Resource #1)           │
│   ↓                                                         │
│ SQL: INSERT INTO aml_transaction_log (XA Resource #2)      │
│ SQL: UPDATE customer_velocity                              │
│ SQL: SELECT country_sanctions                              │
│ SQL: INSERT INTO aml_risk_scores                           │
│   ↓                                                         │
│ SQL: SELECT credit_cards FOR UPDATE (pessimistic lock)     │
│ SQL: UPDATE credit_cards (create hold)                     │
│ SQL: INSERT INTO card_transactions                         │
│ SQL: INSERT INTO card_fraud_scores                         │
│   ↓                                                         │
│ SQL: INSERT INTO international_payments                    │
│ SQL: UPDATE nostro_accounts                                │
│ SQL: INSERT INTO fx_conversions                            │
│   ↓                                                         │
│ JMS: Send to card-network-interchange (XA Resource #3)     │
│ JMS: Send to swift-payment-instructions (XA Resource #4)   │
│   ↓                                                         │
│ 2-PHASE COMMIT                                             │
│   Phase 1: All resources vote YES/NO                       │
│   Phase 2: If all YES → COMMIT, else → ROLLBACK            │
│                                                             │
│ END XA TRANSACTION                                          │
└─────────────────────────────────────────────────────────────┘

XA Resources Participating:
1. Artemis JMS (message consumption)
2. PostgreSQL (all SQL operations)
3. Artemis JMS (card network queue)
4. Artemis JMS (SWIFT queue)

If ANY resource fails, ALL rollback:
- Message returns to queue
- No database changes
- No downstream messages sent
```

---

### Transaction Boundary 2: Settlement Processing (File 2)

```
┌─────────────────────────────────────────────────────────────┐
│ XA TRANSACTION: Settlement Processing                      │
├─────────────────────────────────────────────────────────────┤
│                                                             │
│ START XA TRANSACTION                                        │
│   ↓                                                         │
│ JMS: Consume from settlement-processing (XA Resource #1)   │
│   ↓                                                         │
│ SQL: SELECT credit_cards FOR UPDATE (XA Resource #2)       │
│ SQL: UPDATE credit_cards (convert hold to charge)          │
│   ↓                                                         │
│ SQL: INSERT INTO card_network_clearing                     │
│ SQL: UPDATE card_network_accounts                          │
│ JMS: Send to visa-clearing-submissions (XA Resource #3)    │
│   ↓                                                         │
│ SQL: UPDATE international_payments                         │
│ SQL: UPDATE nostro_accounts                                │
│ SQL: INSERT INTO swift_messages                            │
│ JMS: Send to swift-outgoing-messages (XA Resource #4)      │
│   ↓                                                         │
│ SQL: UPDATE rewards_accounts                               │
│ SQL: DELETE FROM rewards_pending                           │
│   ↓                                                         │
│ SQL: UPDATE card_transactions (status=SETTLED)             │
│ SQL: INSERT INTO settlement_log                            │
│   ↓                                                         │
│ 2-PHASE COMMIT                                             │
│                                                             │
│ END XA TRANSACTION                                          │
└─────────────────────────────────────────────────────────────┘

Critical: Settlement is atomic with authorization data
- If SWIFT fails: charge rolled back, authorization hold restored
- If Visa clearing fails: entire settlement rolled back
- Customer never charged unless ALL systems confirm
```

---

### Transaction Boundary 3: International Wire (File 3)

```
┌─────────────────────────────────────────────────────────────┐
│ XA TRANSACTION: International Wire Transfer                │
├─────────────────────────────────────────────────────────────┤
│                                                             │
│ START XA TRANSACTION                                        │
│   ↓                                                         │
│ JMS: Consume from intl-wire-transfers (XA Resource #1)     │
│   ↓                                                         │
│ CALL: direct:aml-screening (FROM FILE 1)                   │
│   ├─> SQL: INSERT INTO aml_transaction_log                 │
│   ├─> SQL: UPDATE customer_velocity                        │
│   ├─> SQL: SELECT country_sanctions                        │
│   └─> SQL: INSERT INTO aml_risk_scores                     │
│        (All participate in SAME XA transaction)            │
│   ↓                                                         │
│ SQL: UPDATE accounts (debit source) (XA Resource #2)       │
│ SQL: UPDATE nostro_accounts (reserve funds)                │
│ SQL: INSERT INTO wire_transfers                            │
│ SQL: INSERT INTO fx_conversions                            │
│   ↓                                                         │
│ SQL: INSERT INTO swift_messages                            │
│ JMS: Send to swift-outgoing-messages (XA Resource #3)      │
│   ↓                                                         │
│ 2-PHASE COMMIT                                             │
│                                                             │
│ END XA TRANSACTION                                          │
└─────────────────────────────────────────────────────────────┘

Key: AML screening from File 1 participates in File 3's XA transaction
- Single atomic unit across both route files
- No partial wire transfers
```

---

## Data Flow Diagrams

### Diagram 1: Shared AML Screening Data Flow

```
┌─────────────────────────────────────────────────────────────────┐
│                   AML SCREENING DATA FLOW                       │
│                 (Shared across all files)                       │
└─────────────────────────────────────────────────────────────────┘

Transaction Sources:
┌──────────────┐  ┌──────────────┐  ┌──────────────┐  ┌──────────┐
│ Card Auth    │  │ Domestic     │  │ Intl Wire    │  │ P2P      │
│ (File 1)     │  │ Wire (File 3)│  │ (File 3)     │  │ (File 3) │
└──────┬───────┘  └──────┬───────┘  └──────┬───────┘  └─────┬────┘
       │                 │                 │                 │
       └─────────────────┴─────────────────┴─────────────────┘
                                 │
                                 ▼
                    ┌────────────────────────┐
                    │ direct:aml-screening   │
                    │ (Defined in File 1)    │
                    └────────────────────────┘
                                 │
                ┌────────────────┼────────────────┐
                │                │                │
                ▼                ▼                ▼
    ┌──────────────────┐ ┌──────────────┐ ┌─────────────┐
    │ aml_transaction  │ │ customer_    │ │ country_    │
    │ _log             │ │ velocity     │ │ sanctions   │
    └──────────────────┘ └──────────────┘ └─────────────┘
                │                │                │
                └────────────────┼────────────────┘
                                 ▼
                    ┌────────────────────────┐
                    │ aml_risk_scores        │
                    │ (Composite risk score) │
                    └────────────────────────┘
                                 │
                    ┌────────────┴────────────┐
                    │                         │
                    ▼                         ▼
          ┌──────────────────┐    ┌──────────────────┐
          │ Risk < 80:       │    │ Risk >= 80:      │
          │ APPROVED         │    │ CREATE SAR       │
          └──────────────────┘    └──────────────────┘

All transactions share the same:
- AML audit log
- Velocity tracking
- Risk scoring algorithms
- Sanctions lists
- Compliance reporting
```

---

### Diagram 2: Cross-Border Payment Data Flow

```
┌─────────────────────────────────────────────────────────────────┐
│            CROSS-BORDER PAYMENT DATA FLOW                       │
│         (Shared between Files 1, 2, and 3)                      │
└─────────────────────────────────────────────────────────────────┘

Payment Initiation:
┌──────────────┐           ┌──────────────┐
│ Card Auth    │           │ Intl Wire    │
│ (File 1)     │           │ (File 3)     │
└──────┬───────┘           └──────┬───────┘
       │                          │
       │ CREATE payment           │ CREATE payment
       │ instruction              │ instruction
       │                          │
       └──────────┬───────────────┘
                  ▼
    ┌──────────────────────────────────┐
    │ international_payments           │
    │ ┌──────────────────────────────┐ │
    │ │ payment_id: PAY123           │ │
    │ │ status: INITIATED            │ │
    │ │ amount: $1000                │ │
    │ │ local_amount: €900           │ │
    │ └──────────────────────────────┘ │
    └──────────────────────────────────┘
                  │
                  │ RESERVE funds
                  ▼
    ┌──────────────────────────────────┐
    │ nostro_accounts                  │
    │ ┌──────────────────────────────┐ │
    │ │ currency: EUR                │ │
    │ │ available_balance -= €900    │ │
    │ │ pending_settlements += €900  │ │
    │ └──────────────────────────────┘ │
    └──────────────────────────────────┘
                  │
                  │ RECORD conversion
                  ▼
    ┌──────────────────────────────────┐
    │ fx_conversions                   │
    │ ┌──────────────────────────────┐ │
    │ │ from_currency: USD           │ │
    │ │ to_currency: EUR             │ │
    │ │ exchange_rate: 1.11          │ │
    │ └──────────────────────────────┘ │
    └──────────────────────────────────┘

Settlement Execution (File 2 or File 3):
                  │
                  │ SETTLEMENT triggered
                  ▼
    ┌──────────────────────────────────┐
    │ UPDATE international_payments    │
    │ status: INITIATED → SETTLING     │
    └──────────────────────────────────┘
                  │
                  │ CREATE SWIFT message
                  ▼
    ┌──────────────────────────────────┐
    │ swift_messages                   │
    │ ┌──────────────────────────────┐ │
    │ │ message_ref: MT103-001       │ │
    │ │ message_type: MT103          │ │
    │ │ amount: €900                 │ │
    │ │ status: PENDING_SEND         │ │
    │ └──────────────────────────────┘ │
    └──────────────────────────────────┘
                  │
                  │ SEND via SWIFT network
                  ▼
    ┌──────────────────────────────────┐
    │ JMS: swift-outgoing-messages     │
    │ (XA transacted)                  │
    └──────────────────────────────────┘
                  │
                  │ CONFIRMATION received (async)
                  ▼
    ┌──────────────────────────────────┐
    │ UPDATE nostro_accounts           │
    │ pending_settlements -= €900      │
    │ settled_amount += €900           │
    └──────────────────────────────────┘
```

---

## Real-World Scenarios

### Scenario 1: Black Friday - High Volume Processing

```
Business Context:
- Black Friday: 10,000 card transactions/minute
- Mix of domestic and international transactions
- Must process quickly while maintaining AML compliance

System Behavior:

AUTHORIZATION (File 1):
┌─────────────────────────────────────────────────────────────┐
│ 10,000 concurrent authorization requests                   │
├─────────────────────────────────────────────────────────────┤
│                                                             │
│ Each authorization (XA transaction):                        │
│   • AML screening: ~50ms                                    │
│   • Card authorization: ~30ms                               │
│   • Payment initiation: ~20ms                               │
│   • Total: ~100ms                                           │
│                                                             │
│ Database:                                                   │
│   • Connection pool: 100 connections                        │
│   • XA transactions: All-or-nothing per authorization       │
│   • No blocking between different customers                 │
│                                                             │
│ Result:                                                     │
│   • 10,000 transactions/minute = 167/second                 │
│   • Each completes in ~100ms                                │
│   • All AML screened                                        │
│   • Zero partial authorizations                             │
│                                                             │
└─────────────────────────────────────────────────────────────┘

SETTLEMENT (File 2):
┌─────────────────────────────────────────────────────────────┐
│ 11 PM: Settlement batch processes 600,000 transactions     │
├─────────────────────────────────────────────────────────────┤
│                                                             │
│ Batch processing:                                           │
│   • Query authorized transactions: 600,000 records          │
│   • Split into JMS queue: 1,000 messages/batch              │
│   • Process in parallel: 50 threads                         │
│   • Each settlement: ~200ms                                 │
│                                                             │
│ Performance:                                                │
│   • 50 settlements/second × 3600 seconds = 180,000/hour     │
│   • 600,000 transactions in ~3.3 hours                      │
│   • Completes by 2:30 AM                                    │
│                                                             │
│ XA Guarantees:                                              │
│   • Each settlement is atomic                               │
│   • Failures automatically retry (max 3 times)              │
│   • Manual review queue after max retries                   │
│   • Zero lost transactions                                  │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

---

### Scenario 2: Sanctions List Update - System Resilience

```
Business Context:
- OFAC adds new sanctioned entity at 2 PM
- System must immediately block all transactions to that entity
- In-flight transactions must be handled correctly

System Behavior:

2:00 PM - Sanctions Update:
┌─────────────────────────────────────────────────────────────┐
│ UPDATE country_sanctions SET is_sanctioned=true            │
│ WHERE country_code='XX'                                     │
└─────────────────────────────────────────────────────────────┘

2:00:01 PM - Card Authorization Attempt (File 1):
┌─────────────────────────────────────────────────────────────┐
│ XA Transaction started at 1:59:59 PM (before update)       │
│   ├─> AML screening reads old data                         │
│   ├─> Country 'XX' shows: is_sanctioned=false              │
│   └─> Transaction continues...                             │
│                                                             │
│ ISSUE: Sanctions updated at 2:00:00 PM during processing   │
│                                                             │
│ RESOLUTION:                                                 │
│   ├─> XA isolation level: READ COMMITTED                   │
│   ├─> Transaction sees snapshot from 1:59:59 PM            │
│   ├─> Completes with old data (OK - transaction started    │
│   │   before sanctions update)                             │
│   └─> Next transaction at 2:00:02 PM will see new data    │
│                                                             │
│ COMPLIANCE:                                                 │
│   ├─> Async job reviews all transactions after 2:00 PM     │
│   ├─> Any to country 'XX' flagged for review              │
│   ├─> Reversals processed if needed                        │
│   └─> SAR filed for any suspicious activity                │
└─────────────────────────────────────────────────────────────┘

2:00:05 PM - Next Authorization Attempt:
┌─────────────────────────────────────────────────────────────┐
│ XA Transaction:                                             │
│   ├─> AML screening                                         │
│   ├─> SELECT * FROM country_sanctions                      │
│   │   WHERE country_code='XX'                              │
│   ├─> Result: is_sanctioned=true                           │
│   └─> THROW SanctionsViolationException                    │
│                                                             │
│ XA ROLLBACK:                                                │
│   ├─> No card authorization                                 │
│   ├─> No payment initiation                                 │
│   ├─> Message returned to queue                            │
│   └─> Sanctions alert created                              │
│                                                             │
│ Customer receives: "Transaction declined - please contact   │
│                     customer service"                       │
└─────────────────────────────────────────────────────────────┘
```

---

### Scenario 3: System Failure During Settlement

```
Business Context:
- Settlement batch processing 100,000 transactions
- SWIFT network fails at transaction #50,000
- System must handle gracefully

System Behavior:

Transaction #50,000 (File 2):
┌─────────────────────────────────────────────────────────────┐
│ XA Transaction (Settlement):                                │
│   ├─> Convert authorization hold to charge ✓               │
│   ├─> Submit to Visa clearing ✓                            │
│   ├─> Update international_payments ✓                       │
│   ├─> Create SWIFT MT103 message ✓                         │
│   ├─> Submit to JMS: swift-outgoing-messages               │
│   │    └─> JMS broker connection FAILED ✗                  │
│   │                                                         │
│   └─> XA 2-PHASE COMMIT:                                   │
│       Phase 1 (Prepare):                                    │
│         ├─> PostgreSQL: YES (can commit)                    │
│         └─> Artemis JMS: NO (connection failed)            │
│       Phase 2 (Commit/Rollback):                            │
│         └─> One resource voted NO → ROLLBACK ALL           │
│                                                             │
│ ROLLBACK ACTIONS:                                           │
│   ├─> Card charge reversed (hold restored)                 │
│   ├─> Visa clearing submission rolled back                 │
│   ├─> international_payments status unchanged              │
│   ├─> SWIFT message not created                            │
│   └─> Transaction #50,000 returned to queue                │
│                                                             │
│ CUSTOMER IMPACT:                                            │
│   • Card still shows pending authorization (hold)           │
│   • NO charge posted to account                             │
│   • NO incorrect billing                                    │
│   • Will be processed in next retry                         │
└─────────────────────────────────────────────────────────────┘

Automatic Recovery:
┌─────────────────────────────────────────────────────────────┐
│ Settlement Retry Route (File 2):                            │
│   ├─> Transaction #50,000 reprocessed after 5 minutes      │
│   ├─> SWIFT network now available                          │
│   ├─> Settlement completes successfully                     │
│   └─> Customer charged correctly                            │
│                                                             │
│ Transactions #50,001 - #100,000:                            │
│   ├─> Continue processing normally                          │
│   ├─> Each has its own XA transaction                       │
│   ├─> Independent of #50,000's failure                      │
│   └─> No cascading failures                                 │
└─────────────────────────────────────────────────────────────┘
```

---

## Deployment Architecture

### Production Deployment Topology

```
┌───────────────────────────────────────────────────────────────────┐
│                     PRODUCTION ENVIRONMENT                        │
├───────────────────────────────────────────────────────────────────┤
│                                                                   │
│  ┌─────────────────────────────────────────────────────────────┐ │
│  │ APPLICATION LAYER (Camel Quarkus Instances)                 │ │
│  ├─────────────────────────────────────────────────────────────┤ │
│  │                                                             │ │
│  │  ┌──────────────────┐  ┌──────────────────┐               │ │
│  │  │ Authorization    │  │ Authorization    │               │ │
│  │  │ Service (File 1) │  │ Service (File 1) │               │ │
│  │  │ • Pod 1          │  │ • Pod 2          │  (Replicas)   │ │
│  │  │ • Real-time      │  │ • Real-time      │               │ │
│  │  │ • Stateless      │  │ • Stateless      │               │ │
│  │  └──────────────────┘  └──────────────────┘               │ │
│  │                                                             │ │
│  │  ┌──────────────────┐  ┌──────────────────┐               │ │
│  │  │ Settlement       │  │ Settlement       │               │ │
│  │  │ Service (File 2) │  │ Service (File 2) │               │ │
│  │  │ • Pod 1          │  │ • Pod 2          │  (Replicas)   │ │
│  │  │ • Batch          │  │ • Batch          │               │ │
│  │  │ • Scheduled      │  │ • Scheduled      │               │ │
│  │  └──────────────────┘  └──────────────────┘               │ │
│  │                                                             │ │
│  │  ┌──────────────────┐  ┌──────────────────┐               │ │
│  │  │ Money Transfer   │  │ Money Transfer   │               │ │
│  │  │ Service (File 3) │  │ Service (File 3) │               │ │
│  │  │ • Pod 1          │  │ • Pod 2          │  (Replicas)   │ │
│  │  │ • Real-time      │  │ • Real-time      │               │ │
│  │  │ • Stateless      │  │ • Stateless      │               │ │
│  │  └──────────────────┘  └──────────────────┘               │ │
│  │                                                             │ │
│  └─────────────────────────────────────────────────────────────┘ │
│                                  │                                │
│                                  │ XA Protocol                    │
│                                  ▼                                │
│  ┌─────────────────────────────────────────────────────────────┐ │
│  │ DATA LAYER (XA-Capable Resources)                          │ │
│  ├─────────────────────────────────────────────────────────────┤ │
│  │                                                             │ │
│  │  ┌────────────────────────────────────────┐                │ │
│  │  │ PostgreSQL Cluster (Primary + Replica) │                │ │
│  │  │ • XA transaction support                │                │ │
│  │  │ • Shared by all services                │                │ │
│  │  │ • All tables from Files 1, 2, 3         │                │ │
│  │  └────────────────────────────────────────┘                │ │
│  │                                                             │ │
│  │  ┌────────────────────────────────────────┐                │ │
│  │  │ Artemis JMS Broker Cluster             │                │ │
│  │  │ • XA transaction support                │                │ │
│  │  │ • All queues from Files 1, 2, 3         │                │ │
│  │  │ • Message persistence                   │                │ │
│  │  └────────────────────────────────────────┘                │ │
│  │                                                             │ │
│  └─────────────────────────────────────────────────────────────┘ │
│                                  │                                │
│                                  │                                │
│                                  ▼                                │
│  ┌─────────────────────────────────────────────────────────────┐ │
│  │ EXTERNAL SYSTEMS                                            │ │
│  ├─────────────────────────────────────────────────────────────┤ │
│  │                                                             │ │
│  │  • SWIFT Network (MT103 messages)                          │ │
│  │  • Fed Wire Network                                        │ │
│  │  • ACH Network                                             │ │
│  │  • Visa/Mastercard Networks                                │ │
│  │                                                             │ │
│  └─────────────────────────────────────────────────────────────┘ │
│                                                                   │
└───────────────────────────────────────────────────────────────────┘

Key Deployment Points:
• All services share same PostgreSQL database
• All services share same JMS broker
• AML routes (File 1) deployed with all services
• Each service can scale independently
• XA transactions work across service boundaries
```

---

## Summary

### How The Three Files Work Together

| Aspect | Integration Pattern |
|--------|---------------------|
| **AML Screening** | File 1 defines routes, Files 3 calls them via `direct:aml-screening` |
| **Database** | Single shared schema, all files read/write same tables |
| **JMS Queues** | Shared broker, different queues per transaction type |
| **XA Transactions** | Each file has its own XA boundaries, but can participate in others |
| **Payment Processing** | File 1 initiates, File 2 settles, File 3 handles wires independently |
| **SWIFT** | Files 1 & 2 for card settlements, File 3 for wire transfers |
| **Nostro Accounts** | Shared resource managed by all files |
| **FX Conversion** | Common logic used by Files 1, 2, and 3 |

### Key Integration Benefits

1. **Code Reuse**
   - AML screening written once, used everywhere
   - SWIFT message generation shared
   - FX conversion logic reused

2. **Data Consistency**
   - Single database ensures consistency
   - XA transactions prevent partial updates
   - Shared nostro accounts properly managed

3. **Operational Efficiency**
   - Single AML compliance engine
   - Unified reconciliation (File 2)
   - Centralized monitoring

4. **Regulatory Compliance**
   - All transactions screened identically
   - Complete audit trail across all products
   - Consistent SAR/CTR filing

5. **Scalability**
   - Services can scale independently
   - Shared infrastructure efficiently utilized
   - No duplication of resources

This architecture provides a production-ready, enterprise-grade banking transaction processing platform with complete XA transaction support across all transaction types.
