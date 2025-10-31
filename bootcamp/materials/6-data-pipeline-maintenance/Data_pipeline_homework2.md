# Week 5 Data Pipeline Maintenance Homework

## Business Info  
Tableau is a visualization tool company offering different products like Tableau Desktop, Tableau Cloud, Tableau Pulse, etc. These products are provided to various companies. Companies can sign up, provide licenses to employees, and purchase additional features like Tableau Einstein and AI support.

---

## Pipelines:  
Below are the five pipelines which will support the business requirements:  
- Unit-level Profit needed for experiments:  
  - Profit = Subscription revenue minus expenses on all Tableau accounts at unit/license level  
- Aggregate profit pipeline reported to the investors:  
  - Total profit aggregated and reported weekly to investors  
- Aggregate growth reported to the investors:  
  - Total growth across Tableau product licenses, upgrades, and feature adoption reported weekly  
- Daily Growth needed for experiments:  
  - Tracks daily account growth, license changes, and new feature uptake  
- Aggregate Engagement reported to the investors:  
  - Measures usage metrics including user logins, dashboard views, and time spent per user  

---

## Pipeline Owners and On-Call Schedule  
- Unit-level profit needed for experiments:  
  - Primary Owner: Data Engineer 1  
  - Secondary Owner: Data Engineer 2  
- Aggregate profit reported to investors:  
  - Primary Owner: Data Engineer 2  
  - Secondary Owner: Data Engineer 3  
- Aggregate growth reported to investors:  
  - Primary Owner: Data Engineer 3  
  - Secondary Owner: Data Engineer 4  
- Daily growth needed for experiments:  
  - Primary Owner: Data Engineer 4  
  - Secondary Owner: Data Engineer 1  
- Aggregate engagement reported to investors:  
  - Primary Owner: Data Engineer 1  
  - Secondary Owner: Data Engineer 4  

---

## On-Call Schedule  
- Weekly rotation for primary and secondary owners among the 4 engineers.  
- Fair holiday shift swaps scheduled quarterly to distribute on-call holidays evenly.  
- Engineers monitor alerts on PagerDuty and Slack, respond promptly, and escalate per policy.

- Week 1  
    - Primary On-Call: Data Engineer 1  
    - Secondary On-Call: Data Engineer 2  
- Week 2  
    - Primary On-Call: Data Engineer 2  
    - Secondary On-Call: Data Engineer 3  
- Week 3  
    - Primary On-Call: Data Engineer 3  
    - Secondary On-Call: Data Engineer 4  
- Week 4  
    - Primary On-Call: Data Engineer 4  
    - Secondary On-Call: Data Engineer 1  

---

## Runbooks  
The pipelines reporting to investors — Aggregate profit, Aggregate growth, and Aggregate engagement — are detailed below with their runbooks.

### Runbook for Aggregate Profit Pipeline to Investors  
- **Pipeline Name:** Aggregate Profit Pipeline  
- **Types of Data:**  
  - Subscription revenue per product/license type  
  - Operational and support expenses  
- **Owners:**   
  - Primary Owner: Data Engineer 2  
  - Secondary Owner: Data Engineer 3  
- **Common Issues:**  
  - Delayed or incomplete cost feeds  
  - Multi-currency or fiscal calendar discrepancies  
  - Data backfills impacting historical profit figures  
- **SLAs:**  
  - Weekly data completeness target by Monday 10:00 UTC  
  - P0 alert acknowledgement within 15 minutes, resolution in 4 hours  
- **On-Call:**  
  - Monitored on weekly rotation by data engineers with 24/7 coverage  
  - Critical alerts immediately paged and handled during and after business hours  

---

### Runbook for Aggregate Growth Pipeline to Investors  
- **Pipeline Name:** Aggregate Growth Pipeline  
- **Types of Data:**  
  - License activations, upgrades, and cancellations  
  - New feature purchases and adoption metrics  
- **Owners:**  
  - Primary Owner: Data Engineer 3  
  - Secondary Owner: Data Engineer 4  
- **Common Issues:**  
  - Late or missing subscription event ingestion  
  - Incorrect effective dates on license changes  
  - Duplicate or out-of-order license events  
- **SLAs:**  
  - Weekly data completeness target by Monday 10:00 UTC  
  - P0 alert acknowledgement within 15 minutes, resolution in 4 hours  
- **On-Call:**  
  - Data engineering team monitors weekly with prompt incident response  

---

### Runbook for Aggregate Engagement Pipeline to Investors  
- **Pipeline Name:** Aggregate Engagement Pipeline  
- **Types of Data:**  
  - User activity events across Tableau products  
  - Session durations and feature usage metrics  
- **Owners:**  
  - Primary Owner: Data Engineer 1  
  - Secondary Owner: Data Engineer 4  
- **Common Issues:**  
  - Event ingestion delays or losses  
  - Duplicate event spikes  
  - Timestamp skews affecting join accuracy  
- **SLAs:**  
  - ≥99% event processing within 48 hours of event timestamp  
  - Issue resolution aimed within 1 week  
- **On-Call:**  
  - Primary owner handles pipeline on-call weekly  
  - Weekly 30-minute handoff scheduled to next primary owner  
  - SWE team contact available for troubleshooting  

