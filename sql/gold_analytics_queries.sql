-- Executive KPI queries over the Gold star schema (Databricks SQL / AI-BI).
-- Replace healthcare_dev with healthcare_prod in production.
-- Tables: gold.dim_hospital, gold.dim_drug, gold.dim_date,
--         gold.fact_adverse_events_daily, gold.fact_drug_recalls, gold.gold_exec_kpis

-- =====================================================================
-- Q1. Executive KPI snapshot (latest batch)
-- =====================================================================
SELECT metric_name, metric_value, metric_date, batch_id
FROM healthcare_dev.gold.gold_exec_kpis
WHERE batch_id = (SELECT MAX(batch_id) FROM healthcare_dev.gold.gold_exec_kpis)
ORDER BY metric_name;

-- =====================================================================
-- Q2. Top drugs by serious adverse events (last 90 days)
-- =====================================================================
SELECT drug_name,
       SUM(event_count)    AS total_events,
       SUM(serious_count)  AS serious_events,
       ROUND(100.0 * SUM(serious_count) / SUM(event_count), 1) AS serious_pct
FROM healthcare_dev.gold.fact_adverse_events_daily
WHERE event_date >= CURRENT_DATE - INTERVAL 90 DAY
GROUP BY drug_name
ORDER BY serious_events DESC
LIMIT 20;

-- =====================================================================
-- Q3. Recall risk: Class I/II/III counts by state (last 12 months)
-- =====================================================================
SELECT state, classification, COUNT(*) AS recalls
FROM healthcare_dev.gold.fact_drug_recalls
WHERE event_date >= CURRENT_DATE - INTERVAL 12 MONTH
GROUP BY state, classification
ORDER BY recalls DESC
LIMIT 50;

-- =====================================================================
-- Q4. Hospital quality distribution by state (CMS overall rating 1-5)
-- =====================================================================
SELECT state,
       COUNT(*)                                        AS hospitals,
       ROUND(AVG(overall_rating), 2)                   AS avg_rating,
       SUM(CASE WHEN overall_rating = 5 THEN 1 ELSE 0 END) AS five_star,
       SUM(CASE WHEN overall_rating <= 2 THEN 1 ELSE 0 END) AS one_two_star
FROM healthcare_dev.gold.dim_hospital
GROUP BY state
ORDER BY avg_rating DESC;

-- =====================================================================
-- Q5. Monthly adverse-event trend + seriousness rate
-- =====================================================================
SELECT d.year_month,
       SUM(f.event_count)   AS events,
       SUM(f.serious_count) AS serious_events,
       ROUND(100.0 * SUM(f.serious_count) / SUM(f.event_count), 1) AS serious_pct
FROM healthcare_dev.gold.fact_adverse_events_daily f
JOIN healthcare_dev.gold.dim_date d
  ON f.event_date = d.full_date
WHERE d.full_date >= CURRENT_DATE - INTERVAL 12 MONTH
GROUP BY d.year_month
ORDER BY d.year_month;
