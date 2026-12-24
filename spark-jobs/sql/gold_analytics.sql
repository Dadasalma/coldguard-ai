-- Shipment volume & duration (Gold fact_shipments grain)
SELECT date_key, COUNT(DISTINCT shipment_id) AS shipment_count, AVG(duration_minutes) AS avg_duration_minutes
FROM fact_shipments
GROUP BY date_key;

-- Temperature excursion rate & high-risk counts (Gold fact_spoilage_risk)
SELECT truck_id, AVG(excursion_rate) AS avg_excursion_rate
FROM fact_shipments
GROUP BY truck_id;

SELECT geohash_p5, COUNT(*) AS high_risk_shipment_count
FROM fact_spoilage_risk
WHERE high_spoilage_risk_label = 1
GROUP BY geohash_p5;

SELECT high_spoilage_risk_label, COUNT(*) AS shipment_count
FROM fact_spoilage_risk
GROUP BY high_spoilage_risk_label;

-- Humidity excursion rate (sourced from silver.telemetry; pre-aggregated to avoid row multiplication)
WITH silver_ship_humidity AS (
  SELECT
    shipment_id,
    AVG(humidity) AS avg_humidity,
    SUM(CASE WHEN humidity > 85.0 OR humidity < 20.0 THEN 1 ELSE 0 END) * 1.0 / COUNT(*) AS humidity_excursion_rate
  FROM silver_telemetry
  GROUP BY shipment_id
)
SELECT fs.shipment_id, fs.truck_id, ssh.avg_humidity, ssh.humidity_excursion_rate
FROM fact_shipments fs
LEFT JOIN silver_ship_humidity ssh ON fs.shipment_id = ssh.shipment_id;