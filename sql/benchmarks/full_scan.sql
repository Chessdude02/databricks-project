-- Every row, several columns.
SELECT dataset, year_month, count(*) AS trips, sum(trip_miles) AS miles,
       sum(fare_amount) AS fares, sum(tip_amount) AS tips
FROM trips
GROUP BY ALL
