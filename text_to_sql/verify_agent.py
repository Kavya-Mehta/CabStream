import duckdb

con = duckdb.connect()
checks = {
    "1. How many yellow taxi trips were there in March 2023?":
        "SELECT trips FROM 'data/monthly_trips.csv' WHERE taxi_type='Yellow Taxi' AND year=2023 AND month=3",
    "2. Which hour of the day has the most pickups?":
        "SELECT pickup_hour, SUM(trips) AS trips FROM 'data/hourly_summary.csv' GROUP BY pickup_hour ORDER BY trips DESC LIMIT 1",
    "3. How many Uber trips were there in 2024?":
        "SELECT trips FROM 'data/yearly_summary.csv' WHERE taxi_type='Uber' AND year=2024",
    "4. How many Lyft trips were there in 2023?":
        "SELECT trips FROM 'data/yearly_summary.csv' WHERE taxi_type='Lyft' AND year=2023",
    "5. What was the average yellow taxi trip distance in 2022?":
        "SELECT avg_distance FROM 'data/yearly_summary.csv' WHERE taxi_type='Yellow Taxi' AND year=2022",
}
for q, sql in checks.items():
    print(q, "->", con.execute(sql).fetchall())