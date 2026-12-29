from datetime import datetime
from pathlib import Path
import pandas as pd

Path("data/sample").mkdir(parents=True, exist_ok=True)

trips = pd.DataFrame(
    {
        "trip_id": [1, 2, 3, 4, 5, 5],
        "driver_id": [101, 101, 102, 103, 102, 102],
        "pickup_time": [
            datetime(2024, 1, 1, 8, 0),
            datetime(2024, 1, 1, 8, 30),
            datetime(2024, 1, 1, 9, 0),
            datetime(2024, 1, 2, 10, 15),
            datetime(2024, 1, 2, 11, 0),
            datetime(2024, 1, 2, 11, 0),
        ],
        "fare_amount": [12.5, 25.0, 60.0, 8.0, 35.0, 35.0],
        "pickup_zone_id": [1, 2, 1, 3, 2, 2],
    }
)
trips.to_parquet("data/sample/trips.parquet", index=False)
trips.to_csv("data/sample/trips.csv", index=False)

with open("data/sample/trips_corrupt.json", "w", encoding="utf-8") as f:
    f.write('{"trip_id": 1, "driver_id": 101, "pickup_time": "2024-01-01T08:00:00", "fare_amount": 15.0, "pickup_zone_id": 1}\n')
    f.write('{corrupt_json_line_here\n')

pd.DataFrame(
    {"zone_id": [1, 2, 3], "zone_name": ["Midtown", "Times Sq", "Brooklyn Heights"], "borough": ["Manhattan", "Manhattan", "Brooklyn"]}
).to_parquet("data/sample/zones.parquet", index=False)

pd.DataFrame(
    {"driver_id": [101, 102, 103, 104], "driver_name": ["A", "B", "C", "D"]}
).to_parquet("data/sample/drivers.parquet", index=False)

pd.DataFrame(
    {"payment_id": [1, 2, 3], "trip_id": [1, 2, 3], "amount": [12.5, 25.0, 60.0]}
).to_parquet("data/sample/payments.parquet", index=False)

print("Sample data created successfully!")
