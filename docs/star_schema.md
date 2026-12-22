# AirSense Gold Star Schema

**Grain of `fact_air_quality`:** one row per `(city, hour, pollutant)`.

```mermaid
erDiagram
    DIM_DATE ||--o{ FACT_AIR_QUALITY : "date_key"
    DIM_TIME ||--o{ FACT_AIR_QUALITY : "time_key"
    DIM_CITY ||--o{ FACT_AIR_QUALITY : "city_key"
    DIM_POLLUTANT ||--o{ FACT_AIR_QUALITY : "pollutant_key"

    FACT_AIR_QUALITY {
        string fact_key PK "SHA-256 hash of grain"
        int date_key FK
        int time_key FK
        int city_key FK
        int pollutant_key FK
        timestamp observation_time "UTC instant"
        double concentration_ugm3 "Pollutant value"
        string source
        timestamp ingestion_time "UTC"
        timestamp gold_processed_time "UTC"
    }

    DIM_DATE {
        int date_key PK "YYYYMMDD (IST)"
        date full_date
        int year
        int quarter
        int month
        string month_name
        int day_of_month
        int day_of_week "ISO 1=Mon..7=Sun"
        string day_name
        boolean is_weekend
    }

    DIM_TIME {
        int time_key PK "0..23 (IST hour)"
        int hour_of_day
        string hour_label "00:00..23:00"
        string time_of_day "Night/Morning/Afternoon/Evening"
    }

    DIM_CITY {
        int city_key PK "Surrogate key"
        string city_name "Natural key"
        string state
        string region
        double latitude
        double longitude
        string timezone
        string monitoring_priority "SCD Type 2 tracked"
        timestamp effective_from "UTC"
        timestamp effective_to "UTC, NULL if current"
        boolean is_current
    }

    DIM_POLLUTANT {
        int pollutant_key PK "Surrogate key 1..4"
        string pollutant_code "pm2_5, pm10, no2, o3"
        string pollutant_name
        string unit "ug/m3"
        string category "Particulate or Gas"
    }
```

## Notes
- `dim_city` uses **SCD Type 2** on `monitoring_priority`, configured in `config/cities.json`. When a city's priority changes, the old row is closed (`is_current = false`, `effective_to` set) and a new row is inserted with a new `city_key`.
- `fact_air_quality` joins to `dim_city` using `[effective_from, effective_to)`, so historical facts remain attached to the priority version that was active at that time.
