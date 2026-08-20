use polars::prelude::*;
use polars_arrow::array::MutablePrimitiveArray;
use sqlx::*;
use std::fs::File;
pub static DATABASE_URL: &str = "postgres://nominatim@localhost/nominatim"; //Using india-latest.osm.pbf. 13/08/2026
pub static LAT: &str = "Latitude";
pub static LON: &str = "Longitude";
pub static DISTRICTWISE_PERCENTAGE_PATH: &str = "district_wise_percentage.csv";
pub static LATITUDE_LONGITUDE_PATH: &str = "latitude_longitude.csv";
pub static DISTRICT: &str = "District";
pub static PROPORTION: &str = "Proportion";
pub static CITY: &str = "City";
pub fn scan_csv(path: &str) -> Result<LazyFrame, PolarsError> {
    LazyCsvReader::new(path.into()).finish()
}

pub fn write_csv(file: &mut File, df: &mut DataFrame) -> Result<(), PolarsError> {
    CsvWriter::new(file).finish(df)?;
    Ok(())
}

pub async fn get_pincode_coords(
    pool: &sqlx::PgPool,

    pincode: i64,
    lats: &mut MutablePrimitiveArray<f64>,
    lons: &mut MutablePrimitiveArray<f64>,
) {
    let (lat, lon): (f64, f64) = sqlx::query_as(
        "SELECT ST_Y(ST_Centroid(geometry)), ST_X(ST_Centroid(geometry))
             FROM location_postcodes
             WHERE postcode LIKE $1",
    )
    .bind(pincode.to_string())
    .fetch_one(pool)
    .await
    .unwrap_or_else(|_| (0.0, 0.0));

    lats.push(Some(lat));
    lons.push(Some(lon))
}
