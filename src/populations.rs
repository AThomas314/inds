use polars::{datatypes::DataType::Float64, lazy::dsl::DataTypeExpr::Literal, prelude::*};
use polars_arrow::array::{MutablePrimitiveArray, PrimitiveArray};
use sqlx::*;
use std::ops::Div;
mod utils;
use std::fs::File;
use utils::*;
static INPUT_PATH: &str = "consolidated_pincode_census.csv"; //https://www.kaggle.com/datasets/karthikeyanbalakumar/pincode-district-census-data-for-control-variables
static DISTRICTWISE_PERCENTAGE_PATH: &str = "district_wise_percentage.csv";
static LATITUDE_LONGITUDE_PATH: &str = "latitude_longitude.csv";
static DISTRICT: &str = "District";
static PERSONS: &str = "Persons";
static PINCODE: &str = "pincode";
static PROPORTION: &str = "Proportion";

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let lf = scan_csv(INPUT_PATH)?.drop_nulls(None);
    let mut districtwise_percentage = districtwise_percentage(lf.clone()).collect()?;
    let mut latitude_longitudes = get_coords(lf).await?.collect()?;
    let mut districtwise_percentage_csv = File::create_new(DISTRICTWISE_PERCENTAGE_PATH)?;
    let mut latitude_longitudes_csv = File::create_new(LATITUDE_LONGITUDE_PATH)?;
    write_csv(
        &mut districtwise_percentage_csv,
        &mut districtwise_percentage,
    )?;
    write_csv(&mut latitude_longitudes_csv, &mut latitude_longitudes)?;
    Ok(())
}

fn scan_csv(path: &str) -> Result<LazyFrame, Box<dyn std::error::Error>> {
    let lf = LazyCsvReader::new(path.into())
        .with_infer_schema_length(None)
        .finish()?
        .select([col(PINCODE), col(DISTRICT), col(PERSONS)]);

    Ok(lf)
}

async fn get_coords(lf: LazyFrame) -> Result<LazyFrame, Box<dyn std::error::Error>> {
    let df = lf.collect().unwrap();
    let pincodes: PrimitiveArray<i64> = df
        .column(PINCODE)?
        .i64()?
        .downcast_iter()
        .next()
        .unwrap()
        .to_owned();
    let mut lats = MutablePrimitiveArray::with_capacity(pincodes.len());
    let mut lons = MutablePrimitiveArray::with_capacity(pincodes.len());
    let pool = PgPool::connect(&DATABASE_URL).await?;
    for pin in pincodes.iter() {
        if let Some(&pincode) = pin {
            get_pincode_coords(&pool, pincode, &mut lats, &mut lons).await;
        }
    }
    let lat = Series::from_array(LAT.into(), PrimitiveArray::from(lats)).into_column();
    let lon = Series::from_array(LON.into(), PrimitiveArray::from(lons)).into_column();
    let df = df
        .hstack(&[lat, lon])?
        .lazy()
        .filter(col(LAT).neq(0.0))
        .collect()?;
    Ok(df.lazy())
}

fn districtwise_percentage(lf: LazyFrame) -> LazyFrame {
    let lf = lf
        .select([col(DISTRICT), col(PERSONS)])
        .unique(
            Some(Selector::ByName {
                names: Arc::new([DISTRICT.into(), PERSONS.into()]),
                strict: false,
            }),
            UniqueKeepStrategy::Any,
        )
        .with_column(
            col(PERSONS)
                .cast(Literal(Float64))
                .div(col(PERSONS).sum())
                .alias(PROPORTION),
        );
    lf
}
