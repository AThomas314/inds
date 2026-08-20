use polars::prelude::*;
use polars_arrow::array::{BinaryViewArrayGeneric, MutablePrimitiveArray, PrimitiveArray};
use sqlx::*;
use std::fs::File;
mod utils;
use utils::*;
static INPUT_PATH: &str = "centers.csv";
static OUTPUT_PATH: &str = "centers_coords.csv";
static PINCODE: &str = "Pincode";

static LAT: &str = "Latitude";
static LON: &str = "Longitude";

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let (pins, cities): (PrimitiveArray<i64>, BinaryViewArrayGeneric<str>) = load_center_pins()?;
    let pool = PgPool::connect(&DATABASE_URL).await?;

    let mut lats = MutablePrimitiveArray::with_capacity(pins.len());
    let mut lons = MutablePrimitiveArray::with_capacity(pins.len());
    for pin in pins.iter() {
        if let Some(&pincode) = pin {
            get_pincode_coords(&pool, pincode, &mut lats, &mut lons).await;
        }
    }

    let mut df = create_dataframe(pins, cities, lats, lons)?
        .lazy()
        .filter(col(LAT).neq(lit(0.0)))
        .collect()?;
    let mut file = File::create(OUTPUT_PATH)?;
    write_csv(&mut file, &mut df)?;
    Ok(())
}

fn load_center_pins() -> Result<(PrimitiveArray<i64>, BinaryViewArrayGeneric<str>), PolarsError> {
    let lf = scan_csv(INPUT_PATH)?;
    let lf = preprocess_centers(lf);
    let df = lf.collect()?;
    let pins = df
        .column(PINCODE)?
        .i64()?
        .downcast_iter()
        .next()
        .unwrap()
        .to_owned();
    let cities = df
        .column(CITY)?
        .str()?
        .downcast_iter()
        .next()
        .unwrap()
        .to_owned();

    Ok((pins, cities))
}

fn preprocess_centers(lf: LazyFrame) -> LazyFrame {
    lf.select([col(PINCODE), col(CITY)])
        .lazy()
        .unique(None, UniqueKeepStrategy::Any)
}

fn create_dataframe(
    pins: PrimitiveArray<i64>,
    cities: BinaryViewArrayGeneric<str>,
    lats: MutablePrimitiveArray<f64>,
    lons: MutablePrimitiveArray<f64>,
) -> Result<DataFrame, PolarsError> {
    DataFrame::new(
        pins.len(),
        vec![
            Series::from_array(PINCODE.into(), pins).into_column(),
            Series::from_array(CITY.into(), cities).into_column(),
            Series::from_array(LAT.into(), PrimitiveArray::from(lats)).into_column(),
            Series::from_array(LON.into(), PrimitiveArray::from(lons)).into_column(),
        ],
    )
}
