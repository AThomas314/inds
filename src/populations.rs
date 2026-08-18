use polars::prelude::*;
static INPUT_PATH: &str = "consolidated_pincode_census.csv";
fn main() -> Result<(), Box<dyn std::error::Error>> {
    let lf = scan_csv(INPUT_PATH);
    println!("{:#?}", lf?.collect());
    Ok(())
}

fn scan_csv(path: &str) -> Result<LazyFrame, Box<dyn std::error::Error>> {
    let lf = LazyCsvReader::new(path.into())
        .with_infer_schema_length(None)
        .finish()?
        .select([col("pincode"), col("District"), col("Persons")]);

    Ok(lf)
}
