use polars::prelude::*;
use rand::prelude::*;
mod utils;
use rand::distr::weighted::WeightedIndex;
use utils::*;
fn main() -> Result<(), Box<dyn std::error::Error>> {
    create_population(300000)?;
    Ok(())
}
fn create_population(n_samples: usize) -> Result<(), Box<dyn std::error::Error>> {
    let distributions = load_distributions()?;
    let districts = distributions.column(DISTRICT)?.str()?;
    let probabilities = distributions.column(PROPORTION)?.f64()?;
    let cats: Vec<&str> = districts
        .downcast_iter()
        .next()
        .unwrap()
        .iter()
        .map(|x| x.unwrap())
        .collect();
    let weights: Vec<f64> = probabilities
        .downcast_iter()
        .next()
        .unwrap()
        .iter()
        .map(|x| *x.unwrap())
        .collect();
    let dist = WeightedIndex::new(&weights)
        .map_err(|e| PolarsError::ComputeError(format!("Invalid weights: {e}").into()))?;
    let mut rng = rand::rng();
    let sampled_values: Vec<String> = (0..n_samples)
        .map(|_| {
            let index = dist.sample(&mut rng);
            cats[index].to_string()
        })
        .collect();
    let col = Series::new("Districts".into(), &sampled_values);
    let df = DataFrame::new(col.len(), vec![col.into_column()]);
    println!("{:#?}", sampled_values);
    Ok(())
}
fn load_distributions() -> Result<DataFrame, PolarsError> {
    let lf = scan_csv(DISTRICTWISE_PERCENTAGE_PATH);
    lf?.collect()
}
