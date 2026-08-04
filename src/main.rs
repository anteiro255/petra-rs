use petra_rs::app::App;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt::init();

    let address = "0.0.0.0:8080".parse()?;
    App::new(address).run().await?;
    Ok(())
}
